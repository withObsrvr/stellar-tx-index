package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	txindex "github.com/withObsrvr/stellar-tx-index"
)

var (
	version   = "0.1.0"
	commit    = "unknown"
	buildDate = "unknown"
)

const recordSchema = "stellar.tx_index.record.v1"

type record struct {
	Schema         string `json:"schema"`
	Network        string `json:"network"`
	Hash           string `json:"hash"`
	LedgerSequence uint32 `json:"ledger_sequence"`
}

type response struct {
	Schema        string `json:"schema"`
	Operation     string `json:"operation"`
	Status        string `json:"status"`
	Network       string `json:"network,omitempty"`
	FirstLedger   uint32 `json:"first_ledger,omitempty"`
	LastLedger    uint32 `json:"last_ledger,omitempty"`
	PayloadBase   uint32 `json:"payload_base,omitempty"`
	Entries       uint64 `json:"entries,omitempty"`
	IndexPath     string `json:"index_path,omitempty"`
	FormatVersion uint8  `json:"format_version,omitempty"`
	ID            string `json:"id,omitempty"`
	Version       string `json:"version,omitempty"`
	Commit        string `json:"commit,omitempty"`
	BuildDate     string `json:"build_date,omitempty"`
}

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" || args[0] == "help" {
		printUsage(os.Stdout)
		return 0
	}
	switch args[0] {
	case "build":
		return startBuild(args[1:])
	case "__build-worker":
		if len(args) < 2 {
			return 2
		}
		return runBuildWorker(args[1], args[2:])
	case "operation":
		if len(args) > 1 && (args[1] == "--help" || args[1] == "-h" || args[1] == "help") {
			printUsage(os.Stdout)
			return 0
		}
		return runOperation(args[1:])
	case "inspect":
		return runInspect(args[1:])
	case "validate":
		return runValidate(args[1:])
	case "version":
		return runVersion(args[1:])
	case "completion":
		return runCompletion(args[1:])
	default:
		fmt.Fprintf(os.Stderr, "stellar-tx-index: unknown command %q\n", args[0])
		printUsage(os.Stderr)
		return 2
	}
}

func runBuild(args []string) int { return runBuildExecution(args) }

func runBuildExecution(args []string) int {
	fs := flag.NewFlagSet("build", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	input := fs.String("input", "-", "input JSON Lines file (or - for stdin)")
	indexPath := fs.String("index-path", "", "output MPHF file")
	network := fs.String("network", "", "network identifier, for example pubnet")
	secretPath := fs.String("secret-file", "", "path to a 16-byte routing secret")
	first := fs.Uint("first-ledger", 0, "first indexed ledger")
	last := fs.Uint("last-ledger", 0, "last indexed ledger")
	base := fs.Uint("payload-base", 0, "ledger used as payload offset zero (default: first-ledger)")
	workers := fs.Int("workers", 0, "MPHF build workers (0 uses StreamHash default)")
	algorithm := fs.String("algorithm", "bijection", "MPHF algorithm: bijection or ptrhash")
	runSize := fs.Int("run-size", 1<<20, "maximum transaction hashes held in memory per sorted run")
	format := fs.String("output", "table", "response format: table or json")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "build accepts no positional arguments")
		return 2
	}
	if *indexPath == "" || !validNetwork(*network) || *secretPath == "" || *first == 0 || *last == 0 || *last < *first || uint64(*first) > uint64(^uint32(0)) || uint64(*last) > uint64(^uint32(0)) || uint64(*base) > uint64(^uint32(0)) {
		fmt.Fprintln(os.Stderr, "build requires --index-path, --network, --secret-file, and valid --first-ledger/--last-ledger")
		return 2
	}
	if *base == 0 {
		*base = *first
	}
	if *base > *first {
		fmt.Fprintln(os.Stderr, "--payload-base must be <= --first-ledger")
		return 2
	}
	if *format != "table" && *format != "json" {
		fmt.Fprintln(os.Stderr, "--output must be table or json")
		return 2
	}
	secretBytes, err := os.ReadFile(*secretPath)
	if err != nil {
		return reportError("read routing secret", err, 2)
	}
	if len(secretBytes) != txindex.RoutingKeySize {
		return reportError("read routing secret", fmt.Errorf("expected %d bytes, got %d", txindex.RoutingKeySize, len(secretBytes)), 2)
	}
	var secret [txindex.RoutingKeySize]byte
	copy(secret[:], secretBytes)
	ctx, stop, signalCode := signalContext()
	defer stop()
	meta := txindex.Metadata{Network: *network, PayloadBase: uint32(*base), FirstLedger: uint32(*first), LastLedger: uint32(*last), RoutingSecret: secret}
	started := time.Now()
	builder, err := txindex.NewRunBuilder(filepath.Dir(*indexPath), meta, *runSize)
	if err != nil {
		if ctx.Err() != nil {
			return signalCode()
		}
		return reportError("create index", err, 1)
	}
	finished := false
	defer func() {
		if !finished {
			_ = builder.Abort()
		}
	}()
	_, err = scanRecords(ctx, *input, *network, func(rec record) error {
		var hash [32]byte
		decoded, err := hex.DecodeString(rec.Hash)
		if err != nil || len(decoded) != len(hash) {
			return fmt.Errorf("invalid 32-byte transaction hash %q", rec.Hash)
		}
		copy(hash[:], decoded)
		return builder.Add(txindex.Entry{Hash: hash, LedgerSequence: rec.LedgerSequence})
	})
	if err != nil {
		if ctx.Err() != nil {
			return signalCode()
		}
		return reportError("add entries", err, 8)
	}
	runs, err := builder.Finish()
	if err != nil {
		if ctx.Err() != nil {
			return signalCode()
		}
		return reportError("write sorted runs", err, 8)
	}
	count := builder.Count()
	fmt.Fprintf(os.Stderr, "building MPHF for %d transaction hashes on %s\n", count, *network)
	if err := txindex.BuildFromRuns(ctx, *indexPath, runs, meta, txindex.BuildOptions{Workers: *workers, Algorithm: *algorithm}); err != nil {
		_ = os.RemoveAll(builder.Directory())
		if ctx.Err() != nil {
			return signalCode()
		}
		return reportError("finish index", err, 1)
	}
	_ = os.RemoveAll(builder.Directory())
	finished = true
	result := response{Schema: "stellar.tx_index.operation.v1", Operation: "build", Status: "succeeded", Network: meta.Network, FirstLedger: meta.FirstLedger, LastLedger: meta.LastLedger, PayloadBase: meta.PayloadBase, Entries: count, IndexPath: *indexPath, FormatVersion: txindex.FormatVersion}
	return emit(*format, result, func() {
		fmt.Printf("Built %s tx-hash index\nRange: %d-%d\nEntries: %d\nFile: %s\nElapsed: %s\n", meta.Network, meta.FirstLedger, meta.LastLedger, count, *indexPath, time.Since(started).Round(time.Millisecond))
	})
}

func runInspect(args []string) int {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	path := fs.String("index-path", "", "MPHF file to inspect")
	format := fs.String("output", "table", "response format: table or json")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "inspect accepts no positional arguments")
		return 2
	}
	if *path == "" {
		fmt.Fprintln(os.Stderr, "inspect requires --index-path")
		return 2
	}
	r, err := txindex.Open(*path)
	if err != nil {
		return reportError("inspect index", err, 1)
	}
	meta, count := r.Metadata(), r.Count()
	_ = r.Close()
	result := response{Schema: "stellar.tx_index.operation.v1", Operation: "inspect", Status: "succeeded", Network: meta.Network, FirstLedger: meta.FirstLedger, LastLedger: meta.LastLedger, PayloadBase: meta.PayloadBase, Entries: count, IndexPath: *path, FormatVersion: txindex.FormatVersion}
	return emit(*format, result, func() {
		fmt.Printf("Network: %s\nRange: %d-%d\nPayload base: %d\nEntries: %d\nFile: %s\nFormat: %d\n", meta.Network, meta.FirstLedger, meta.LastLedger, meta.PayloadBase, count, *path, txindex.FormatVersion)
	})
}

func runValidate(args []string) int {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	path := fs.String("index-path", "", "MPHF file to validate")
	format := fs.String("output", "table", "response format: table or json")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "validate accepts no positional arguments")
		return 2
	}
	if *path == "" {
		fmt.Fprintln(os.Stderr, "validate requires --index-path")
		return 2
	}
	meta, count, err := txindex.Validate(*path)
	if err != nil {
		return reportError("validate index", err, 8)
	}
	result := response{Schema: "stellar.tx_index.operation.v1", Operation: "validate", Status: "succeeded", Network: meta.Network, FirstLedger: meta.FirstLedger, LastLedger: meta.LastLedger, PayloadBase: meta.PayloadBase, Entries: count, IndexPath: *path, FormatVersion: txindex.FormatVersion}
	return emit(*format, result, func() {
		fmt.Printf("Valid: %s range %d-%d (%d entries)\n", meta.Network, meta.FirstLedger, meta.LastLedger, count)
	})
}

func runVersion(args []string) int {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	format := fs.String("output", "table", "response format: table or json")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "version accepts no positional arguments")
		return 2
	}
	result := response{Schema: "stellar.tx_index.version.v1", Operation: "version", Status: "succeeded", Version: version, Commit: commit, BuildDate: buildDate}
	return emit(*format, result, func() { fmt.Printf("stellar-tx-index %s\ncommit: %s\nbuild date: %s\n", version, commit, buildDate) })
}

func runCompletion(args []string) int {
	if len(args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: stellar-tx-index completion bash|zsh|fish")
		return 2
	}
	switch args[0] {
	case "bash":
		fmt.Println("complete -W 'build inspect validate operation version completion' stellar-tx-index")
	case "zsh":
		fmt.Println("#compdef stellar-tx-index\n_arguments '1:command:(build inspect validate operation version completion)'")
	case "fish":
		fmt.Println("complete -c stellar-tx-index -f -a 'build inspect validate operation version completion'")
	default:
		fmt.Fprintf(os.Stderr, "unknown shell %q\n", args[0])
		return 2
	}
	return 0
}

func scanRecords(ctx context.Context, path, network string, consume func(record) error) (uint64, error) {
	var f *os.File
	if path == "-" {
		f = os.Stdin
		stopClose := context.AfterFunc(ctx, func() { _ = os.Stdin.Close() })
		defer stopClose()
	} else {
		var err error
		f, err = os.Open(path)
		if err != nil {
			return 0, err
		}
		defer f.Close()
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 2*1024*1024)
	var count uint64
	for line := 1; scanner.Scan(); line++ {
		select {
		case <-ctx.Done():
			return count, ctx.Err()
		default:
		}
		var rec record
		dec := json.NewDecoder(bytes.NewReader(scanner.Bytes()))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&rec); err != nil {
			return count, fmt.Errorf("line %d: %w", line, err)
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			if err == nil {
				return count, fmt.Errorf("line %d: multiple JSON values", line)
			}
			return count, fmt.Errorf("line %d: trailing data: %w", line, err)
		}
		if rec.Schema != recordSchema {
			return count, fmt.Errorf("line %d: schema %q, want %q", line, rec.Schema, recordSchema)
		}
		if rec.Network != network {
			return count, fmt.Errorf("line %d: network %q does not match %q", line, rec.Network, network)
		}
		if rec.LedgerSequence == 0 {
			return count, fmt.Errorf("line %d: ledger_sequence must be positive", line)
		}
		if rec.Hash == "" {
			return count, fmt.Errorf("line %d: hash is required", line)
		}
		if consume != nil {
			if err := consume(rec); err != nil {
				return count, fmt.Errorf("line %d: %w", line, err)
			}
		}
		count++
	}
	if err := scanner.Err(); err != nil {
		return count, err
	}
	return count, nil
}

func emit(format string, result response, human func()) int {
	if format == "json" {
		if err := writeJSON(os.Stdout, result); err != nil {
			return reportError("write result", err, 1)
		}
		return 0
	}
	if format != "table" {
		fmt.Fprintln(os.Stderr, "--output must be table or json")
		return 2
	}
	human()
	return 0
}

func writeJSON(w io.Writer, value any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(value)
}

func reportError(operation string, err error, code int) int {
	if errors.Is(err, os.ErrNotExist) {
		code = 3
	}
	fmt.Fprintf(os.Stderr, "stellar-tx-index: %s: %v\n", operation, err)
	return code
}

func validNetwork(network string) bool {
	if network == "" {
		return false
	}
	for i, r := range network {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || (r == '.' && i > 0) {
			continue
		}
		return false
	}
	return true
}

func signalContext() (context.Context, func(), func() int) {
	ctx, cancel := context.WithCancel(context.Background())
	signals := make(chan os.Signal, 1)
	received := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		select {
		case sig := <-signals:
			received <- sig
			cancel()
		case <-ctx.Done():
		}
	}()
	stop := func() { signal.Stop(signals); cancel() }
	code := func() int {
		select {
		case sig := <-received:
			if sig == syscall.SIGTERM {
				return 143
			}
			return 130
		default:
			return 130
		}
	}
	return ctx, stop, code
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `stellar-tx-index builds and queries compact Stellar transaction-hash indexes.

Usage:
  stellar-tx-index <command> [options]

Commands:
  build       Build an MPHF from transaction-hash JSON Lines
  inspect     Show index metadata
  validate    Verify index structure and checksums
  operation   Inspect, wait for, follow, or cancel a long-running build
  version     Show semantic version and build identity
  completion  Print shell completion (bash, zsh, fish)

Use "stellar-tx-index <command> --help" for command options.
Examples:
  stellar-tx-index build --input hashes.ndjson --index-path pubnet.stx --network pubnet --first-ledger 2 --last-ledger 10001 --secret-file routing-secret.bin
  stellar-tx-index operation wait --for succeeded --timeout 2h <operation-id>

Input records use schema stellar.tx_index.record.v1; see README.md.`)
}
