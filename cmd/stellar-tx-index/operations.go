package main

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	txindex "github.com/withObsrvr/stellar-tx-index"
)

const operationSchema = "stellar.tx_index.operation.v1"
const operationEventSchema = "stellar.tx_index.operation_event.v1"

type operationState struct {
	Schema    string    `json:"schema"`
	ID        string    `json:"id"`
	Kind      string    `json:"kind"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	PID       int       `json:"pid,omitempty"`
	Message   string    `json:"message,omitempty"`
	IndexPath string    `json:"index_path,omitempty"`
	Network   string    `json:"network,omitempty"`
	First     uint32    `json:"first_ledger,omitempty"`
	Last      uint32    `json:"last_ledger,omitempty"`
	Entries   uint64    `json:"entries,omitempty"`
}

type operationEvent struct {
	Schema   string    `json:"schema"`
	ID       string    `json:"id"`
	Sequence uint64    `json:"sequence"`
	Time     time.Time `json:"time"`
	State    string    `json:"state"`
	Message  string    `json:"message,omitempty"`
}

type operationStore struct{ root string }

func newOperationStore() (operationStore, error) {
	root := os.Getenv("STELLAR_TX_INDEX_STATE_DIR")
	if root == "" {
		if xdg := os.Getenv("XDG_STATE_HOME"); xdg != "" {
			root = filepath.Join(xdg, "stellar-tx-index", "operations")
		} else {
			home, err := os.UserHomeDir()
			if err != nil {
				return operationStore{}, err
			}
			root = filepath.Join(home, ".local", "state", "stellar-tx-index", "operations")
		}
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return operationStore{}, err
	}
	return operationStore{root: root}, nil
}

var operationIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

func (s operationStore) dir(id string) (string, error) {
	if !operationIDPattern.MatchString(id) {
		return "", fmt.Errorf("invalid operation ID %q", id)
	}
	return filepath.Join(s.root, id), nil
}

func (s operationStore) create() (operationState, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return operationState{}, err
	}
	now := time.Now().UTC()
	state := operationState{Schema: operationSchema, ID: hex.EncodeToString(raw[:]), Kind: "build", Status: "queued", CreatedAt: now, UpdatedAt: now}
	dir, err := s.dir(state.ID)
	if err != nil {
		return operationState{}, err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return operationState{}, err
	}
	if err := s.transition(state, "queued", "operation accepted"); err != nil {
		_ = os.RemoveAll(dir)
		return operationState{}, err
	}
	return state, nil
}

func (s operationStore) statePath(id string) (string, error) {
	dir, err := s.dir(id)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "state.json"), nil
}

func (s operationStore) read(id string) (operationState, error) {
	path, err := s.statePath(id)
	if err != nil {
		return operationState{}, err
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return operationState{}, err
	}
	var state operationState
	if err := json.Unmarshal(b, &state); err != nil {
		return operationState{}, fmt.Errorf("decode operation state: %w", err)
	}
	if state.Schema != operationSchema || state.ID != id {
		return operationState{}, fmt.Errorf("invalid operation state")
	}
	return state, nil
}

func (s operationStore) update(state operationState, status, message string) error {
	state.Status, state.Message, state.UpdatedAt = status, message, time.Now().UTC()
	path, err := s.statePath(state.ID)
	if err != nil {
		return err
	}
	b, err := json.Marshal(state)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(append(b, '\n')); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return s.appendEvent(state, message)
}

func (s operationStore) transition(state operationState, status, message string) error {
	return s.update(state, status, message)
}

func (s operationStore) appendEvent(state operationState, message string) error {
	dir, err := s.dir(state.ID)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, "events.ndjson")
	seq := uint64(1)
	if existing, err := os.Open(path); err == nil {
		scanner := bufio.NewScanner(existing)
		for scanner.Scan() {
			seq++
		}
		_ = existing.Close()
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	event := operationEvent{Schema: operationEventSchema, ID: state.ID, Sequence: seq, Time: state.UpdatedAt, State: state.Status, Message: message}
	b, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		return err
	}
	return f.Sync()
}

func terminalState(state string) bool {
	return state == "succeeded" || state == "failed" || state == "cancelled"
}

func safeOperationError(err error) string {
	if err == nil {
		return ""
	}
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, err.Error())
}

func isOperationNotFound(err error) bool { return errors.Is(err, os.ErrNotExist) }

func startBuild(args []string) int {
	for _, arg := range args {
		if arg == "--help" || arg == "-h" {
			return runBuildExecution(args)
		}
	}
	format := buildOutputFormat(args)
	if format != "table" && format != "json" {
		fmt.Fprintln(os.Stderr, "--output must be table or json")
		return 2
	}
	store, err := newOperationStore()
	if err != nil {
		return reportError("create operation store", err, 1)
	}
	state, err := store.create()
	if err != nil {
		return reportError("create operation", err, 1)
	}
	dir, _ := store.dir(state.ID)
	stdout, err := os.OpenFile(filepath.Join(dir, "stdout.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return reportError("create operation log", err, 1)
	}
	stderr, err := os.OpenFile(filepath.Join(dir, "stderr.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		_ = stdout.Close()
		return reportError("create operation log", err, 1)
	}
	exe, err := os.Executable()
	if err != nil {
		_ = stdout.Close()
		_ = stderr.Close()
		return reportError("locate executable", err, 1)
	}
	cmd := exec.Command(exe, append([]string{"__build-worker", state.ID}, args...)...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, stdout, stderr
	cmd.Env = append(os.Environ(), "STELLAR_TX_INDEX_STATE_DIR="+store.root)
	detachProcess(cmd)
	if err := cmd.Start(); err != nil {
		_ = stdout.Close()
		_ = stderr.Close()
		state.Status = "failed"
		_ = store.update(state, "failed", "could not start build worker")
		return reportError("start build worker", err, 1)
	}
	_ = stdout.Close()
	_ = stderr.Close()
	_ = cmd.Process.Release()
	result := response{Schema: operationSchema, Operation: "build", Status: "queued", ID: state.ID}
	return emit(format, result, func() { fmt.Printf("Operation: %s\nStatus: queued\n", state.ID) })
}

func buildOutputFormat(args []string) string {
	for i, arg := range args {
		if strings.HasPrefix(arg, "--output=") {
			return strings.TrimPrefix(arg, "--output=")
		}
		if arg == "--output" && i+1 < len(args) {
			return args[i+1]
		}
	}
	return "table"
}

func runBuildWorker(id string, args []string) int {
	store, err := newOperationStore()
	if err != nil {
		return 1
	}
	state, err := store.read(id)
	if err != nil {
		return 1
	}
	state.PID = os.Getpid()
	state.IndexPath = stringFlag(args, "--index-path")
	state.Network = stringFlag(args, "--network")
	state.First = uint32Flag(args, "--first-ledger")
	state.Last = uint32Flag(args, "--last-ledger")
	if cancellationRequested(store, id) {
		state.PID = os.Getpid()
		_ = store.update(state, "cancelled", "build cancelled before work started")
		return 143
	}
	if err := store.update(state, "running", "build started"); err != nil {
		return 1
	}
	if cancellationRequested(store, id) {
		_ = store.update(state, "cancelled", "build cancelled before work started")
		return 143
	}
	code := runBuildExecution(args)
	status, message := "failed", fmt.Sprintf("build failed with exit code %d", code)
	if code == 0 {
		status, message = "succeeded", "index built and validated"
		idx, openErr := txindex.Open(state.IndexPath)
		if openErr != nil {
			status, message, code = "failed", "built index could not be reopened for verification", 1
		} else {
			state.Network, state.First, state.Last, state.Entries = idx.Metadata().Network, idx.Metadata().FirstLedger, idx.Metadata().LastLedger, idx.Count()
			_ = idx.Close()
		}
	} else if code == 130 || code == 143 {
		status, message = "cancelled", "build interrupted and temporary files rolled back"
	}
	if err := store.update(state, status, message); err != nil {
		return 1
	}
	return code
}

func stringFlag(args []string, name string) string {
	for i, arg := range args {
		if strings.HasPrefix(arg, name+"=") {
			return strings.TrimPrefix(arg, name+"=")
		}
		if arg == name && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

func uint32Flag(args []string, name string) uint32 {
	var value uint32
	_, _ = fmt.Sscanf(stringFlag(args, name), "%d", &value)
	return value
}

func runOperation(args []string) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: stellar-tx-index operation inspect|events|wait|cancel")
		return 2
	}
	store, err := newOperationStore()
	if err != nil {
		return reportError("open operation store", err, 1)
	}
	switch args[0] {
	case "inspect":
		if len(args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: stellar-tx-index operation inspect <id>")
			return 2
		}
		state, err := store.read(args[1])
		if err != nil {
			return reportError("inspect operation", err, 3)
		}
		result := response{Schema: operationSchema, Operation: state.Kind, Status: state.Status, ID: state.ID, Network: state.Network, FirstLedger: state.First, LastLedger: state.Last, Entries: state.Entries, IndexPath: state.IndexPath}
		return emit("json", result, func() { fmt.Printf("%s %s\n", state.ID, state.Status) })
	case "events":
		return operationEvents(store, args[1:])
	case "wait":
		return operationWait(store, args[1:])
	case "cancel":
		return operationCancel(store, args[1:])
	default:
		fmt.Fprintf(os.Stderr, "unknown operation command %q\n", args[0])
		return 2
	}
}

func operationEvents(store operationStore, args []string) int {
	fs := flag.NewFlagSet("operation events", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	follow := fs.Bool("follow", false, "follow events until the operation reaches a terminal state")
	format := fs.String("output", "ndjson", "output format: ndjson")
	if err := fs.Parse(interspersedFlags(args, map[string]bool{"--output": true})); err != nil {
		return 2
	}
	if fs.NArg() != 1 || *format != "ndjson" {
		fmt.Fprintln(os.Stderr, "usage: stellar-tx-index operation events [--follow] [--output ndjson] <id>")
		return 2
	}
	state, err := store.read(fs.Arg(0))
	if err != nil {
		return reportError("read operation", err, 3)
	}
	dir, _ := store.dir(state.ID)
	path := filepath.Join(dir, "events.ndjson")
	var offset int64
	for {
		f, err := os.Open(path)
		if err != nil {
			return reportError("read operation events", err, 1)
		}
		_, _ = f.Seek(offset, io.SeekStart)
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			fmt.Fprintln(os.Stdout, scanner.Text())
		}
		if err := scanner.Err(); err != nil {
			_ = f.Close()
			return reportError("read operation events", err, 1)
		}
		info, _ := f.Stat()
		if info != nil {
			offset = info.Size()
		}
		_ = f.Close()
		state, err = store.read(state.ID)
		if err != nil {
			return reportError("read operation", err, 3)
		}
		if !*follow || terminalState(state.Status) {
			return 0
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func operationWait(store operationStore, args []string) int {
	fs := flag.NewFlagSet("operation wait", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	forState := fs.String("for", "succeeded", "state to wait for: succeeded, failed, or cancelled")
	timeout := fs.Duration("timeout", 0, "maximum wait duration (0 waits indefinitely)")
	format := fs.String("output", "json", "response format: json or table")
	if err := fs.Parse(interspersedFlags(args, map[string]bool{"--for": true, "--timeout": true, "--output": true})); err != nil {
		return 2
	}
	if fs.NArg() != 1 || !terminalState(*forState) {
		fmt.Fprintln(os.Stderr, "usage: stellar-tx-index operation wait --for succeeded|failed|cancelled [--timeout 10m] <id>")
		return 2
	}
	deadline := time.Time{}
	if *timeout > 0 {
		deadline = time.Now().Add(*timeout)
	}
	for {
		state, err := store.read(fs.Arg(0))
		if err != nil {
			return reportError("wait for operation", err, 3)
		}
		if state.Status == *forState {
			result := response{Schema: operationSchema, Operation: state.Kind, Status: state.Status, ID: state.ID, Network: state.Network, FirstLedger: state.First, LastLedger: state.Last, Entries: state.Entries, IndexPath: state.IndexPath}
			return emit(*format, result, func() { fmt.Printf("%s %s\n", state.ID, state.Status) })
		}
		if terminalState(state.Status) {
			return reportError("wait for operation", fmt.Errorf("operation reached %s: %s", state.Status, state.Message), 1)
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return reportError("wait for operation", fmt.Errorf("timed out waiting for %s", *forState), 6)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func interspersedFlags(args []string, valueFlags map[string]bool) []string {
	flags, positional := make([]string, 0, len(args)), make([]string, 0, 1)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "-") {
			positional = append(positional, arg)
			continue
		}
		flags = append(flags, arg)
		key := arg
		if before, _, ok := strings.Cut(arg, "="); ok {
			key = before
		}
		if valueFlags[key] && !strings.Contains(arg, "=") && i+1 < len(args) {
			i++
			flags = append(flags, args[i])
		}
	}
	return append(flags, positional...)
}

func operationCancel(store operationStore, args []string) int {
	if len(args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: stellar-tx-index operation cancel <id>")
		return 2
	}
	state, err := store.read(args[0])
	if err != nil {
		return reportError("cancel operation", err, 3)
	}
	if terminalState(state.Status) {
		return reportError("cancel operation", fmt.Errorf("operation is already %s", state.Status), 5)
	}
	if state.PID <= 0 {
		dir, _ := store.dir(state.ID)
		if err := os.WriteFile(filepath.Join(dir, "cancel.request"), []byte("cancel\n"), 0o600); err != nil {
			return reportError("cancel operation", err, 1)
		}
		result := response{Schema: operationSchema, Operation: state.Kind, Status: "queued", ID: state.ID}
		return emit("json", result, func() { fmt.Printf("Cancellation requested: %s\n", state.ID) })
	}
	proc, err := os.FindProcess(state.PID)
	if err != nil {
		return reportError("cancel operation", err, 1)
	}
	if err := proc.Signal(syscall.SIGTERM); err != nil {
		return reportError("cancel operation", err, 1)
	}
	result := response{Schema: operationSchema, Operation: state.Kind, Status: "running", ID: state.ID}
	return emit("json", result, func() { fmt.Printf("Cancellation requested: %s\n", state.ID) })
}

func cancellationRequested(store operationStore, id string) bool {
	dir, err := store.dir(id)
	if err != nil {
		return false
	}
	_, err = os.Stat(filepath.Join(dir, "cancel.request"))
	return err == nil
}
