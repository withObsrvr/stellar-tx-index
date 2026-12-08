package txindex

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/stellar/streamhash"
)

const (
	runMagic               = "STXRUN"
	runVersion        byte = 1
	runFixedSize           = len(runMagic) + 1
	defaultRunRecords      = 1 << 20
)

var ErrDuplicateRoutingKey = errors.New("stellar-tx-index: duplicate 128-bit routing key")

// SortedRun is an immutable StreamHash sorted-file artifact produced while
// ingesting a ledger range. Multiple runs can be combined into one larger MPHF
// without rereading Bronze Parquet or keeping all hashes in memory.
type SortedRun struct {
	Path     string
	Count    uint64
	Metadata Metadata
}

type runRecord struct {
	key     [RoutingKeySize]byte
	hash    [32]byte
	payload uint32
}

// RunBuilder makes bounded-memory sorted runs for a single network and
// payload base. maxRecords bounds in-memory records; zero selects 1,048,576.
// Run files are kept after Finish and removed by Abort only before Finish.
type RunBuilder struct {
	dir        string
	metadata   Metadata
	maxRecords int
	buffer     []runRecord
	runs       []SortedRun
	count      uint64
	finished   bool
	closed     bool
}

// NewRunBuilder creates a private temporary directory under outputDir. The
// directory remains after Finish so the caller can record or move the runs.
func NewRunBuilder(outputDir string, metadata Metadata, maxRecords int) (*RunBuilder, error) {
	if err := validateMetadata(metadata); err != nil {
		return nil, err
	}
	if len(metadata.Network) > 65536-metadataFixedSize-runFixedSize {
		return nil, fmt.Errorf("network identifier is too long")
	}
	if maxRecords < 0 {
		return nil, fmt.Errorf("max run records must be >= 0")
	}
	if maxRecords == 0 {
		maxRecords = defaultRunRecords
	}
	dir, err := os.MkdirTemp(outputDir, ".stellar-tx-index-runs-")
	if err != nil {
		return nil, fmt.Errorf("create sorted-run directory: %w", err)
	}
	return &RunBuilder{dir: dir, metadata: metadata, maxRecords: maxRecords, buffer: make([]runRecord, 0, maxRecords)}, nil
}

// Add adds one transaction hash and ledger to the bounded run buffer.
func (b *RunBuilder) Add(entry Entry) error {
	if b.closed || b.finished {
		return ErrClosed
	}
	if entry.LedgerSequence < b.metadata.FirstLedger || entry.LedgerSequence > b.metadata.LastLedger {
		return fmt.Errorf("ledger %d outside run coverage %d-%d", entry.LedgerSequence, b.metadata.FirstLedger, b.metadata.LastLedger)
	}
	offset := uint64(entry.LedgerSequence - b.metadata.PayloadBase)
	if offset > payloadMax {
		return fmt.Errorf("ledger offset %d does not fit payload", offset)
	}
	key := RoutingKey(b.metadata.RoutingSecret, entry.Hash)
	b.buffer = append(b.buffer, runRecord{key: key, hash: entry.Hash, payload: uint32(offset)})
	b.count++
	if len(b.buffer) >= b.maxRecords {
		return b.flush()
	}
	return nil
}

// Finish sorts and seals the remaining run. It returns all durable run files.
func (b *RunBuilder) Finish() ([]SortedRun, error) {
	if b.finished {
		return slices.Clone(b.runs), nil
	}
	if b.closed {
		return nil, ErrClosed
	}
	if err := b.flush(); err != nil {
		_ = b.Abort()
		return nil, err
	}
	if b.count == 0 && len(b.runs) == 0 {
		path := filepath.Join(b.dir, "run-00000000.stxr")
		w, err := streamhash.NewSortedFileWriter(path, streamhash.SortedFileConfig{PayloadSize: PayloadSize, Metadata: encodeRunMetadata(b.metadata), BytesPerSync: 1 << 20})
		if err != nil {
			_ = b.Abort()
			return nil, fmt.Errorf("create empty sorted run: %w", err)
		}
		if err := w.Finish(); err != nil {
			_ = b.Abort()
			return nil, fmt.Errorf("finish empty sorted run: %w", err)
		}
		b.runs = append(b.runs, SortedRun{Path: path, Count: 0, Metadata: b.metadata})
	}
	b.finished = true
	return slices.Clone(b.runs), nil
}

// Count returns total entries added, including entries already spilled.
func (b *RunBuilder) Count() uint64 { return b.count }

// Directory returns the directory containing this builder's sorted runs.
func (b *RunBuilder) Directory() string { return b.dir }

// Abort removes incomplete run artifacts. It is a no-op after Finish because
// finished runs are durable inputs that their caller owns.
func (b *RunBuilder) Abort() error {
	if b.closed || b.finished {
		return nil
	}
	b.closed = true
	return os.RemoveAll(b.dir)
}

func (b *RunBuilder) flush() error {
	if len(b.buffer) == 0 {
		return nil
	}
	slices.SortFunc(b.buffer, func(a, c runRecord) int { return bytes.Compare(a.key[:], c.key[:]) })
	for i := 1; i < len(b.buffer); i++ {
		if b.buffer[i-1].key == b.buffer[i].key {
			return fmt.Errorf("%w: hashes %x and %x", ErrDuplicateRoutingKey, b.buffer[i-1].hash, b.buffer[i].hash)
		}
	}
	path := filepath.Join(b.dir, fmt.Sprintf("run-%08d.stxr", len(b.runs)))
	w, err := streamhash.NewSortedFileWriter(path, streamhash.SortedFileConfig{
		PayloadSize:  PayloadSize,
		Metadata:     encodeRunMetadata(b.metadata),
		BytesPerSync: 1 << 20,
	})
	if err != nil {
		return fmt.Errorf("create sorted run: %w", err)
	}
	for _, rec := range b.buffer {
		if err := w.Add(rec.key[:], uint64(rec.payload)); err != nil {
			_ = w.Close()
			return fmt.Errorf("write sorted run: %w", err)
		}
	}
	if err := w.Finish(); err != nil {
		return fmt.Errorf("finish sorted run: %w", err)
	}
	b.runs = append(b.runs, SortedRun{Path: path, Count: uint64(len(b.buffer)), Metadata: b.metadata})
	b.buffer = b.buffer[:0]
	return nil
}

// BuildOptions configures an MPHF build from sorted runs.
type BuildOptions struct {
	Workers   int
	Algorithm string
}

// BuildFromRuns merges any number of sorted runs into one immutable MPHF
// covering metadata's ledger range. Runs must share its network, payload base,
// and routing secret, and every run's coverage must fit inside metadata.
func BuildFromRuns(ctx context.Context, outputPath string, runs []SortedRun, metadata Metadata, opts BuildOptions) error {
	if outputPath == "" {
		return fmt.Errorf("output path is required")
	}
	if err := validateMetadata(metadata); err != nil {
		return err
	}
	if len(runs) == 0 {
		return fmt.Errorf("at least one sorted run is required")
	}
	if opts.Workers < 0 {
		return fmt.Errorf("workers must be >= 0")
	}
	algorithm, err := parseAlgorithm(opts.Algorithm)
	if err != nil {
		return err
	}
	paths := make([]string, len(runs))
	verifiedRuns := make([]SortedRun, len(runs))
	var total uint64
	for i, run := range runs {
		h, err := streamhash.ReadSortedFileHeader(run.Path)
		if err != nil {
			return fmt.Errorf("read sorted run %s: %w", run.Path, err)
		}
		if h.PayloadSize != PayloadSize {
			return fmt.Errorf("sorted run %s payload width %d, want %d", run.Path, h.PayloadSize, PayloadSize)
		}
		got, err := decodeRunMetadata(h.Metadata)
		if err != nil {
			return fmt.Errorf("sorted run %s: %w", run.Path, err)
		}
		if got.Network != metadata.Network || got.PayloadBase != metadata.PayloadBase || got.RoutingSecret != metadata.RoutingSecret || got.FirstLedger < metadata.FirstLedger || got.LastLedger > metadata.LastLedger {
			return fmt.Errorf("sorted run %s has incompatible network, secret, payload base, or coverage", run.Path)
		}
		if run.Count != 0 && run.Count != h.Count {
			return fmt.Errorf("sorted run %s count %d, header says %d", run.Path, run.Count, h.Count)
		}
		if run.Metadata.Network != "" && run.Metadata != got {
			return fmt.Errorf("sorted run %s metadata does not match its header", run.Path)
		}
		paths[i] = run.Path
		verifiedRuns[i] = SortedRun{Path: run.Path, Count: h.Count, Metadata: got}
		total += h.Count
	}
	if _, err := os.Lstat(outputPath); err == nil {
		return ErrAlreadyExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check output path: %w", err)
	}
	buildDir, err := os.MkdirTemp(filepath.Dir(outputPath), ".stellar-tx-index-build-")
	if err != nil {
		return fmt.Errorf("create build directory beside output: %w", err)
	}
	tmpPath := filepath.Join(buildDir, "index.stx")
	paths, err = compactRunFiles(ctx, buildDir, verifiedRuns, paths)
	if err != nil {
		_ = os.RemoveAll(buildDir)
		return err
	}
	err = streamhash.BuildFromSortedFiles(ctx, tmpPath, paths,
		streamhash.WithPayload(PayloadSize), streamhash.WithFingerprint(FingerprintSize),
		streamhash.WithMetadata(encodeMetadata(metadata)), streamhash.WithWorkers(opts.Workers),
		streamhash.WithAlgorithm(algorithm), streamhash.WithBytesPerSync(1<<20),
	)
	if err != nil {
		_ = os.RemoveAll(buildDir)
		if errors.Is(err, streamhash.ErrDuplicateKey) {
			return fmt.Errorf("%w: %w", ErrDuplicateRoutingKey, err)
		}
		return fmt.Errorf("build MPHF from sorted runs: %w", err)
	}
	if err := validateAndPublish(tmpPath, buildDir, outputPath, total, metadata); err != nil {
		return err
	}
	return nil
}

// compactRunFiles limits BuildFromSortedFiles' open-file and read-buffer cost
// for a long backfill that emits thousands of per-range runs.
func compactRunFiles(ctx context.Context, buildDir string, runs []SortedRun, paths []string) ([]string, error) {
	const fanIn = 128
	if len(paths) <= fanIn {
		return paths, nil
	}
	current := make([]SortedRun, len(runs))
	copy(current, runs)
	for level := 0; len(current) > fanIn; level++ {
		next := make([]SortedRun, 0, (len(current)+fanIn-1)/fanIn)
		for start, groupID := 0, 0; start < len(current); start, groupID = start+fanIn, groupID+1 {
			end := min(start+fanIn, len(current))
			group := current[start:end]
			groupPaths := make([]string, len(group))
			mergedMeta := group[0].Metadata
			var count uint64
			for i, run := range group {
				groupPaths[i] = run.Path
				if run.Metadata.FirstLedger < mergedMeta.FirstLedger {
					mergedMeta.FirstLedger = run.Metadata.FirstLedger
				}
				if run.Metadata.LastLedger > mergedMeta.LastLedger {
					mergedMeta.LastLedger = run.Metadata.LastLedger
				}
				count += run.Count
			}
			out := filepath.Join(buildDir, fmt.Sprintf("merge-%04d-%08d.stxr", level, groupID))
			cfg := streamhash.SortedFileConfig{PayloadSize: PayloadSize, Metadata: encodeRunMetadata(mergedMeta), BytesPerSync: 1 << 20}
			if err := streamhash.MergeSortedFiles(ctx, out, groupPaths, cfg); err != nil {
				if errors.Is(err, streamhash.ErrDuplicateKey) {
					return nil, fmt.Errorf("%w: %w", ErrDuplicateRoutingKey, err)
				}
				return nil, fmt.Errorf("merge sorted-run group: %w", err)
			}
			next = append(next, SortedRun{Path: out, Count: count, Metadata: mergedMeta})
		}
		current = next
	}
	paths = make([]string, len(current))
	for i, run := range current {
		paths[i] = run.Path
	}
	return paths, nil
}

func validateAndPublish(tmpPath, buildDir, outputPath string, expected uint64, metadata Metadata) error {
	cleanup := func() { _ = os.RemoveAll(buildDir) }
	r, err := Open(tmpPath)
	if err != nil {
		cleanup()
		return fmt.Errorf("validate temporary MPHF: %w", err)
	}
	if got := r.Count(); got != expected {
		_ = r.Close()
		cleanup()
		return fmt.Errorf("validate temporary MPHF: got %d entries, want %d", got, expected)
	}
	if r.Metadata() != metadata {
		_ = r.Close()
		cleanup()
		return fmt.Errorf("validate temporary MPHF metadata mismatch")
	}
	if err := r.index.Verify(); err != nil {
		_ = r.Close()
		cleanup()
		return fmt.Errorf("validate temporary MPHF checksum: %w", err)
	}
	if err := r.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close temporary MPHF: %w", err)
	}
	// The temp directory is beside the destination, so this atomic hard link
	// cannot replace an artifact another process already published.
	if err := os.Link(tmpPath, outputPath); err != nil {
		cleanup()
		if errors.Is(err, os.ErrExist) {
			return ErrAlreadyExists
		}
		return fmt.Errorf("publish MPHF: %w", err)
	}
	// Publication has committed; failed cleanup may leak temporary blocks but
	// must not turn a valid published index into an apparent failed build.
	cleanup()
	return nil
}

func encodeRunMetadata(m Metadata) []byte {
	base := encodeMetadata(m)
	out := make([]byte, runFixedSize+len(base))
	i := copy(out, runMagic)
	out[i] = runVersion
	copy(out[i+1:], base)
	return out
}

func decodeRunMetadata(data []byte) (Metadata, error) {
	if len(data) < runFixedSize || string(data[:len(runMagic)]) != runMagic || data[len(runMagic)] != runVersion {
		return Metadata{}, fmt.Errorf("%w: invalid sorted-run metadata", ErrInvalidMetadata)
	}
	return decodeMetadata(data[runFixedSize:])
}

// SortRunPaths returns paths in lexical order for deterministic manifests.
func SortRunPaths(runs []SortedRun) []string {
	paths := make([]string, len(runs))
	for i := range runs {
		paths[i] = runs[i].Path
	}
	slices.Sort(paths)
	return paths
}
