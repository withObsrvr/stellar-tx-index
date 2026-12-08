// Package txindex builds and reads compact immutable transaction-hash indexes.
// The file format wraps Stellar's StreamHash MPHF format with versioned
// metadata and a stable transaction-hash-to-ledger API.
package txindex

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/dchest/siphash"
	"github.com/stellar/streamhash"
)

const (
	// FormatVersion versions this package's metadata contract independently of
	// the StreamHash container format.
	FormatVersion uint8 = 1
	// RoutingKeySize is the key width StreamHash uses for an MPHF query.
	RoutingKeySize = 16
	// PayloadSize stores a ledger offset in three bytes, enough for a 10M-ledger
	// window while keeping the per-entry payload compact.
	PayloadSize = 3
	// FingerprintSize screens non-member queries before the caller fetches and
	// verifies the transaction from its ledger.
	FingerprintSize   = 1
	metadataMagic     = "STXIDX"
	metadataFixedSize = len(metadataMagic) + 1 + 4 + 4 + 4 + 2 + 16
)

var (
	ErrNotFound        = streamhash.ErrNotFound
	ErrClosed          = errors.New("stellar-tx-index: reader closed")
	ErrInvalidMetadata = errors.New("stellar-tx-index: invalid metadata")
	ErrAlreadyExists   = errors.New("stellar-tx-index: output already exists")
)

// Metadata describes the network and ledger coverage of an index. PayloadBase
// is the ledger subtracted before storing a 24-bit payload. RoutingSecret is
// used to blind hashes into uniformly distributed 128-bit MPHF keys.
type Metadata struct {
	Network       string
	PayloadBase   uint32
	FirstLedger   uint32
	LastLedger    uint32
	RoutingSecret [RoutingKeySize]byte
}

// Entry is one transaction hash and the ledger that contains it. For fee-bump
// support, producers add both the outer and inner transaction hash as entries.
type Entry struct {
	Hash           [32]byte
	LedgerSequence uint32
}

// BuildConfig controls one immutable index build.
type BuildConfig struct {
	ExpectedEntries uint64
	Metadata        Metadata
	TempDir         string
	Workers         int
	Algorithm       string
}

// Builder adds entries to a bounded-memory StreamHash builder. ExpectedEntries
// must be known before construction; callers streaming ingestion can spool
// compact records to disk, count them, then replay that spool into this builder.
type Builder struct {
	inner      *streamhash.UnsortedBuilder
	meta       Metadata
	count      uint64
	expected   uint64
	outputPath string
	buildDir   string
	indexPath  string
	finished   bool
	closed     bool
}

// NewBuilder creates an index at outputPath. On failure, the partial file is
// removed by StreamHash. The parent directory must already exist.
func NewBuilder(ctx context.Context, outputPath string, cfg BuildConfig) (*Builder, error) {
	if outputPath == "" {
		return nil, fmt.Errorf("output path is required")
	}
	if cfg.Metadata.Network == "" {
		return nil, fmt.Errorf("network is required")
	}
	if cfg.Metadata.LastLedger < cfg.Metadata.FirstLedger || cfg.Metadata.PayloadBase > cfg.Metadata.FirstLedger {
		return nil, fmt.Errorf("invalid ledger coverage %d-%d with payload base %d", cfg.Metadata.FirstLedger, cfg.Metadata.LastLedger, cfg.Metadata.PayloadBase)
	}
	if uint64(cfg.Metadata.LastLedger-cfg.Metadata.PayloadBase) > payloadMax {
		return nil, fmt.Errorf("ledger coverage does not fit a %d-byte payload", PayloadSize)
	}
	if len(cfg.Metadata.Network) > 65536-metadataFixedSize {
		return nil, fmt.Errorf("network identifier is too long")
	}
	workers := cfg.Workers
	if workers < 0 {
		return nil, fmt.Errorf("workers must be >= 0")
	}
	if _, err := os.Lstat(outputPath); err == nil {
		return nil, ErrAlreadyExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("check output path: %w", err)
	}
	buildDir, err := os.MkdirTemp(filepath.Dir(outputPath), ".stellar-tx-index-build-")
	if err != nil {
		return nil, fmt.Errorf("create build directory beside output: %w", err)
	}
	indexPath := filepath.Join(buildDir, "index.stx")
	algorithm, err := parseAlgorithm(cfg.Algorithm)
	if err != nil {
		_ = os.RemoveAll(buildDir)
		return nil, err
	}
	inner, err := streamhash.NewUnsortedBuilder(ctx, indexPath, cfg.ExpectedEntries, cfg.TempDir,
		streamhash.WithPayload(PayloadSize),
		streamhash.WithFingerprint(FingerprintSize),
		streamhash.WithMetadata(encodeMetadata(cfg.Metadata)),
		streamhash.WithWorkers(workers),
		streamhash.WithAlgorithm(algorithm),
		streamhash.WithBytesPerSync(1<<20),
	)
	if err != nil {
		_ = os.RemoveAll(buildDir)
		return nil, fmt.Errorf("create MPHF builder: %w", err)
	}
	return &Builder{inner: inner, meta: cfg.Metadata, expected: cfg.ExpectedEntries, outputPath: outputPath, buildDir: buildDir, indexPath: indexPath}, nil
}

const payloadMax = uint64(1)<<(8*PayloadSize) - 1

// Add appends an entry. It is not safe to call Add concurrently; use one
// producer goroutine per Builder. Duplicate routing keys fail at Finish.
func (b *Builder) Add(entry Entry) error {
	if b.closed || b.finished {
		return ErrClosed
	}
	if entry.LedgerSequence < b.meta.FirstLedger || entry.LedgerSequence > b.meta.LastLedger {
		return fmt.Errorf("ledger %d outside indexed coverage %d-%d", entry.LedgerSequence, b.meta.FirstLedger, b.meta.LastLedger)
	}
	payload := uint64(entry.LedgerSequence - b.meta.PayloadBase)
	if payload > payloadMax {
		return fmt.Errorf("ledger offset %d does not fit payload", payload)
	}
	key := RoutingKey(b.meta.RoutingSecret, entry.Hash)
	if err := b.inner.AddKey(key[:], payload); err != nil {
		return fmt.Errorf("add transaction hash: %w", err)
	}
	b.count++
	return nil
}

// Finish completes and syncs the MPHF. The entry count must equal the build
// configuration's ExpectedEntries. Finish is idempotent after completion.
func (b *Builder) Finish() error {
	if b.finished {
		return nil
	}
	if b.closed {
		return ErrClosed
	}
	if err := b.inner.Finish(); err != nil {
		b.closed = true
		_ = os.RemoveAll(b.buildDir)
		return fmt.Errorf("finish MPHF: %w", err)
	}
	if err := validateAndPublish(b.indexPath, b.buildDir, b.outputPath, b.expected, b.meta); err != nil {
		b.closed = true
		return err
	}
	b.finished = true
	b.closed = true
	return nil
}

// Close aborts an unfinished build and cleans its temporary files.
func (b *Builder) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	closeErr := b.inner.Close()
	removeErr := os.RemoveAll(b.buildDir)
	if closeErr != nil || removeErr != nil {
		return fmt.Errorf("close builder: %w", errors.Join(closeErr, removeErr))
	}
	return nil
}

// Count returns how many entries have been added so far.
func (b *Builder) Count() uint64 { return b.count }

// Reader provides concurrent read-only lookups. It is not safe to call Close
// concurrently with Lookup; callers should drain in-flight lookups first.
type Reader struct {
	index  *streamhash.PayloadIndex
	meta   Metadata
	closed bool
}

// Open opens and validates the package metadata, payload width, and fingerprint
// width before serving lookups.
func Open(path string) (*Reader, error) {
	idx, err := streamhash.OpenPayload(path)
	if err != nil {
		return nil, fmt.Errorf("open MPHF %s: %w", path, err)
	}
	stats := idx.Stats()
	if stats.PayloadSize != PayloadSize || stats.FingerprintSize != FingerprintSize {
		_ = idx.Close()
		return nil, fmt.Errorf("%w: got payload/fingerprint widths %d/%d, want %d/%d", ErrInvalidMetadata, stats.PayloadSize, stats.FingerprintSize, PayloadSize, FingerprintSize)
	}
	meta, err := decodeMetadata(idx.UserMetadata())
	if err != nil {
		_ = idx.Close()
		return nil, err
	}
	if err := validateMetadata(meta); err != nil {
		_ = idx.Close()
		return nil, err
	}
	return &Reader{index: idx, meta: meta}, nil
}

// Lookup returns the candidate ledger for hash. The caller must verify the
// full transaction hash after reading the transaction from that ledger: the
// MPHF fingerprint can admit a false positive.
func (r *Reader) Lookup(hash [32]byte) (uint32, error) {
	if r.closed {
		return 0, ErrClosed
	}
	key := RoutingKey(r.meta.RoutingSecret, hash)
	_, payload, err := r.index.QueryPayload(key[:])
	if err != nil {
		if errors.Is(err, streamhash.ErrNotFound) {
			return 0, ErrNotFound
		}
		return 0, fmt.Errorf("query MPHF: %w", err)
	}
	maxOffset := uint64(r.meta.LastLedger - r.meta.PayloadBase)
	minOffset := uint64(r.meta.FirstLedger - r.meta.PayloadBase)
	if payload < minOffset || payload > maxOffset {
		return 0, fmt.Errorf("%w: payload offset %d outside %d-%d", ErrInvalidMetadata, payload, minOffset, maxOffset)
	}
	return r.meta.PayloadBase + uint32(payload), nil
}

// Metadata returns a copy of the index metadata.
func (r *Reader) Metadata() Metadata { return r.meta }

// Count returns the number of indexed keys.
func (r *Reader) Count() uint64 { return r.index.NumKeys() }

// Close releases the mmap. It is idempotent.
func (r *Reader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	if err := r.index.Close(); err != nil {
		return fmt.Errorf("close MPHF: %w", err)
	}
	return nil
}

// Validate verifies the StreamHash checksums and this package's metadata.
func Validate(path string) (Metadata, uint64, error) {
	r, err := Open(path)
	if err != nil {
		return Metadata{}, 0, err
	}
	defer r.Close()
	if err := r.index.Verify(); err != nil {
		return Metadata{}, 0, fmt.Errorf("verify MPHF: %w", err)
	}
	return r.Metadata(), r.Count(), nil
}

// RoutingKey applies SipHash-2-4-128, matching Stellar RPC's tx-hash keying.
func RoutingKey(secret [RoutingKeySize]byte, hash [32]byte) [RoutingKeySize]byte {
	r0, r1 := siphash.Hash128(binary.LittleEndian.Uint64(secret[:8]), binary.LittleEndian.Uint64(secret[8:]), hash[:])
	var out [RoutingKeySize]byte
	binary.LittleEndian.PutUint64(out[:8], r0)
	binary.LittleEndian.PutUint64(out[8:], r1)
	return out
}

// DeriveRoutingSecret matches Stellar RPC's txhash cold-index secret
// derivation: HKDF-SHA256(catalogSecret, nil, "txhash" || uint32(indexID, BE), 16).
// The returned per-index key is stored in index metadata, as in RPC. The
// catalog secret must be non-empty and must be provisioned independently.
func DeriveRoutingSecret(catalogSecret []byte, indexID uint32) ([RoutingKeySize]byte, error) {
	var secret [RoutingKeySize]byte
	if len(catalogSecret) == 0 {
		return secret, fmt.Errorf("catalog secret must not be empty")
	}
	info := binary.BigEndian.AppendUint32([]byte("txhash"), indexID)
	derived, err := hkdf.Key(sha256.New, catalogSecret, nil, string(info), RoutingKeySize)
	if err != nil {
		return secret, fmt.Errorf("derive tx-hash routing secret: %w", err)
	}
	copy(secret[:], derived)
	return secret, nil
}

func parseAlgorithm(name string) (streamhash.Algorithm, error) {
	switch name {
	case "", "bijection":
		return streamhash.AlgoBijection, nil
	case "ptrhash":
		return streamhash.AlgoPTRHash, nil
	default:
		return 0, fmt.Errorf("unsupported algorithm %q (choose bijection or ptrhash)", name)
	}
}

func encodeMetadata(m Metadata) []byte {
	out := make([]byte, metadataFixedSize+len(m.Network))
	i := copy(out, metadataMagic)
	out[i] = FormatVersion
	i++
	binary.LittleEndian.PutUint32(out[i:i+4], m.PayloadBase)
	i += 4
	binary.LittleEndian.PutUint32(out[i:i+4], m.FirstLedger)
	i += 4
	binary.LittleEndian.PutUint32(out[i:i+4], m.LastLedger)
	i += 4
	binary.LittleEndian.PutUint16(out[i:i+2], uint16(len(m.Network)))
	i += 2
	copy(out[i:i+RoutingKeySize], m.RoutingSecret[:])
	i += RoutingKeySize
	copy(out[i:], m.Network)
	return out
}

func decodeMetadata(encoded []byte) (Metadata, error) {
	if len(encoded) < metadataFixedSize || string(encoded[:len(metadataMagic)]) != metadataMagic {
		return Metadata{}, fmt.Errorf("%w: bad metadata magic or truncated header", ErrInvalidMetadata)
	}
	i := len(metadataMagic)
	if encoded[i] != FormatVersion {
		return Metadata{}, fmt.Errorf("%w: unsupported format version %d", ErrInvalidMetadata, encoded[i])
	}
	i++
	m := Metadata{}
	m.PayloadBase = binary.LittleEndian.Uint32(encoded[i : i+4])
	i += 4
	m.FirstLedger = binary.LittleEndian.Uint32(encoded[i : i+4])
	i += 4
	m.LastLedger = binary.LittleEndian.Uint32(encoded[i : i+4])
	i += 4
	networkSize := int(binary.LittleEndian.Uint16(encoded[i : i+2]))
	i += 2
	copy(m.RoutingSecret[:], encoded[i:i+RoutingKeySize])
	i += RoutingKeySize
	if len(encoded)-i != networkSize {
		return Metadata{}, fmt.Errorf("%w: network identifier length mismatch", ErrInvalidMetadata)
	}
	m.Network = string(encoded[i:])
	return m, nil
}

func validateMetadata(m Metadata) error {
	if m.Network == "" || len(m.Network) > 65536-metadataFixedSize || m.LastLedger < m.FirstLedger || m.PayloadBase > m.FirstLedger || uint64(m.LastLedger-m.PayloadBase) > payloadMax {
		return fmt.Errorf("%w: invalid network or ledger coverage", ErrInvalidMetadata)
	}
	return nil
}

// ReadMetadata reads metadata without exposing streamhash-specific types.
func ReadMetadata(path string) (Metadata, error) {
	info, err := os.Stat(path)
	if err != nil {
		return Metadata{}, err
	}
	if !info.Mode().IsRegular() {
		return Metadata{}, fmt.Errorf("index path is not a regular file")
	}
	r, err := Open(path)
	if err != nil {
		return Metadata{}, err
	}
	defer r.Close()
	return r.Metadata(), nil
}
