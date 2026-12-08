package txindex

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestPubnetFixtureBuildLookupAndValidate(t *testing.T) {
	fixture, err := os.Open("testdata/fixtures/pubnet-ledger-58752000.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer fixture.Close()

	type fixtureRecord struct {
		Hash   string `json:"hash"`
		Ledger uint32 `json:"ledger_sequence"`
	}
	var records []Entry
	scanner := bufio.NewScanner(fixture)
	for scanner.Scan() {
		var rec fixtureRecord
		if err := json.Unmarshal(scanner.Bytes(), &rec); err != nil {
			t.Fatal(err)
		}
		decoded, err := hex.DecodeString(rec.Hash)
		if err != nil || len(decoded) != 32 {
			t.Fatalf("invalid fixture transaction hash %q", rec.Hash)
		}
		var hash [32]byte
		copy(hash[:], decoded)
		records = append(records, Entry{Hash: hash, LedgerSequence: rec.Ledger})
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 {
		t.Fatalf("fixture entries = %d, want 3", len(records))
	}

	root := t.TempDir()
	indexPath := filepath.Join(root, "pubnet.stx")
	var secret [RoutingKeySize]byte
	copy(secret[:], []byte("pubnet-fixture-key"))
	meta := Metadata{Network: "pubnet", PayloadBase: 58752000, FirstLedger: 58752000, LastLedger: 58752000, RoutingSecret: secret}
	builder, err := NewRunBuilder(root, meta, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range records {
		if err := builder.Add(rec); err != nil {
			t.Fatal(err)
		}
	}
	runs, err := builder.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if err := BuildFromRuns(context.Background(), indexPath, runs, meta, BuildOptions{Workers: 2}); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(builder.Directory())

	reader, err := Open(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if got := reader.Count(); got != uint64(len(records)) {
		t.Fatalf("entry count = %d, want %d", got, len(records))
	}
	if got := reader.Metadata(); got.Network != "pubnet" || got.FirstLedger != 58752000 || got.LastLedger != 58752000 {
		t.Fatalf("metadata = %+v", got)
	}
	for _, rec := range records {
		got, err := reader.Lookup(rec.Hash)
		if err != nil {
			t.Fatalf("lookup %x: %v", rec.Hash, err)
		}
		if got != rec.LedgerSequence {
			t.Fatalf("lookup %x = %d, want %d", rec.Hash, got, rec.LedgerSequence)
		}
	}

	// Select a deterministic non-member for which the one-byte fingerprint
	// rejects the query. A fingerprint may admit a false positive by design.
	miss := false
	for i := 0; i < 1024; i++ {
		var candidate [32]byte
		candidate[0] = byte(i)
		candidate[1] = byte(i >> 8)
		if _, err := reader.Lookup(candidate); errors.Is(err, ErrNotFound) {
			miss = true
			break
		}
	}
	if !miss {
		t.Fatal("no candidate was rejected by the membership fingerprint")
	}

	meta, count, err := Validate(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Network != "pubnet" || count != uint64(len(records)) {
		t.Fatalf("validated metadata/count = %+v/%d", meta, count)
	}
	corruptPath := filepath.Join(root, "corrupt.stx")
	data, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(corruptPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Validate(corruptPath); err == nil {
		t.Fatal("Validate accepted a corrupted index")
	}
}

func TestBuildFromRunsRejectsDuplicateRoutingKeyAcrossRuns(t *testing.T) {
	root := t.TempDir()
	meta := Metadata{Network: "pubnet", PayloadBase: 100, FirstLedger: 100, LastLedger: 101}
	builder, err := NewRunBuilder(root, meta, 1)
	if err != nil {
		t.Fatal(err)
	}
	var hash [32]byte
	hash[0] = 1
	for _, ledger := range []uint32{100, 101} {
		if err := builder.Add(Entry{Hash: hash, LedgerSequence: ledger}); err != nil {
			t.Fatal(err)
		}
	}
	runs, err := builder.Finish()
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(builder.Directory())
	err = BuildFromRuns(context.Background(), filepath.Join(root, "duplicate.stx"), runs, meta, BuildOptions{})
	if !errors.Is(err, ErrDuplicateRoutingKey) {
		t.Fatalf("BuildFromRuns error = %v, want ErrDuplicateRoutingKey", err)
	}
}

func TestBuilderRefusesOverwriteAndOutOfRangeEntry(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "existing.stx")
	if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := NewBuilder(context.Background(), path, BuildConfig{Metadata: Metadata{Network: "pubnet", FirstLedger: 1, LastLedger: 1, PayloadBase: 1}})
	if !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("NewBuilder error = %v, want ErrAlreadyExists", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "keep" {
		t.Fatalf("existing output changed: %q, %v", got, err)
	}

	builder, err := NewBuilder(context.Background(), filepath.Join(root, "new.stx"), BuildConfig{
		ExpectedEntries: 1,
		Metadata:        Metadata{Network: "pubnet", FirstLedger: 10, LastLedger: 10, PayloadBase: 10},
		TempDir:         root,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer builder.Close()
	if err := builder.Add(Entry{LedgerSequence: 11}); err == nil {
		t.Fatal("Add accepted an entry outside coverage")
	}
}

func TestMetadataRejectsUnknownFormat(t *testing.T) {
	data := encodeMetadata(Metadata{Network: "pubnet", PayloadBase: 1, FirstLedger: 1, LastLedger: 1})
	data[len(metadataMagic)] = FormatVersion + 1
	if _, err := decodeMetadata(data); !errors.Is(err, ErrInvalidMetadata) {
		t.Fatalf("decodeMetadata error = %v, want ErrInvalidMetadata", err)
	}
}

func TestRPCKeyDerivationCompatibility(t *testing.T) {
	// These known answers are from Stellar RPC's stores/blind_test.go. Keeping
	// them here avoids crossing Go's internal-package boundary while pinning the
	// same HKDF info layout and SipHash key/output byte order.
	catalogSecret := bytes.Repeat([]byte{0x0b}, 32)
	for _, tc := range []struct {
		id   uint32
		want string
	}{
		{0, "16a4530128a224e453bdc45e21190366"},
		{1, "7e84f0acec98ee0c91262f4dbcbc84f1"},
	} {
		got, err := DeriveRoutingSecret(catalogSecret, tc.id)
		if err != nil {
			t.Fatal(err)
		}
		if hex.EncodeToString(got[:]) != tc.want {
			t.Fatalf("derived secret for index %d = %x, want %s", tc.id, got, tc.want)
		}
	}
	secret := [RoutingKeySize]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	hashBytes, _ := hex.DecodeString("11227a8dedcd758a6bc44deee7243cd4b1d668a6c633bff825ba78d77d4ca024")
	var hash [32]byte
	copy(hash[:], hashBytes)
	key := RoutingKey(secret, hash)
	if got, want := hex.EncodeToString(key[:]), "a7d3997c90dd9dbaa329285c690e8aab"; got != want {
		t.Fatalf("RPC routing key = %s, want %s", got, want)
	}
	if _, err := DeriveRoutingSecret(nil, 0); err == nil {
		t.Fatal("empty catalog secret was accepted")
	}
}
