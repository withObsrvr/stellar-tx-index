# Stellar transaction hash index proposal

**Status:** Accepted by repository owner on 2026-12-08  
**Owner:** OBSRVR  
**Scope:** Transaction-hash lookup for full Stellar history, with `stellar-ingest` as the first producer.

## Problem

`stellar-ingest` produces analytical Parquet and DuckLake datasets. Looking up one transaction by its hash in those files can require scanning a large amount of cold data. DuckLake does not provide a native secondary hash index. We need a compact, durable lookup artifact that can be built during historical ingestion and read independently of DuckLake.

## Goals

- Map every indexed transaction hash to its ledger sequence with bounded lookup work.
- Use a minimal perfect hash function (MPHF), and make the format and implementation comparable to Stellar RPC's cold transaction-hash index.
- Keep the durable index immutable, versioned, checksummed, and rebuildable from ingestion output.
- Let `stellar-ingest` build indexes from its already-decoded transaction data without introducing a second decoder.
- Preserve full-hash verification in the consumer so a fingerprint or MPHF false positive can never return the wrong transaction.
- Keep index artifacts independent of DuckLake and usable from local files or object storage with an explicit cache policy.

## Non-goals for the first release

- Event search indexes.
- A query API or always-on indexing service.
- Replacing the Bronze transaction table or DuckLake.
- Defining operation-level indexes.

## Proposed repository boundary

Create `github.com/withObsrvr/stellar-tx-index` as a Go module. It owns the public index format, builder, reader, validation functions, and a small CLI. Prefer Stellar-maintained packages as implementation dependencies wherever possible, including packages that are internal to a Stellar repository when Go's visibility rules and the package owner permit the dependency. Start by inventorying the packages Stellar RPC uses and the public Stellar libraries available for this job. Use `github.com/stellar/streamhash` for MPHF construction unless that inventory identifies a better supported Stellar building block. Pin dependencies and keep upstream-specific types behind this repo's stable API.

Go's `internal` import rule can make a package unavailable to this module even when its source is present locally. Do not bypass that boundary with a local `replace`, copied source, or a fork presented as the upstream package. If an internal Stellar package is the right reusable building block but cannot legally be imported, prefer asking for or contributing an exported package/API upstream; until then, use its implementation as a reference and depend on the closest supported Stellar library.

Initial public operations:

- `Builder.Add(hash, ledgerSequence)` for transaction identity records.
- `Builder.Finish(ctx, output)` to finalize a complete artifact.
- `Open(path)` and `Lookup(hash)` for read-only lookup.
- `Validate(path)` for structural and checksum validation.

The CLI should provide `build`, `inspect`, `validate`, and `version` commands. Machine-readable JSON output should carry a schema identifier. Logs and progress go to stderr; result data goes to stdout.

## Data and index format direction

Use Stellar transaction hashes as raw 32-byte values at the API boundary. The index may use a 16-byte uniformly distributed routing key for the MPHF, plus a compact ledger offset payload and fingerprint. The artifact metadata must identify the format version, network, covered ledger range, payload base, key derivation/version, record count, and checksum.

A lookup returns a candidate ledger sequence. The caller fetches the transaction and checks its full 32-byte hash before serving it. Index creation must detect duplicate routing keys that refer to different full hashes and fail explicitly; it must not silently omit or misroute a transaction.

Ingestion should emit sorted per-range runs (or bounded unsorted runs that the builder can sort/merge), then build a final MPHF artifact over a configurable coverage window. The initial implementation should compare 10,000-ledger chunks against larger windows before fixing the public artifact geometry; too many tiny MPHF files increase manifest and open costs. Source runs remain available until the final artifact is validated and published.

Artifacts are written to a temporary path, synced and validated, then atomically published where the storage system supports it. A manifest records the immutable artifact URI, format version, ledger range, count, checksum, and build version. Rebuilds publish a new artifact and update the manifest only after validation; readers never observe a partially built index.

## `stellar-ingest` integration

`stellar-ingest` already decodes each ledger and creates transaction records in `Worker.Run`. The worker should send each transaction's outer hash, and its inner hash when fee-bump lookup semantics require it, with the ledger sequence to the index builder while it processes that ledger. The index should not be reconstructed by rereading the Bronze Parquet tables.

Shard completion includes Parquet finalization and durable sorted-run publication; final index artifacts are built and validated after all shard or chunk runs complete. The run manifest/checkpoint records run metadata and final artifact metadata. A crash before final publication can rebuild from retained runs; resumed work checks the secret fingerprint and index settings. The current producer leaves immutable runs available for retry.

Integration should be behind an explicit index-output option initially. The normal Bronze-only path remains available. The new library must not import `stellar-ingest`'s `internal` packages; data crosses the boundary through a small public Go API.

## Compatibility and comparison with Stellar RPC

Prefer direct dependencies on reusable Stellar packages over reimplementing their algorithms. Record the streamhash version, algorithm, key derivation, fingerprint semantics, payload encoding, and metadata layout in this repo. Keep our artifact format version independent from streamhash's container version so the builder can migrate implementations while readers continue to dispatch by format version. For RPC-specific internal packages, first determine whether Go permits the import and whether the package owner supports external reuse. If not, seek an upstream extraction or exported API before considering an independently maintained implementation; any temporary divergence must be explicit and covered by compatibility fixtures.

Before claiming format compatibility with RPC, compare artifacts and lookup results using shared captured ledger fixtures. If byte-level compatibility is not practical, provide an explicit importer/validator or document the semantic differences.

## Rollout

1. Review and accept this proposal; confirm the repository/module owner and artifact storage location.
2. Build the standalone module and CLI around pinned streamhash, with real-ledger fixtures and corruption/duplicate-key failure cases. (Core implementation, durable CLI operation lifecycle, and RPC key-compatibility checks implemented; artifact container remains distinct from RPC.)
3. Benchmark build throughput, peak memory, index size, open time, and lookup latency at representative ledger eras and coverage sizes.
4. Integrate as optional `stellar-ingest` output; shard runs are checkpointed after Parquet close, with chunk aggregation and RPC key derivation implemented. Expand interruption/resume coverage before production backfill.
5. Backfill a limited range, reconcile entry counts and sampled/all lookups against Bronze transactions, then expand coverage.

## Rollback

Disable index output in `stellar-ingest` without affecting Bronze generation. Remove or supersede index manifest entries only after confirming no serving reader depends on them. Existing immutable artifacts remain available for inspection or later rebuilds.

## Open decisions

- Confirm streamhash algorithm choice (compact Bijection versus faster PTRHash) from measured query and build profiles.
- Select index coverage size and whether final MPHF artifacts are stored in object storage, local serving storage, or both.
- Confirm network identity representation and how pubnet/testnet artifacts are isolated.
- Confirm whether the first consumer is a local library, a query service, or both; that determines object-store range reads and cache behavior.
