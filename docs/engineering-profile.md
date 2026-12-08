# Engineering profile

## System class and applicable sections

This is a Go library and standalone CLI. The CLI conventions, data-contract, versioning, security, test, build, and documentation requirements in the OBSRVR Engineering Standard apply. The v2.1 document supplied for this work is proposed; its proposed additions are treated as project guidance only where explicitly accepted.

## Contracts owned

- Go module: `github.com/withObsrvr/stellar-tx-index`, currently pre-1.0.
- Index metadata: `STXIDX` wrapper, format version 1, embedded in a Stellar StreamHash MPHF file.
- Input JSON Lines: `stellar.tx_index.record.v1`, schema in `tx-index-record.schema.json`.
- CLI result envelopes: `stellar.tx_index.operation.v1` and `stellar.tx_index.version.v1`.

## Product rules

- MPHF inputs are 16-byte SipHash-128 routing keys, keyed from the complete 32-byte Stellar transaction hash.
- Payloads are three-byte unsigned ledger offsets from an explicit base; the covered range must fit that representation.
- Indexes are immutable. A lookup is a candidate only; verify the full transaction hash from the ledger.
- Network and ledger coverage are part of the index metadata. Never merge records from different networks into one index.
- Prefer Stellar-maintained reusable packages. Go `internal` visibility is respected; seek upstream extraction when needed.

## Exceptions

None recorded.

## Conformance and next gaps

The local build, inspect, validate, version, completion, and operation lifecycle commands are implemented. Build operations run as local detached workers with durable state and event files; they are not managed by a remote control plane. The RPC routing key and catalog-secret derivation are pinned by known-answer fixtures from Stellar RPC. `stellar-ingest` now has optional transaction-index output from decoded rows, including fee-bump inner hashes, bounded shard runs, checkpoint compatibility, and chunk aggregation. The index file wrapper remains intentionally distinct from RPC artifacts; see [RPC compatibility](rpc-compatibility.md). Publication to object storage and serving cache behavior remain open design work.
