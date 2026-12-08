# stellar-tx-index

Build and query compact, immutable transaction-hash indexes for Stellar history. The Go library and CLI use Stellar's [`streamhash`](https://github.com/stellar/streamhash) MPHF implementation. DuckLake remains the analytical store; this project supplies the hash-directed lookup artifact.

## Status

Early implementation. The local-file builder and reader are available; the artifact geometry and object-storage publication contract are not yet stable.

## Quick start

Requires Go 1.26 or later.

```sh
go build ./cmd/stellar-tx-index
stellar-tx-index version
stellar-tx-index build --help
```

The `build` command reads `stellar.tx_index.record.v1` JSON Lines. It starts a background build and returns a stable operation ID. Each record contains the network, a lowercase or uppercase 64-character transaction hash, and its ledger sequence:

```json
{"schema":"stellar.tx_index.record.v1","network":"pubnet","hash":"<64 hex characters>","ledger_sequence":64000000}
```

Build an index with a 16-byte secret supplied through a file (never through argv):

```sh
stellar-tx-index build \
  --input transaction-hashes.ndjson \
  --index-path ./pubnet-64000000.stx \
  --network pubnet \
  --first-ledger 64000000 --last-ledger 64009999 \
  --secret-file ./routing-secret.bin \
  --run-size 1000000 --workers 8 --output json
```

Track or cancel the returned operation:

```sh
stellar-tx-index operation inspect <operation-id>
stellar-tx-index operation events --follow <operation-id>
stellar-tx-index operation wait --for succeeded --timeout 2h <operation-id>
stellar-tx-index operation cancel <operation-id>
```

Operation state and event records are stored under `$XDG_STATE_HOME/stellar-tx-index/operations` or `~/.local/state/stellar-tx-index/operations`. Set `STELLAR_TX_INDEX_STATE_DIR` to choose another local directory.

Inspect or verify it:

```sh
stellar-tx-index inspect --index-path ./pubnet-64000000.stx
stellar-tx-index validate --index-path ./pubnet-64000000.stx --output json
```

The index stores a 24-bit offset from `payload_base`, a one-byte membership fingerprint, and the MPHF structure. The routing secret is included in the metadata so a reader can derive the same routing keys; it is **not encryption**. Protect index artifacts accordingly. A successful lookup returns a candidate ledger; consumers must read the transaction and verify its full 32-byte hash before using it.

## Library

`txindex.NewRunBuilder` accepts records in one pass and spills bounded, sorted StreamHash files. `BuildFromRuns` compacts large run sets and finalizes one MPHF for the requested coverage range. Callers may retain the run files until the final artifact has been validated and published. `txindex.NewBuilder` is also available when the expected entry count is known. `txindex.Open` returns a concurrent read-only reader; `Lookup` returns `ErrNotFound` when the membership fingerprint rejects a non-member.

Fee-bump-aware producers add both the outer and inner transaction hashes. The index API deliberately accepts only hash and ledger identity; it does not decode XDR or depend on `stellar-ingest` internals.

## CLI contract

- `--output` chooses `table` or one-document `json` output. Logs go to stderr.
- JSON records include a schema identifier. Ledger sequences are unsigned 32-bit values and remain exact in JSON.
- Exit codes follow the OBSRVR CLI standard: 0 success, 1 operation failure, 2 usage/configuration, 3 missing resource, 8 data validation failure, and 130/143 on clean interruption.
- `completion bash|zsh|fish` prints shell completion definitions.

The JSON Lines input schema is [`docs/tx-index-record.schema.json`](docs/tx-index-record.schema.json). Repository-specific rules and current gaps are in [`docs/engineering-profile.md`](docs/engineering-profile.md).
Key derivation and format differences from Stellar RPC are recorded in [`docs/rpc-compatibility.md`](docs/rpc-compatibility.md).
