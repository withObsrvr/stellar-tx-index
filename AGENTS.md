# Agent instructions

## Project purpose

`stellar-tx-index` owns a versioned Go API and on-disk format for compact Stellar transaction-hash indexes. It uses Stellar-maintained building blocks where possible. Transaction lookups are point lookups; the consumer must verify the full transaction hash after locating the ledger.

## Load-bearing rules

1. Prefer supported Stellar packages, including upstream internal packages when Go's import rules and package ownership allow it. Do not bypass Go `internal` boundaries with copied code, a local replacement, or a fork presented as upstream. Ask for an exported upstream API when an internal component is the correct reusable dependency.
2. Keep the public API independent of `stellar-ingest` internal packages. Inputs cross the repo boundary as transaction hashes, ledger sequences, and explicit network/range metadata.
3. Treat index format metadata as a public versioned contract. Reject unknown versions and mismatched coverage; never answer a lookup from malformed metadata.
4. Build immutable files. A failed build must not be mistaken for a complete artifact. Preserve source records until a validated artifact is committed by its caller.
5. A fingerprint is only a membership hint. Consumers verify the complete transaction hash from the source ledger before returning a match.
6. Use real captured Stellar ledger/transaction fixtures for positive behavior. Synthetic keys are only for fault injection.
7. Keep stdout machine-readable when JSON output is selected. Logs and progress go to stderr. Never accept secrets as flag values.

## Working agreement

- Read the engineering profile and applicable design proposal before changing a public contract.
- Keep `domain`/format logic headless; CLI code is an adapter over the library.
- Update `CHANGELOG.md` for user-visible changes and add an ADR when changing the accepted format, security posture, or cross-repo contract.
- Run formatting and relevant checks when requested or required by the task; report what was and was not run.
