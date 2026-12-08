# Changelog

All notable changes are documented here. The project is pre-1.0; public APIs and formats may change between minor versions.

## Unreleased

### Added

- StreamHash-backed transaction-hash MPHF format, reader, validation API, and CLI.
- Bounded sorted-run ingestion and multi-pass compaction for large backfills.
- Build, inspect, validate, version, and shell-completion CLI commands with JSON output.
- Persistent local build operations with inspect, event streaming, wait, and cancel commands.
- RPC-compatible routing key derivation and known-answer compatibility fixtures; the on-disk wrapper remains a separately versioned format.
- Captured Pubnet transaction fixture and repository engineering documentation.
