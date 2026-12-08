# Stellar RPC compatibility

This package follows the same transaction-hash key and MPHF lookup contract as the cold tx-hash index in `stellar-rpc`:

- RPC derives a per-index 16-byte key with HKDF-SHA256 from the 32-byte catalog secret, no salt, and `"txhash" || uint32(indexID, big-endian)` as the info field. `DeriveRoutingSecret` implements that derivation.
- Both sides calculate SipHash-2-4-128 over the complete 32-byte transaction hash. The two 64-bit result words and secret words use little-endian byte order. `RoutingKey` uses the same `dchest/siphash` package as RPC.
- Both use the first 16 routing-key bytes, a 3-byte little-endian ledger offset, a 1-byte membership fingerprint, and Stellar's `streamhash` MPHF implementation. The payload base is RPC's `MinLedger`; index coverage is `FirstCovered` through `MaxLedger`.
- The selected StreamHash default algorithm is Bijection in both builders unless explicitly overridden.

Known-answer tests copy the published vectors from RPC's `stores/blind_test.go` without importing RPC's Go `internal` packages. The package also pins the routing key for a captured Pubnet transaction hash.

## Artifact compatibility

The MPHF key and payload semantics match, but this package's `STXIDX` metadata wrapper is not byte-compatible with RPC's metadata blob (`version`, `MinLedger`, `FirstCovered`, `MaxLedger`, and secret). RPC's files also rely on its catalog to identify the window and expected coverage. Use the public APIs in this module to build or read its own artifacts; do not point this reader at an RPC artifact. A future importer can be added if a serving use case requires cross-reading. RPC's source is under its Go `internal` boundary, so this module deliberately does not import or copy those packages.
