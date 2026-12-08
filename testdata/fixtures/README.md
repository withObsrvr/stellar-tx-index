# Test fixtures

`pubnet-ledger-58752000.jsonl` contains the first three transaction hashes extracted from the captured Pubnet `LedgerCloseMeta` fixture `ledger_58752000.bin` in Stellar's Go SDK v0.9.0 (`xdr/testdata/ledger_58752000.bin`). That source fixture is ledger 58,752,000 and contains 249 transactions. The three hashes were read from the actual XDR with the SDK's `LedgerCloseMeta.TransactionHash` view. The raw 1.3 MB source ledger is not duplicated here; the committed records preserve the real-chain values needed for index round-trip tests.
