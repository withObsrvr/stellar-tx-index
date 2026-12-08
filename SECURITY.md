# Security policy

Please report security vulnerabilities privately to the OBSRVR maintainers. Do not open a public issue containing an exploit or secret.

Routing secrets are not encryption keys. The current index metadata includes the routing secret needed to reproduce MPHF keys. Anyone who can read an artifact can recover that secret, so deployments must protect artifacts and must not use the routing secret to protect other data. Never pass secrets in command-line arguments; use a protected file or environment-based secret provider.

Readers must treat an MPHF result as a candidate and verify the complete transaction hash from the referenced ledger. Do not return a transaction based solely on a fingerprint match.
