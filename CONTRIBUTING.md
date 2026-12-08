# Contributing

Contributions should preserve the format, correctness, and compatibility rules in `AGENTS.md` and `docs/engineering-profile.md`.

Before proposing a public API or format change, update the accepted design proposal or add a superseding ADR. Keep commits focused and use Conventional Commits where practical. Do not include secrets, production data, or credentials in fixtures.

The project uses Go 1.26 or later. Format Go files with `gofmt`; run the checks listed in the repository Makefile (to be added with the initial CI setup) before submitting changes.
