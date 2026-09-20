# Security

## Reporting a vulnerability

Report it privately through GitHub: **Security → Report a vulnerability** on
this repository. Do not open a public issue.

Include the haul version (`haul --version`), what you ran, and what happened.
Leave out credentials, tokens and customer data.

## What haul promises

- Secrets never enter code, config, manifests, cassettes or output. They are
  referenced as `${env:NAME}` or `${secret:NAME}` and read only through
  `haul_core::env::lookup`. `docs/cli-contract.md` lists the rules.
- Connections use rustls with the Mozilla root set. There is no OpenSSL, and
  `deny.toml` keeps it out.
- `haul status`, `haul search`, `haul describe`, `haul check` and `haul mcp` open the warehouse read-only.
- Every dependency is checked against the RustSec advisory database
  (`cargo deny check`) on each pull request.

A report that any of these is broken is a vulnerability.
