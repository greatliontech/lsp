# Security Policy

## Supported Versions

Security fixes are released on the latest minor version on `main`.

## Reporting a Vulnerability

Please report suspected vulnerabilities privately through GitHub's [Private Vulnerability Reporting](https://github.com/greatliontech/lsp/security/advisories/new) rather than opening a public issue.

Include:

- A description of the affected package (`uri`, `jsonrpc2`, or `protocol`) and reachable attack surface (framing, JSON-RPC envelope parsing, LSP codec decoding, URI parsing, or RPC dispatch).
- Minimal reproduction input or a failing test case.
- Observed impact (for example, panic, stack exhaustion, unbounded memory allocation, deadlock, or request smuggling).

We will acknowledge reports and coordinate a fix and disclosure timeline promptly.
