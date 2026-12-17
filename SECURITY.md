# Security policy

## Reporting a vulnerability

Report vulnerabilities privately to the maintainers. Do not open a public issue, and do not
test against other people's devices or relays. Include the commit, the steps to reproduce and
what you expected. Reports are answered as soon as a maintainer can.

There is no bug bounty.

## Status

- Flink has **not** had an external audit. Do not rely on it for high-risk use yet.
- No production release exists: the master key ceremony has not been held (OQ-038), so no
  build accepts an update manifest.
- What is not implemented or not tested is listed in docs/FINAL_REPORT.md and
  docs/OPEN_QUESTIONS.md.

## Where to look

- Threat model: [docs/THREAT_MODEL.md](docs/THREAT_MODEL.md)
- Protocol and wire format: [docs/PROTOCOL.md](docs/PROTOCOL.md)
- Release keys and signing: [docs/KEY_HOLDER_GUIDE.md](docs/KEY_HOLDER_GUIDE.md)
- Checking a build: [docs/REPRODUCIBLE_BUILD.md](docs/REPRODUCIBLE_BUILD.md)

## Rules the code follows

- No own cryptography: only the libraries listed in docs/DEPENDENCIES.md.
- `#![forbid(unsafe_code)]` in every own crate; untrusted input never panics (lints) and every
  parser is fuzzed.
- No telemetry, analytics, crash upload or update check to servers outside the signed manifest.
- Secrets never reach logs, error strings or JavaScript (exceptions: the recovery code shown on
  request, safety codes, and call frame secrets handed to the frame-encryption worker, D-054).
