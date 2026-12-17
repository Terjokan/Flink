# Gate log

Every gate run, with the command and the verbatim summary. Newest last.

## M0 Foundations, 2026-12-17

Command: `bash scripts/verify.sh` on the empty workspace (commit "M0").
All 11 steps PASS (fmt, clippy, test, deny, audit, vet, geiger report, fuzz smoke: no targets
yet, TypeScript check, CSP check: no HTML yet, release-key check). First run had two FAILs that
were fixed: cargo-geiger not installed yet; tsconfig mixed DOM and WebWorker libs. The geiger step
was also found to pass vacuously on a virtual manifest and was fixed to require a report.

## M1 Types and wire format, 2026-12-17

Command: `bash scripts/verify.sh` (FLINK_FUZZ_SECONDS=60).
All 11 steps PASS. Property tests: 33 tests in flink-types (proptest, 256-512 cases each).
Fuzz smoke: 6 targets (wire_frame, wire_identity, wire_mailbox, wire_release, wire_registry,
wire_chat), each 61 s, 3.2 M to 4.9 M runs each, no crash.
