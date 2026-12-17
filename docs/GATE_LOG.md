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

## M2 Crypto layer and M3 Storage, 2026-12-17

A first M2 run of `scripts/verify.sh` was invalidated: files were edited while it ran (clippy,
test, deny and vet FAILED on a half-edited tree). Since then gates run on a clean worktree with
`scripts/gate.sh <commit>`.

Command: `bash scripts/gate.sh 1309a01` (commit "M2 crypto layer and M3 encrypted storage" plus
gate.sh). All 11 steps PASS. 67 tests, including: 9 known-answer tests (Ed25519 reference
vectors, NIST ACVP ML-DSA-65 keygen, BLAKE3 official vectors, SHA-256/SHA3-256, HKDF RFC 5869,
ChaCha20-Poly1305 RFC 8439, XChaCha20-Poly1305 draft vectors, AES-256-GCM NIST CAVS, Argon2id
RFC 9106); tamper tests flipping every byte of hybrid signatures, signed objects, sealed boxes,
call frames and sealed-sender messages; zeroize tests; a two-peer libsignal conversation with
PQXDH and SPQR, out-of-order delivery and replay rejection; storage tests: encrypted at rest (no
plaintext and no SQLite header in any file), wrong key refused, v1 to v2 migration keeps data,
passphrase key file. Fuzz smoke: 7 targets x 60 s, no crash.
Not tested: OS keychain on any platform (no Secret Service, macOS or Windows here).

## M4 Networking, 2026-12-17

Command: `bash scripts/gate.sh da57184`. 10 PASS, 1 FAIL: clippy (`too_many_lines`, 103/100, in
`flink_net::start_node`). Fixed by splitting the function; the fix is in the M5 commit, whose gate
below covers it.

## M5 Mailbox, availability, simulator, 2026-12-17

Command: `bash scripts/gate.sh c4f340e`. All 11 steps PASS. 100 tests.

## M6 Messaging, 2026-12-17

A gate on aa0681e was started as a background job and stopped at the 30-minute job limit before
it finished: no result. M6 is covered by the M6+M7 gate below.

## M6 Messaging and M7 Registry, 2026-12-17

Command: `bash scripts/gate.sh 41613bf`. 10 PASS, 1 FAIL:

```
PASS  cargo fmt --check
PASS  cargo clippy -D warnings
PASS  cargo test
PASS  cargo deny
PASS  cargo audit
PASS  cargo vet
FAIL  cargo geiger report
PASS  fuzz smoke (60s per target)
PASS  typescript type check
PASS  UI CSP check
PASS  release key set is not the test set
```

118 tests passed, 0 failed. Fuzz smoke: 9 targets x 60 s, no crash. The geiger step FAILED
because its "no unsafe in own crates" grep matched the doc comment "unsafe characters removed" in
`flink-chat/src/display_text.rs` (a false positive; every crate has `#![forbid(unsafe_code)]`).
The grep in `verify.sh` now matches only unsafe blocks, functions, impls, traits and externs,
and a grep error (exit code 2) now fails the step instead of passing. The fix is checked in the
next gate.

## M8 Groups and multi-device, M9 Files, 2026-12-17

Command: `bash scripts/gate.sh 11bc006`. All 11 steps PASS:

```
PASS  cargo fmt --check
PASS  cargo clippy -D warnings
PASS  cargo test
PASS  cargo deny
PASS  cargo audit
PASS  cargo vet
PASS  cargo geiger report
PASS  fuzz smoke (60s per target)
PASS  typescript type check
PASS  UI CSP check
PASS  release key set is not the test set
```

131 tests passed, 0 failed, among them the M9 gate tests (1 GiB transfer, corrupted chunk
detected and fetched from another source, resumed download fetches only the missing chunks,
relay download with the sender offline, opt-in swarm) and the M8 tests (removed member cannot
read, revoked device refused). The geiger step passed with the corrected unsafe-code check.
Fuzz smoke: 12 targets x 60 s, no crash. Measured once outside the gate (debug build): 1 GiB
encrypt and store 151 s, download, verify and decrypt 151 s on localhost.

## M10 gate, commit cd6b126 (2026-12-17)

```
==== verify.sh summary ====
PASS  cargo fmt --check
PASS  cargo clippy -D warnings
FAIL  cargo test
PASS  cargo deny
PASS  cargo audit
PASS  cargo vet
PASS  cargo geiger report
PASS  fuzz smoke (60s per target)
PASS  typescript type check
PASS  UI CSP check
PASS  release key set is not the test set
```

The test step failed while compiling: "No space left on device" (a parallel build in the
working copy filled the disk; the linker died with a bus error). No test ran in this gate, so
M10's tests are **not** gated by this run. The gate script now builds without incremental
caches (`CARGO_INCREMENTAL=0`), and the gate is repeated on a later commit that contains M10.

## M10, M11 and M12 gate, commit 6ae52a9 (2026-12-17)

Command: `bash scripts/gate.sh 6ae52a9` (clean worktree, `CARGO_INCREMENTAL=0`). All 11 steps PASS:

```
PASS  cargo fmt --check
PASS  cargo clippy -D warnings
PASS  cargo test
PASS  cargo deny
PASS  cargo audit
PASS  cargo vet
PASS  cargo geiger report
PASS  fuzz smoke (60s per target)
PASS  typescript type check
PASS  UI CSP check
PASS  release key set is not the test set
```

151 tests passed, 0 failed, including the 1 GiB transfer, the desktop command flow (calls and
update status), the M11 call tests (frame round trip, tamper, rotation, wrong key), the M12
release tests (4 of 9 rejected, 5 of 9 accepted, duplicate signer counted once, rollback,
expired, tampered artifact, master keys sign only manifests and rotations, rotation), the
ceremony end to end and a manifest over the DHT. The CSP step ran the Playwright browser test
(UI rendering of injected strings, call loopback with frame encryption). The release-key step
checked that a release build with the test master set fails. Fuzz smoke: 12 targets x 60 s,
no crash. This gate covers M10, whose own gate (cd6b126) ran no tests.

## M13 final gate, commit 9c990ab (2026-12-17)

Command: `bash scripts/gate.sh 9c990ab`. All 11 steps PASS:

```
PASS  cargo fmt --check
PASS  cargo clippy -D warnings
PASS  cargo test
PASS  cargo deny
PASS  cargo audit
PASS  cargo vet
PASS  cargo geiger report
PASS  fuzz smoke (60s per target)
PASS  typescript type check
PASS  UI CSP check
PASS  release key set is not the test set
```

151 tests passed, 0 failed (the latency measurement is ignored by default and was run
separately). This commit contains the M13 domain-separation fix (D-058). The 30-minute fuzz
runs (all 12 targets, no crash) and the reproducible build comparison ran on d7a19e6; the
only code change after it is the latency test helper.
