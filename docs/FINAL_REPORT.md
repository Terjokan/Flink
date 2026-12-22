# Final report

Flink, milestones M0 to M13 of the specification, worked through in order in one run.
This report is short by design; the details are in docs/GATE_LOG.md (every gate, verbatim),
docs/DECISIONS.md (D-001 to D-059) and docs/OPEN_QUESTIONS.md (OQ-001 to OQ-049).

**Publication.** The GitHub remote is public; operating rule 10 says to keep the repository
private, so nothing was pushed during the run (OQ-025). After the run the owner chose to push
the branch `claude/vibrant-feynman-hyhdt1` to the public repository.

**This is not release-ready.** No production master set exists (OQ-038), browser networking
is missing (OQ-027), several flows exist in the libraries but not in the apps (OQ-040 to
OQ-045), and nothing has had an external audit.

## 1. Milestones

Gate command: `bash scripts/gate.sh <commit>`. It runs `scripts/verify.sh` (fmt, clippy
-D warnings, all tests, cargo deny, cargo audit, cargo vet, geiger report, 60 s fuzz smoke per
target, TypeScript check, CSP check with the browser test, release-key check) on a clean
worktree of the commit.

| Milestone | Status | Gate |
|---|---|---|
| M0 Foundations | done | verify.sh, all PASS |
| M1 Types and wire format | done | all PASS (33 property tests, 6 fuzz targets) |
| M2 Crypto layer | done | gate 1309a01, all PASS (KATs, tamper tests over every byte, zeroize, PQXDH+SPQR conversation) |
| M3 Storage | done; OS keychain untested on any platform | gate 1309a01, all PASS |
| M4 Networking | done | gate da57184: clippy FAIL (function length), fixed; covered by the M5 gate |
| M5 Mailbox and availability | done in the library and simulator; holder weighting, outbox and repair not in the client (OQ-013, OQ-042) | gate c4f340e, all PASS; simulation in section 5 |
| M6 1:1 messaging | done; receipts never sent (OQ-040), mailbox rotation missing (OQ-041) | gate 41613bf: geiger FAIL (false positive in the check), fixed; tests PASS |
| M7 Registry | partly done: library, proofs, split-view test; not wired into the apps or node binary (OQ-044), log in memory only (OQ-015) | gate 41613bf (as above) |
| M8 Groups and multi-device | partly done: groups complete in the core; device linking has no transport or UI (OQ-043); member changes have no UI (OQ-045) | gate 11bc006, all PASS |
| M9 Files | done | gate 11bc006, all PASS (1 GiB transfer, corrupted chunk, resumed download) |
| M10 Desktop and browser UI | partly done: desktop complete for 1:1 and groups; browser without networking (OQ-027); UI checklist 22 PASS, 6 PARTIAL, 4 UNIMPLEMENTED, 1 FAIL (QR density, OQ-012) | gate cd6b126: test step FAIL (disk full, no test ran); covered by gate 6ae52a9, all PASS |
| M11 Calls | partly done: 1:1 calls with frame encryption, tested in the browser loopback; no call between two real machines (CALL_CHECKLIST: 8 of 10 items not done or partial); Linux desktop webview has WebRTC off (OQ-033); no TURN (OQ-035); group calls not in the UI (OQ-032) | gate 6ae52a9, all PASS |
| M12 Release system | partly done: manifests, 5-of-9, rotation, ceremony tool, DHT distribution, desktop status; no HTTPS mirrors, no installer download, no PWA service worker (OQ-036) | gate 6ae52a9, all PASS, every M12 gate case tested |
| M13 Hardening and documents | done with misses: threat model reviewed (one rule violation found and fixed, D-058; review gaps recorded as OQ-040 to OQ-046); 30-minute fuzz of all 12 targets, no crash; two reproducible builds match (host mode only, OQ-039); all documents written; performance measured: memory and first cold start miss their targets (OQ-047), call set-up not measured | gate 9c990ab, all PASS |

## 2. Deviations from the specification

- Call frame keys are a random secret sent inside the pairwise session, not derived from
  libsignal session state, which libsignal does not expose (D-054, OQ-034).
- PQXDH in the pinned libsignal uses Kyber1024 (round 3), not ML-KEM (OQ-005).
- Sealed sender v1 is classical (OQ-006).
- A file manifest carries the blob id (a BLAKE3 commitment to the chunk hashes) instead of
  the hash list; STREAM comes from RustCrypto's `aead-stream` (D-045, OQ-024).
- `secrecy` and `subtle` have had no release for more than 24 months; kept, with the reason
  recorded (OQ-001, OQ-002).
- One libp2p protocol (`/flink/<v>/rpc`) carries all request kinds (D-024).
- Manifest distribution is DHT only; HTTPS mirrors are not implemented (D-056, OQ-036).
- Reproducible builds were compared on the host, not in the pinned container (OQ-039).
- The domain-separation rule was broken by four contexts until the M13 review fixed it (D-058).

## 3. Open questions

All 49 entries are in docs/OPEN_QUESTIONS.md. The ones that block a release:
OQ-004/OQ-038 (no master key ceremony), OQ-027 (browser networking),
OQ-036 (update download, mirrors, PWA), OQ-041 (mailbox rotation, contacts become unreachable
after 44 days), OQ-043 (device linking in the apps), OQ-044 (registry in the apps),
OQ-015 (registry persistence), OQ-012 (invite and QR size).

## 4. Not verified

- OS keychain on any platform; Windows and macOS builds at all; desktop calls between two
  machines; any real network beyond localhost.
- Cold start and memory on a 2020 laptop (measured only in this container, section 5).
- The pinned-container reproducible build (OQ-039); the desktop and WASM artifacts are not in
  the reproducible build.
- Most of the about 700 crates in the desktop tree are exempted in cargo vet, not audited
  (OQ-030).
- No external security review.

## 5. Measurements

### Simulation (docs/SIMULATION_RESULTS.md, 10,000 nodes, 29 simulated days)

| Metric | Target | Measured |
|---|---|---|
| Delivered within TTL, 5 % malicious | at least 99.9 % | 100 % in 5 seeds (20,000 messages each) |
| Delivered, 20 % malicious, 9 copies | no loss | 100 % in 5 seeds |
| DHT lookup steps | logarithmic | mean 3.57 / 4.01 / 4.57 rounds at 1,000 / 10,000 / 100,000 nodes |
| Storage per node | never above quota | max 32 % of quota, 0 refusals |
| Repair to 5 copies | within 1 h | **missed**: 95.9 % to 100 % of holder departures per seed within 1 h (p95 at most 20 min) |

### Performance (release build, this container: 4 cores, 15 GB RAM, Xvfb without GPU)

| Metric | Target | Measured | Command |
|---|---|---|---|
| Local 1:1 message latency, median | below 200 ms | **6.8 ms** (p90 8.0 ms; 1 of 100 fell back to the mailbox, about 3 s, OQ-046) | `cargo test --release -p flink-core --test e2e -- --ignored latency --nocapture` |
| Cold start (process start to first painted screen) | below 2 s | **missed on the first run: 2.3 s**; the next four runs 1.48 to 1.61 s. Not on a 2020 laptop | `bash scripts/measure_desktop.sh` |
| Resident memory, normal session | below 300 MB | **missed: 553 MiB** (app 178, WebKit web process 327, WebKit network process 46) | `bash scripts/measure_desktop.sh` |
| 1:1 call set-up | below 3 s | **not measured** with two real peers (CALL_CHECKLIST item 10) | |

1 GiB file (debug build, localhost, measured in M9): encrypt and store 151 s, download, verify
and decrypt 151 s.

### Fuzzing (M13: 30 minutes per target)

Command: `JOBS=3 FUZZ_SECONDS=1800 bash scripts/fuzz_long.sh` at commit d7a19e6. All 12
targets ran 1,801 s, **no crash, no timeout, no out-of-memory**:

| Target | Runs | Target | Runs |
|---|---|---|---|
| crypto_inputs | 6,742,418 | wire_chat | 44,618,764 |
| chat_inputs | 22,099,078 | wire_identity | 93,592,612 |
| blob_inputs | 38,726,153 | wire_frame | 45,345,345 |
| mailbox_requests | 8,667,379 | wire_mailbox | 43,499,716 |
| registry_inputs | 13,229,827 | wire_registry | 70,249,556 |
| net_frames | 101,549,895 | wire_release (includes 5-of-9 verification) | 47,919,904 |

### Reproducible build

Two builds of commit d7a19e6 (`flink-node`, `ceremony`) in two directories on the host
(`FLINK_REPRO_LOCAL=1`): identical SHA-256 and BLAKE3 (docs/REPRODUCIBLE_BUILD.md). Not done in
the pinned container, and the desktop and WASM artifacts are not covered (OQ-039).

## 6. Live check after the run

The release desktop app was used by hand against local nodes and a second account
(docs/UI_CHECKLIST.md, "Live check"). Account creation, contacts, chat both ways, safety
codes, restart and unlock, settings, German, groups and the new restore from the recovery code
work. Eleven problems were found and fixed, among them a wrong "browser" notice on the desktop,
a missing call button, a missing restore flow, and `flink-node` not being able to join other
nodes. Calls work in the native desktop app (D-084), but were never tried on two real computers (OQ-065).
