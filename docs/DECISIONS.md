# Decisions

Decisions taken where the specification is silent or two of its rules meet. Each entry names
the choice and the reason. Rule 1: when in doubt, the more conservative option.

| Id | Decision | Reason |
|----|----------|--------|
| D-001 | Toolchain pinned to Rust 1.98.1. | The pinned libsignal release (v0.109.3) declares `1.98.1` in its own `rust-toolchain`. Using the same compiler avoids untested combinations. |
| D-002 | Licence `AGPL-3.0-only`. | Exact SPDX identifier in libsignal v0.109.3 `Cargo.toml` (`license = "AGPL-3.0-only"`). |
| D-003 | `rand_core` 0.9 / `getrandom` 0.3 instead of the newest 0.10 / 0.4. | libsignal v0.109.3 takes `rand` 0.9 RNG traits in its API. A second RNG stack would duplicate code and invite mixing. Both are still maintained (rand_core 0.9.5: 2026-01, getrandom 0.3.4: 2025-10). |
| D-004 | `secrecy` is not used; secrets are wrapped in own newtypes over `zeroize::Zeroizing` without `Debug`/`Display`. | `secrecy` 0.10.3 (2024-10-09) has had no release for more than 24 months, which is a stop condition. The wrapper is glue (no cryptography): it only zeroizes and hides contents. |
| D-005 | `subtle` is used for constant-time equality despite no release since 2024-06-24. | It is already a hard dependency of the mandated libsignal and of every RustCrypto crate, so avoiding it removes no code. Recorded as an open question (OQ-002). |
| D-006 | TypeScript 6.0.3 as the single npm dev dependency instead of 7.0.2. | 7.x pulls 20 platform-specific native optional packages; 6.0.3 is one pure-JS package with no dependencies. Smaller supply chain. |
| D-007 | Licence allowlist in `deny.toml` is exactly the spec list (MIT, Apache-2.0, BSD-2/3, ISC, MPL-2.0) plus `AGPL-3.0-only` for libsignal and our own code. | Spec section 3. Any further licence is added only with an entry here. |
| D-008 | `panic = "abort"` in release builds. | A panic is an internal invariant failure; aborting avoids continuing in an inconsistent state with secrets in memory. |
| D-009 | The production master set in `master/keys.json` is a placeholder with zero keys; release builds refuse to compile with it. | The nine keys must come from a real offline ceremony by nine people. Generating them here would be a fake. |
| D-010 | CI uses `actions/checkout` v7.0.1 and `actions/setup-node` v7.2.0 pinned by commit SHA. | Spec section 8. SHAs resolved with `git ls-remote` on 2026-12-17. |
| D-011 | The reproducible-build container is `rust:1.98.1-slim-bookworm` pinned by digest `sha256:ff5214...e730`. | Digest read from registry-1.docker.io on 2026-12-17. |
| D-012 | Clippy pedantic as warnings, with `module_name_repetitions`, `must_use_candidate`, `missing_errors_doc` and `missing_panics_doc` allowed. | These do not find bugs; the strict lints the spec names (unwrap, expect, panic, indexing, arithmetic) are denied where the spec requires it. |
| D-013 | `deny.toml` allows `Unicode-3.0` only for `unicode-ident` and `Zlib` only for `foldhash`, as per-crate exceptions. | Both are build-time only (proc-macro2, prost-build) and are permissive, AGPL-compatible licences outside the spec list. A global allow would be wider than needed. |
