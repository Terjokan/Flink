# Open questions

Items that could not be resolved or verified, or that hit a stop condition (spec section 11).

| Id | Item | Status |
|----|------|--------|
| OQ-001 | `secrecy` (approved list) has had no release for more than 24 months (last 0.10.3, 2024-10-09). Stop condition. Replaced by a zeroizing newtype (D-004). | Resolved by decision; needs owner review. |
| OQ-002 | `subtle` (approved list) has had no release for more than 24 months (last 2.6.1, 2024-06-24). It is a transitive dependency of libsignal and RustCrypto, so it cannot be removed. Used for constant-time comparison (D-005). Successor candidate: RustCrypto `ctutils`, not on the approved list. | Open. Owner must accept or approve `ctutils`. |
| OQ-003 | The crates.io name `libsignal-protocol` belongs to an unrelated 2019 crate (Michael-F-Bryan). Signal's crate of the same name is only available from the git repository. Flink uses the git tag and `deny.toml` bans the crates.io one. | Mitigated. |
| OQ-004 | The production master key set does not exist. A ceremony with nine real key holders is required before any release (D-009). | Open, needs humans. |
| OQ-005 | Spec says "ML-KEM"; libsignal v0.109.3 production PQXDH uses Kyber1024 (round-3 Kyber), with ML-KEM-1024 only behind an unstable feature flag (D-014). Flink follows libsignal's production choice. | Open: switch when libsignal makes ML-KEM its default. |
| OQ-006 | libsignal sealed sender v1 (the metadata layer that hides the sender) is classical (X25519 + AES-CTR/HMAC). A future quantum attacker who records traffic could learn *who* sent a message to whom, not its content (content is PQXDH + SPQR). No PQ sealed-sender exists in libsignal v0.109.3. | Open, known limit. Listed in THREAT_MODEL. |
| OQ-007 | libcrux key types (`MLDSASigningKey`) do not zeroize themselves. Flink zeroizes its own copy on drop, but temporary copies inside libcrux functions cannot be wiped from outside. | Open, library limitation. |
| OQ-008 | The crates.io repository field of `libcrux-ml-dsa` points to `github.com/celabshq/libcrux`; `github.com/cryspen/libcrux` resolves to the same repository (same HEAD `7642478...` on 2026-12-17) and the crate owners are the Cryspen maintainers. Treated as a project rename. | Verified by git, needs owner confirmation. |
| OQ-009 | `cargo audit` reports RUSTSEC-2026-0173 (warning, "unmaintained") for `proc-macro-error2` 2.0.1, a build-time proc-macro used by `hax-lib-macros`, pulled in by libcrux (through libsignal's ML-KEM and through libcrux-ml-dsa). It is not a vulnerability and is not linked into binaries, but it cannot be removed without changing mandated libraries. `scripts/verify.sh` fails on vulnerabilities, not on this warning. | Open, upstream. |
| OQ-010 | `cargo audit` warns "unmaintained" (RUSTSEC-2026-0370/0371/0372) for `zvariant`, `zbus_names`, `zvariant_derive`, used by keyring's Linux Secret Service backend (zbus). Not vulnerabilities. Alternative: keyring-core with the libdbus-based `dbus-secret-service-keyring-store`. | Open: decide before release. Keychain use is untested on Linux here (no Secret Service in CI); macOS/Windows untested (no machines). |
