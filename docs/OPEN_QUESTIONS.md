# Open questions

Items that could not be resolved or verified, or that hit a stop condition (spec section 11).

| Id | Item | Status |
|----|------|--------|
| OQ-001 | `secrecy` (approved list) has had no release for more than 24 months (last 0.10.3, 2024-10-09). Stop condition. Replaced by a zeroizing newtype (D-004). | Resolved by decision; needs owner review. |
| OQ-002 | `subtle` (approved list) has had no release for more than 24 months (last 2.6.1, 2024-06-24). It is a transitive dependency of libsignal and RustCrypto, so it cannot be removed. Used for constant-time comparison (D-005). Successor candidate: RustCrypto `ctutils`, not on the approved list. | Open. Owner must accept or approve `ctutils`. |
| OQ-003 | The crates.io name `libsignal-protocol` belongs to an unrelated 2019 crate (Michael-F-Bryan). Signal's crate of the same name is only available from the git repository. Flink uses the git tag and `deny.toml` bans the crates.io one. | Mitigated. |
| OQ-004 | The production master key set does not exist. A ceremony with nine real key holders is required before any release (D-009). | Open, needs humans. |
