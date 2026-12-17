# Dependencies

Every dependency, with the checks from spec section 3. Facts were read from crates.io
(`scripts/dep_info.py`), the project repository and `git ls-remote` on the date given.
Typosquat check: the repository URL on crates.io was compared with the official project and the
crate owners with the project's maintainers. Versions are pinned exactly in `Cargo.toml`
(`=x.y.z`) and `Cargo.lock` is committed. Transitive dependencies are covered by `cargo deny`,
`cargo audit` and `cargo vet` in `scripts/verify.sh`.

## Rust: direct dependencies

| Crate | Version | Licence | Repository | Owners | Release date | Checked | Reason |
|-------|---------|---------|------------|--------|--------------|---------|--------|

## npm (development only)

| Package | Version | Integrity | Reason |
|---------|---------|-----------|--------|
| typescript | 6.0.3 | sha512-y2TvuxSZPDyQakkFRPZHKFm+KKVqIisdg9/CZwm9ftvKXLP8NRWj38/ODjNbr43SsoXqNuAisEf1GdCxqWcdBw== | Type check and compile the UI (spec allows exactly this one). No dependencies of its own. Checked 2026-12-17. |

## Tools (not linked into any binary)

| Tool | Version | Checked | Use |
|------|---------|---------|-----|
| Rust toolchain | 1.98.1 | 2026-12-17 | compiler (D-001) |
| nightly toolchain | rolling | 2026-12-17 | cargo-fuzz only, never for shipped code |
| cargo-deny | 0.22.3 | 2026-12-17 | licences, bans, sources, advisories |
| cargo-audit | 0.23.0 | 2026-12-17 | RustSec advisories |
| cargo-vet | 0.10.5 | 2026-12-17 | audit records |
| cargo-fuzz | 0.13.2 | 2026-12-17 | fuzzing |
| cargo-geiger | 0.14.0 | 2026-12-17 | unsafe report |
| cargo-auditable | 0.7.8 | 2026-12-17 | dependency list embedded in release binaries |
| protoc | 3.21.12 (Ubuntu 24.04 package) | 2026-12-17 | needed by libsignal's prost-build step |
| coturn | deployment only | - | TURN server, not part of the code base |
