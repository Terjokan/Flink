#!/usr/bin/env bash
# Installs the exact tool versions used by scripts/verify.sh.
set -eu
TOOLCHAIN=1.98.1
rustup toolchain install "$TOOLCHAIN" --profile minimal -c clippy,rustfmt -t wasm32-unknown-unknown
rustup toolchain install nightly --profile minimal
cargo +"$TOOLCHAIN" install --locked cargo-deny@0.22.3 cargo-audit@0.23.0 cargo-vet@0.10.5 cargo-fuzz@0.13.2 cargo-auditable@0.7.8 wasm-bindgen-cli@0.2.108 b3sum@1.8.9
cargo +"$TOOLCHAIN" install --locked cargo-geiger@0.14.0 || echo "cargo-geiger failed to install: verify.sh will report FAIL for the geiger step"
