#!/usr/bin/env bash
# Vendors all crates and checks them against the hashes in Cargo.lock (cargo verifies the
# .cargo-checksum.json of every vendored crate on build with --offline --locked).
set -eu
cd "$(dirname "$0")/.."
rm -rf vendor
cargo vendor --locked --versioned-dirs vendor > target-vendor-config.toml
mkdir -p .cargo-vendor-check
cp target-vendor-config.toml .cargo-vendor-check/config.toml
# Record a hash of the whole vendor tree so two CI runs can be compared.
find vendor -type f -name '.cargo-checksum.json' -print0 | sort -z | xargs -0 sha256sum | sha256sum | tee target-vendor-tree.sha256
CARGO_HOME_CONFIG="--config .cargo-vendor-check/config.toml"
cargo build --offline --locked $CARGO_HOME_CONFIG --workspace
rm -rf .cargo-vendor-check
echo "vendored build with checksum verification passed"
