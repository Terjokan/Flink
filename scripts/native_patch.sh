#!/usr/bin/env bash
# Prepares apps/native/patched/libp2p-swarm, which the native app needs before its first build.
# libp2p-swarm 0.48.0 asks for exactly wasm-bindgen-futures 0.4.58, gpui for a newer one. Both
# only matter in a browser, but cargo refuses to choose. This takes the published crate, checks
# its hash (the one in Cargo.lock) and loosens that one line; the code stays as it is.
set -euo pipefail
cd "$(dirname "$0")/.."
out=apps/native/patched/libp2p-swarm
[ -f "$out/Cargo.toml" ] && exit 0
sha=$(grep -A3 '^name = "libp2p-swarm"$' Cargo.lock | sed -n 's/^checksum = "\(.*\)"/\1/p')
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL https://static.crates.io/crates/libp2p-swarm/libp2p-swarm-0.48.0.crate -o "$tmp/crate.tgz"
echo "$sha  $tmp/crate.tgz" | sha256sum -c --quiet
tar -xzf "$tmp/crate.tgz" -C "$tmp" --no-same-owner
manifest="$tmp/libp2p-swarm-0.48.0/Cargo.toml"
grep -q '^version = "=0.4.58"$' "$manifest"
sed -i 's/^version = "=0.4.58"$/version = "0.4.58"/' "$manifest"
mkdir -p "$(dirname "$out")"
mv "$tmp/libp2p-swarm-0.48.0" "$out"
