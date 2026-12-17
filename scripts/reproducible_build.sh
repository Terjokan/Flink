#!/usr/bin/env bash
# Builds the release binaries twice from scratch and compares SHA-256 and BLAKE3 hashes.
# Default: inside the container image pinned by digest. FLINK_REPRO_LOCAL=1 builds on the host
# (same flags, two separate target dirs and checkout paths) for machines without docker.
set -eu
cd "$(dirname "$0")/.."
IMAGE="docker.io/library/rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730"
EPOCH=$(git log -1 --format=%ct)
BINS="flink-node flink-ceremony"

build_once() {
    local out="$1"
    local src
    src=$(mktemp -d)
    git archive HEAD | tar -x -C "$src"
    if [ "${FLINK_REPRO_LOCAL:-0}" = "1" ]; then
        (cd "$src" && SOURCE_DATE_EPOCH="$EPOCH" CARGO_TARGET_DIR="$src/target" \
            RUSTFLAGS="--remap-path-prefix=$src=/build --remap-path-prefix=$HOME/.cargo=/cargo -C strip=symbols" \
            cargo build --locked --release -p flink-node -p flink-ceremony)
    else
        docker run --rm -v "$src:/build" -w /build -e SOURCE_DATE_EPOCH="$EPOCH" \
            -e RUSTFLAGS="--remap-path-prefix=/build=/build --remap-path-prefix=/usr/local/cargo=/cargo -C strip=symbols" \
            "$IMAGE" sh -c 'apt-get update -qq && apt-get install -y -qq protobuf-compiler >/dev/null && cargo build --locked --release -p flink-node -p flink-ceremony'
    fi
    mkdir -p "$out"
    for b in $BINS; do cp "$src/target/release/$b" "$out/"; done
    rm -rf "$src"
}

hash_dir() {
    for b in $BINS; do
        printf '%s sha256=%s blake3=%s\n' "$b" "$(sha256sum "$1/$b" | cut -d' ' -f1)" "$(b3sum --no-names "$1/$b" 2>/dev/null || echo n/a)"
    done
}

A=$(mktemp -d); B=$(mktemp -d)
build_once "$A"
build_once "$B"
hash_dir "$A" | tee target-repro-a.txt
hash_dir "$B" | tee target-repro-b.txt
if diff -u target-repro-a.txt target-repro-b.txt; then
    echo "REPRODUCIBLE: hashes match"
else
    echo "NOT REPRODUCIBLE: hashes differ"
    exit 1
fi
