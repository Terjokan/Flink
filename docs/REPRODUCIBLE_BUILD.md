# Reproducible build

Anyone can rebuild Flink from source and check that the result matches the hashes in a signed
release manifest. Key holders must do this before they sign (docs/KEY_HOLDER_GUIDE.md).

## What is pinned

- Compiler: `rust-toolchain.toml` (Rust 1.98.1, the version the pinned libsignal needs).
- Dependencies: `Cargo.lock`, built with `--locked`; `scripts/vendor_check.sh` vendors every
  crate and lets cargo check each one against its checksum.
- Release profile (workspace `Cargo.toml`): `codegen-units = 1`, `lto = true`,
  `opt-level = 3`, `panic = "abort"`, `strip = "symbols"`, `debug = false`.
- Paths: `--remap-path-prefix` for the source directory and the cargo home, so the build
  directory does not end up in the binary.
- Time: `SOURCE_DATE_EPOCH` is the commit time (`git log -1 --format=%ct`).
- Container: `docker.io/library/rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730`.

## How to rebuild and compare

```bash
git checkout <release tag>
bash scripts/reproducible_build.sh
```

The script exports the commit with `git archive` into two fresh directories, builds
`flink-node` and `ceremony` in each, and prints SHA-256 and BLAKE3 of both results
(`target-repro-a.txt`, `target-repro-b.txt`). It fails if they differ.

- Default: the builds run in the pinned container.
- `FLINK_REPRO_LOCAL=1`: the builds run on the host with the same flags, in two different
  directories (this checks that the build directory does not leak into the binary).

Then compare with the manifest: `ceremony verify-manifest master/keys.json manifest.signed`
prints the artifact hashes from a verified manifest; they must equal your hashes.

## Requirements

- `protoc` (protobuf compiler) on the host or in the container; prost-build calls it to
  generate the wire types. The release builds used protoc 3.21.12.
- A C compiler (aws-lc-sys, pulled in by libp2p's QUIC and TLS stack).
- `b3sum` for BLAKE3 hashes (otherwise the script prints `n/a` for BLAKE3).

## What has been checked, and what not

See the "Results" section below. Known gaps:

- The pinned container has no `protoc`, and inside this development environment it could not
  reach Debian package mirrors, so the container mode was **not** run (OQ-039). The comparison
  was made with `FLINK_REPRO_LOCAL=1`.
- The desktop app (Tauri, needs the WebKitGTK development files) and the WASM bundle are not
  yet part of the reproducible build script (OQ-039).

## Results
