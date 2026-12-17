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

### 2026-12-17, commit d7a19e6, host mode

Command: `CARGO_BUILD_JOBS=2 FLINK_REPRO_LOCAL=1 bash scripts/reproducible_build.sh`
(Ubuntu 24.04 host, Rust 1.98.1, protoc 3.21.12, two `git archive` exports in two different
temporary directories, 7 min 31 s and 7 min 18 s). Result: `REPRODUCIBLE: hashes match`.

| Binary | SHA-256 | BLAKE3 |
|---|---|---|
| flink-node | `881546ce4a70cd495bd00c9b2f3c9503cd92370821d4ef07bca153f30b374e28` | `be6021bc77e2cee8dce963cff13557efcf638fc09cac2e402efa35cf8b640f17` |
| ceremony | `2357e73f723196dd2970da919288335c24662579fe9bd5f406b4160816b06a16` | `0440ae8ff119c44f5f6840c6ee4a45a9295c2801f2a181fe8cdb1066690a6cd6` |

Not compared: a build in the pinned container, a build on a second machine, the desktop app and
the WASM bundle (OQ-039).
