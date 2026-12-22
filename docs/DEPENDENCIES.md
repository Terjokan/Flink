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
| prost | =0.14.6 | Apache-2.0 | https://github.com/tokio-rs/prost | danburkert, github:tokio-rs:prost-core | 2026-11-12 | 2026-12-17 | protobuf wire format (approved) |
| prost-build | =0.14.6 | Apache-2.0 | https://github.com/tokio-rs/prost | danburkert, github:tokio-rs:prost-core | 2026-11-12 | 2026-12-17 | protobuf code generation at build time (approved) |
| libcrux-ml-dsa | =0.0.13 | Apache-2.0 | https://github.com/celabshq/libcrux | franziskuskiefer, keks, github:celabshq:crates | 2026-12-09 | 2026-12-17 | ML-DSA-65 signatures (approved; repo rename see OQ-008) |
| ed25519-dalek | =3.0.0 | BSD-3-Clause | https://github.com/dalek-cryptography/curve25519-dalek/tree/main/ed25519-dalek | isislovecruft, github:dalek-cryptography:ed25519-maintainers | 2026-07-06 | 2026-12-17 | Ed25519 signatures (approved) |
| hkdf | =0.13.0 | MIT OR Apache-2.0 | https://github.com/RustCrypto/KDFs/ | newpavlov, github:rustcrypto:kdfs | 2026-03-30 | 2026-12-17 | HKDF-SHA-256 (approved) |
| sha2 | =0.11.3 | MIT OR Apache-2.0 | https://github.com/RustCrypto/hashes | tarcieri, newpavlov, github:rustcrypto:hashes | 2026-11-30 | 2026-12-17 | SHA-256 (approved) |
| sha3 | =0.12.0 | MIT OR Apache-2.0 | https://github.com/RustCrypto/hashes | newpavlov, github:rustcrypto:hashes | 2026-05-15 | 2026-12-17 | SHA3-256 (approved) |
| blake3 | =1.8.9 | CC0-1.0 OR Apache-2.0 OR Apache-2.0 WITH LLVM-exception | https://github.com/BLAKE3-team/BLAKE3 | oconnor663 | 2026-12-01 | 2026-12-17 | content addressing, ids, safety code (approved) |
| chacha20poly1305 | =0.11.0 | Apache-2.0 OR MIT | https://github.com/RustCrypto/AEADs | newpavlov, github:rustcrypto:aeads | 2026-06-28 | 2026-12-17 | XChaCha20-Poly1305 storage AEAD, file chunks (approved) |
| aes-gcm | =0.11.1 | Apache-2.0 OR MIT | https://github.com/RustCrypto/AEADs | tarcieri, github:rustcrypto:aeads | 2026-08-21 | 2026-12-17 | AES-256-GCM media frames (approved) |
| argon2 | =0.6.0 | MIT OR Apache-2.0 | https://github.com/RustCrypto/password-hashes | newpavlov, github:rustcrypto:kdfs | 2026-08-27 | 2026-12-17 | Argon2id passphrase keys (approved) |
| zeroize | =1.9.2 | Apache-2.0 OR MIT | https://github.com/RustCrypto/utils | tarcieri, github:rustcrypto:utils | 2026-11-17 | 2026-12-17 | secret hygiene (approved) |
| subtle | =2.6.1 | BSD-3-Clause | https://github.com/dalek-cryptography/subtle | isislovecruft, github:dalek-cryptography:subtle-maintainers | 2024-06-24 | 2026-12-17 | constant-time comparison (approved; stale, OQ-002) |
| getrandom | =0.3.4 | MIT OR Apache-2.0 | https://github.com/rust-random/getrandom | dhardy, github:rust-random:maintainers | 2025-10-14 | 2026-12-17 | OS RNG (approved; 0.3 to match libsignal, D-003) |
| rand_core | =0.9.5 | MIT OR Apache-2.0 | https://github.com/rust-lang-nursery/rand | dhardy, github:rust-random:maintainers | 2026-01-13 | 2026-12-17 | OS RNG traits for libsignal (approved; D-003) |
| rand | =0.9.5 | MIT OR Apache-2.0 | https://github.com/rust-random/rand | dhardy, github:rust-random:maintainers | 2026-07-11 | 2026-12-17 | rand 0.9 Rng traits libsignal requires (D-003); non-crypto range sampling |
| uuid | =1.29.3 | Apache-2.0 OR MIT | https://github.com/uuid-rs/uuid | KodrAus | 2026-11-17 | 2026-12-17 | Sender-key distribution ids: libsignal's `group_encrypt`/`create_sender_key_distribution_message` take `uuid::Uuid`; same version libsignal resolves. No features. |
| akd | =0.13.0 | MIT OR Apache-2.0 | https://github.com/facebook/akd (tag v0.13.0 = 43a60cc) | kevinlewi, slawlor | 2026-08-13 | 2026-12-17 | Spec section 3 "Name registry": akd server and client verification. Features `experimental` (our domain label) and `public_auditing` (akd's protobuf proof encoding); defaults off (no `parallel_vrf`, no `rand`). |
| protobuf | =3.7.2 | MIT | https://github.com/stepancheg/rust-protobuf (crates.io lists no repository; owners include github:protocolbuffers:protobuf-team) | honglooker, esrauchg, protocolbuffers team | 2025-03-10 | 2026-12-17 | Only to call akd's own proof encoding (`Message::write_to_bytes`/`parse_from_bytes`) on akd's generated types; same version akd resolves. Flink's own wire format stays prost. |
| aead-stream | =0.6.0 | Apache-2.0 OR MIT | https://github.com/RustCrypto/AEADs | newpavlov, github:rustcrypto:aeads (published by tarcieri) | 2026-06-28 | 2026-12-17 | The STREAM construction the spec requires for file chunks (section 4), from the same RustCrypto AEADs repository as chacha20poly1305; it is the STREAM module that older `aead` versions shipped, moved into its own crate. Default features off, `alloc` only. Only dependency: aead 0.6.1 (already in the tree). Not named in section 3 by crate name: see OQ-024. |
| getrandom (0.4) | =0.4.4 | MIT OR Apache-2.0 | https://github.com/rust-random/getrandom | dhardy, github:rust-random:maintainers | 2026 | 2026-12-17 | Already in the tree through rand 0.10 (RustCrypto). flink-web enables its `wasm_js` feature, and that of 0.3.4, for wasm32 only: spec section 3 "WASM uses the getrandom JavaScript backend" (crypto.getRandomValues). |
| wasm-bindgen | =0.2.108 | MIT OR Apache-2.0 | https://github.com/wasm-bindgen/wasm-bindgen | RReverser, daxpedda, guybedford, github:wasm-bindgen:wasm-bindgen-publish | 2026-01-15 | 2026-12-17 | Spec section 3 "WebAssembly": exports the browser core to the Worker. Same version libp2p already locks; the CLI that generates the JS glue must match it. |
| wasm-bindgen-futures | =0.4.58 | MIT OR Apache-2.0 | https://github.com/wasm-bindgen/wasm-bindgen | daxpedda, guybedford, github:wasm-bindgen:wasm-bindgen-publish | 2026-01-15 | 2026-12-17 | Async exports (Promises) of the browser core. |
| js-sys | =0.3.85 | MIT OR Apache-2.0 | https://github.com/wasm-bindgen/wasm-bindgen | RReverser, daxpedda, guybedford, github:wasm-bindgen:wasm-bindgen-publish | 2026-01-15 | 2026-12-17 | Spec section 3: `Date.now()` for the browser core's clock. |
| qrcode | =0.15.0 | MIT OR Apache-2.0 | https://github.com/kennytm/qrcode-rust | kennytm | 2026-11-19 | 2026-12-17 | Spec section 3 "QR codes: qrcode (create)", not security-relevant. Default features off (no image crate): no dependencies. |
| tauri | =2.13.1 | Apache-2.0 OR MIT | https://github.com/tauri-apps/tauri | tauri-bot (tauri-apps) | 2026-12-12 | 2026-12-17 | Spec section 3 "Desktop shell: Tauri 2". Features `wry` and `compression` only (no devtools, no tray, no plugins). Pulls in about 400 further crates (GTK and WebKitGTK bindings on Linux); see OQ-030. Needs the system libraries webkit2gtk-4.1 and GTK 3 on Linux. |
| tauri-build | =2.8.1 | Apache-2.0 OR MIT | https://github.com/tauri-apps/tauri | tauri-bot (tauri-apps) | 2026-12-12 | 2026-12-17 | Build script of the desktop app: embeds the UI and checks the capability against the single registered command. |
| data-encoding | =2.11.1 | MIT | https://github.com/ia0/data-encoding | ia0 | 2026-08-03 | 2026-12-17 | base32/hex for recovery codes and test vectors (encoding only) |
| futures-executor | =0.3.34 | MIT OR Apache-2.0 | https://github.com/rust-lang/futures-rs | rust-lang-owner | 2026-08-11 | 2026-12-17 | runs libsignal async API in tests and the WASM core (not security relevant) |
| thiserror | =2.0.21 | MIT OR Apache-2.0 | https://github.com/dtolnay/thiserror | dtolnay | 2026-09-23 | 2026-12-17 | error types (approved) |
| tracing | =0.1.45 | MIT | https://github.com/tokio-rs/tracing | carllerche, hawkw, github:tokio-rs:publish-tracing | 2026-12-14 | 2026-12-17 | logging with event codes (approved) |
| serde | =1.0.230 | MIT OR Apache-2.0 | https://github.com/serde-rs/serde | dtolnay, github:serde-rs:publish | 2026-12-08 | 2026-12-17 | local configuration, test data and the local UI IPC boundary (flink-ui-bridge, D-047); never wire format or storage (approved) |
| serde_json | =1.0.157 | MIT OR Apache-2.0 | https://github.com/serde-rs/json | dtolnay, github:serde-rs:publish | 2026-12-07 | 2026-12-17 | local configuration, test vectors (not on the wire) |
| proptest | =1.12.0 | MIT OR Apache-2.0 | https://github.com/proptest-rs/proptest | Centril, AltSysrq, github:proptest-rs:publish | 2026-10-10 | 2026-12-17 | property tests (approved, dev only) |
| libfuzzer-sys | =0.4.13 | (MIT OR Apache-2.0) AND NCSA | https://github.com/rust-fuzz/libfuzzer | frewsxcv, fitzgen, nagisa, Manishearth, gedigi | 2026-06-04 | 2026-12-17 | cargo-fuzz harness (dev only) |
| libsignal-protocol | git tag v0.109.3 (commit ed4fb2a9f2d5b531db2bc16ecf047533aad185f1) | AGPL-3.0-only | https://github.com/signalapp/libsignal | Signal Messenger LLC | 2026-12-10 | 2026-12-17 | PQXDH, Double Ratchet with SPQR, sealed sender, sender keys (approved). Not on crates.io (OQ-003). Its own git dependency `spqr` comes from github.com/signalapp/SparsePostQuantumRatchet tag v1.7.0. Requires Rust 1.98.1 (D-001). |
| libp2p | =0.57.1 | MIT | https://github.com/libp2p/rust-libp2p | tomaka, jxs, mxinden, paritytech, libp2p maintainers | 2026-10-15 | 2026-12-17 | networking (approved). Features: autonat, dcutr, dns, ed25519, identify, kad, macros, noise, ping, quic, relay, request-response, tcp, tokio, websocket, yamux. Transitively brings rustls with ring and aws-lc-rs (QUIC/TLS transport only, defence in depth). |
| libp2p-connection-limits | =0.7.0 | MIT | https://github.com/libp2p/rust-libp2p | jxs, mxinden, libp2p maintainers | 2026-09-11 | 2026-12-17 | connection caps (part of rust-libp2p; not a libp2p feature in 0.57) |
| igd-next | =0.17.1 | MIT | https://github.com/dariusc93/rust-igd | dariusc93 | 2026-06-01 | 2026-12-22 | asks the home router to open a port (UPnP, D-089); libp2p uses it too |
| tokio | =1.54.2 | MIT | https://github.com/tokio-rs/tokio | carllerche, Darksonn, tokio-rs core | 2026-12-11 | 2026-12-17 | async runtime for libp2p (approved) |
| futures | =0.3.34 | MIT OR Apache-2.0 | https://github.com/rust-lang/futures-rs | rust-lang-owner | 2026-08-11 | 2026-12-17 | async I/O traits for the libp2p codec |
| async-trait | =0.1.92 | MIT OR Apache-2.0 | https://github.com/dtolnay/async-trait | dtolnay | 2026-08-08 | 2026-12-17 | libsignal store traits (async-trait) for Flink's own stores |
| rusqlite | =0.44.0 | MIT | https://github.com/rusqlite/rusqlite | thomcc, gwenn | 2026-12-10 | 2026-12-17 | SQLCipher store (approved), feature bundled-sqlcipher-vendored-openssl (D-022) |
| keyring | =4.2.0 | MIT OR Apache-2.0 | https://github.com/open-source-cooperative/keyring-rs | hwchen, brotskydotcom | 2026-08-29 | 2026-12-17 | OS keychain (approved); see OQ-010 |
| zeroizing-alloc | =0.1.1 | MIT OR Apache-2.0 | https://github.com/1Password/zeroizing-alloc | 1Password | - | 2026-12-22 | desktop app only: overwrites every heap block when it is freed (D-067) |
| rustix | =1.1.6 | Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT | https://github.com/bytecodealliance/rustix | sunfishcode, bytecodealliance | - | 2026-12-22 | safe wrapper for `prctl`: the app cannot be dumped on Linux (D-067); was in the tree already |
| keyring-core | =1.1.0 | MIT OR Apache-2.0 | https://github.com/open-source-cooperative/keyring-core.git | brotskydotcom | 2026-11-20 | 2026-12-22 | Android only: the interface of the keystore entry (same authors as `keyring`) |
| android-native-keyring-store | =2.0.0 | MIT OR Apache-2.0 | https://github.com/open-source-cooperative/android-native-keyring-store.git | brotskydotcom, Andrepuel | 2026-11-30 | 2026-12-22 | Android only: secrets encrypted with a key in the Android keystore (D-078) |
| jni | 0.21.1 | MIT OR Apache-2.0 | https://github.com/jni-rs/jni-rs | rib | 2023-03-15 | 2026-12-22 | the Android background service calls Rust (`apps/android/ring`); same version as Tauri |
| ndk-context | 0.1.1 | MIT OR Apache-2.0 | https://github.com/rust-windowing/android-ndk-rs | francesca64 | 2022-04-19 | 2026-12-22 | gives libp2p's name lookup the Android context in that service |
| stun-types | =2.0.5 | MIT OR Apache-2.0 | https://github.com/ystreet/stun-proto | ystreet | 2026-11-09 | 2026-12-22 | messages of the call relay (D-083). 2.0.6 came out on the day of the check and was left out for that reason; its source is the same. Reading packets uses no unsafe code |

### Native desktop app (`apps/native`, own `Cargo.lock`)

The window and the calls bring about 480 more crates than the core has. `cargo deny` checks them
(`apps/native/deny.toml`); **`cargo vet` does not cover them yet**, and `gpui-kit` 1.1.0 was only a
day old when it was added. This is the largest open supply-chain risk of the project.

| Crate | Version | Licence | Repository | Owners | Release date | Checked | Reason |
|-------|---------|---------|------------|--------|--------------|---------|--------|
| gpui-kit | =1.1.0 | Apache-2.0 | https://github.com/longbridge/gpui-kit | huacnlee | 2026-12-21 | 2026-12-22 | the window, without a browser (asked for by the owner, D-077) |
| url | =2.5.9 | MIT OR Apache-2.0 | https://github.com/servo/rust-url | SimonSapin, Hoverbear, seanmonstar, github:servo:cargo-publish, github:servo:rust-url | 2026-11-20 | 2026-12-22 | splits a web address before it is shown |
| idna | =1.1.0 | MIT OR Apache-2.0 | https://github.com/servo/rust-url/ | SimonSapin, github:servo:cargo-publish, github:servo:rust-url | 2025-08-21 | 2026-12-22 | shows look-alike addresses in their plain form |
| jiff | =1.1.1 | Unlicense OR MIT | https://github.com/BurntSushi/jiff | BurntSushi | 2026-12-09 | 2026-12-22 | local date and time of messages (`chrono` is unmaintained, RUSTSEC-2026-0543) |
| image | =0.25.10 | MIT OR Apache-2.0 | https://github.com/image-rs/image | theotherphil, fintelia, 197g, github:image-rs:publish | 2026-03-10 | 2026-12-22 | the window icon on X11 |
| embed-resource | =3.0.12 | MIT | https://github.com/nabijaczleweli/rust-embed-resource | nabijaczleweli | 2026-10-06 | 2026-12-22 | puts the icon into the Windows program (build time) |
| ksni | 0.3.9 | Unlicense | https://github.com/iovxw/ksni | iovxw | 2026-12-11 | 2026-12-22 | the symbol next to the clock on Linux, over D-Bus without GTK (D-081) |
| tray-icon | 0.28.0 | MIT OR Apache-2.0 | https://github.com/tauri-apps/tray-icon | tauri-bot (tauri-apps) | 2026-12-03 | 2026-12-22 | the same on Windows only |
| raw-window-handle | 0.6.2 | MIT OR Apache-2.0 OR Zlib | https://github.com/rust-windowing/raw-window-handle | Lokathor | 2024-05-17 | 2026-12-22 | names the window for `apps/native/capture` (Windows, D-082) |
| windows-sys | 0.61.2 | MIT OR Apache-2.0 | https://github.com/microsoft/windows-rs | kennykerr | 2025-10-06 | 2026-12-22 | the one call that blocks recordings (Windows, D-082) |
| str0m | 0.26.0 | MIT OR Apache-2.0 | https://github.com/algesten/str0m | algesten, xnorpx | 2026-11-22 | 2026-12-22 | the WebRTC connection of calls (D-084) |
| opus | 0.4.0 | MIT/Apache-2.0 | https://github.com/SpaceManiac/opus-rs | SpaceManiac | 2026-08-23 | 2026-12-22 | voice codec, wraps libopus |
| sonora | 0.3.0 | BSD-3-Clause | https://github.com/dignifiedquire/sonora | dignifiedquire | 2026-11-07 | 2026-12-22 | echo, loudness and light noise suppression |
| nnnoiseless | 0.5.2 | BSD-3-Clause | https://github.com/jneem/nnnoiseless | jneem | 2025-12-18 | 2026-12-22 | strong noise suppression (RNNoise in Rust) |
| cpal | 0.18.2 | Apache-2.0 | https://github.com/RustAudio/cpal | tomaka, github:rustaudio:cpal-maintainers | 2026-08-16 | 2026-12-22 | microphone and speakers |
| nokhwa | 0.10.11 | Apache-2.0 | https://github.com/l1npengtul/nokhwa | l1npengfih | 2026-05-15 | 2026-12-22 | camera |
| windows-capture | 2.0.1 | MIT | https://github.com/NiiightmareXD/windows-capture | NiiightmareXD | 2026-08-08 | 2026-12-22 | screen on Windows |
| if-addrs | 0.15.0 | MIT OR BSD-3-Clause | https://github.com/messense/if-addrs | messense | 2026-02-08 | 2026-12-22 | own addresses for direct calls |
| fast_image_resize | 6.2.0 | MIT OR Apache-2.0 | https://github.com/cykooz/fast_image_resize | Cykooz | 2026-11-20 | 2026-12-22 | sizes of pictures |
| zune-jpeg | 0.5.17 | MIT OR Apache-2.0 OR Zlib | https://github.com/etemesi254/zune-image | etemesi254 | 2026-12-16 | 2026-12-22 | pictures of the own camera |
| pipewire | 0.10.1 | MIT | https://gitlab.freedesktop.org/pipewire/pipewire-rs | ford-prefect, gdesmott, wtay, tom-a-wagner, dimtpap, gkiagia | 2026-08-19 | 2026-12-22 | screen on Linux (`flink-screen` only) |
| ashpd | 0.14.3 | MIT | https://github.com/bilelmoussaoui/ashpd | bilelmoussaoui | 2026-11-21 | 2026-12-22 | the system's question which screen to share (`flink-screen` only) |
| x11rb | 0.13.2 | MIT OR Apache-2.0 | https://github.com/psychon/x11rb | psychon | 2025-08-29 | 2026-12-22 | screen on X11 without a portal (`flink-screen` only) |
| libvpx (C) | 1.17.0 | BSD-3-Clause | https://github.com/webmproject/libvpx | WebM project | - | 2026-12-22 | VP8; built from the release archive, SHA-256 pinned in `scripts/vpx.sh` |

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
| wasm-bindgen-cli | 0.2.108 | 2026-12-17 | generates the JS glue for the browser core (must equal the wasm-bindgen crate version) |
| b3sum | 1.8.9 (crates.io, BLAKE3-team/BLAKE3, CC0-1.0 OR Apache-2.0 OR Apache-2.0 WITH LLVM-exception, published 2026-12-01) | 2026-12-17 | BLAKE3 hashes of release artifacts in scripts/reproducible_build.sh (build tool, not linked into Flink) |
| Playwright + Chromium | preinstalled in the build container | 2026-12-17 | browser test of the web UI (scripts/ui_browser_test.mjs); not a project dependency |
| protoc | 3.21.12 (Ubuntu 24.04 package) | 2026-12-17 | needed by libsignal's prost-build step |
