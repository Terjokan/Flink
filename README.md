# Flink

Flink is an end-to-end encrypted peer-to-peer messenger with hybrid post-quantum encryption,
for desktop (Tauri) and the browser (WebAssembly). There are no central servers: messages go
directly between devices or through encrypted mailboxes held by other nodes.

**Status: not release-ready.** See [docs/FINAL_REPORT.md](docs/FINAL_REPORT.md) for what
works, what does not, and what was never tested. In short: the desktop app can create an
account, add contacts by invite link, chat 1:1 and in groups, send files and make 1:1 calls
(where the webview supports WebRTC). The browser app has no networking yet. No production
release keys exist, so no update can be accepted.

## Honest limits

- The browser version trusts the site that serves it on first load.
- Relays can see mailbox-level metadata: when a mailbox is contacted, and envelope size
  buckets (256 B, 1 KiB, 4 KiB, 16 KiB, 64 KiB).
- A recipient can still copy or screenshot a message.
- No external security audit.

## Layout

| Path | What |
|---|---|
| `crates/` | Rust libraries: wire types, crypto wrappers, store, network, mailboxes, registry, chat, updates, core, UI bridge, node daemon |
| `apps/desktop` | Tauri shell |
| `apps/web` | WASM core for the browser Worker, PWA files |
| `ui/` | HTML, CSS, TypeScript (German and English) |
| `tools/ceremony` | offline release-signing tool |
| `sim/` | network simulator |
| `fuzz/` | fuzz targets for every parser |
| `master/keys.json` | the pinned release master set (still a placeholder) |
| `testdata/` | public test keys, rejected by release builds |

## Documents

[ARCHITECTURE](docs/ARCHITECTURE.md) ·
[PROTOCOL](docs/PROTOCOL.md) ·
[THREAT_MODEL](docs/THREAT_MODEL.md) ·
[SECURITY](SECURITY.md) ·
[DEPENDENCIES](docs/DEPENDENCIES.md) ·
[DECISIONS](docs/DECISIONS.md) ·
[OPEN_QUESTIONS](docs/OPEN_QUESTIONS.md) ·
[KEY_HOLDER_GUIDE](docs/KEY_HOLDER_GUIDE.md) ·
[REPRODUCIBLE_BUILD](docs/REPRODUCIBLE_BUILD.md) ·
[UI_CHECKLIST](docs/UI_CHECKLIST.md) ·
[CALL_CHECKLIST](docs/CALL_CHECKLIST.md) ·
[SIMULATION_RESULTS](docs/SIMULATION_RESULTS.md) ·
[GATE_LOG](docs/GATE_LOG.md)

## Build and check

Tools: `bash scripts/install_tools.sh` (pinned versions); system packages as in
`.github/workflows/ci.yml` (protobuf compiler, WebKitGTK and GTK development files on Linux).

```bash
bash scripts/verify.sh
```

```bash
bash scripts/build_ui.sh && cargo run -p flink-desktop
```

Reproducible release binaries: [docs/REPRODUCIBLE_BUILD.md](docs/REPRODUCIBLE_BUILD.md).

## Licence

AGPL-3.0-only, the licence of the libsignal release Flink builds on.
