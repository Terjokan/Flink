# Flink

Flink is an end-to-end encrypted peer-to-peer messenger with hybrid post-quantum encryption,
for desktop (Tauri) and the browser (WebAssembly). Status: under construction, see
[docs/FINAL_REPORT.md](docs/FINAL_REPORT.md) for what works and what does not.

## Honest limits

- The browser version trusts the site that serves it on first load.
- Relays can see mailbox-level metadata: when a mailbox is contacted, and envelope size
  buckets (256 B, 1 KiB, 4 KiB, 16 KiB, 64 KiB).
- A recipient can still copy or screenshot a message.

## Build

See [docs/REPRODUCIBLE_BUILD.md](docs/REPRODUCIBLE_BUILD.md). Quick check: `bash scripts/verify.sh`.

## Licence

AGPL-3.0-only, the licence of the libsignal release Flink builds on.
