# ARCHITECTURE

How the Flink code is organised and how the parts talk to each other. Wire formats and flows
are in `docs/PROTOCOL.md`. Ids in brackets point to `docs/DECISIONS.md` (D-) and
`docs/OPEN_QUESTIONS.md` (OQ-).

## 1. Workspace

One Cargo workspace (`Cargo.toml`), Rust pinned to 1.98.1 (D-001), plus a TypeScript UI.

### Crates

| Crate | What it does | Flink dependencies |
|---|---|---|
| `flink-types` | Protobuf schemas (`proto/*.proto`), size limits, `Validate`, `decode_limited` / `decode_canonical`, envelope padding, protocol version and `VersionPolicy`, type tags. No crypto. | none |
| `flink-crypto` | Glue over approved libraries: hybrid Ed25519 + ML-DSA-65 keys and signatures, signed objects, domain-separation contexts, libsignal re-export (PQXDH, sealed sender), device linking, file STREAM cipher, call frame cipher, safety and recovery codes, proof of work, Argon2id, XChaCha20-Poly1305 boxes. | types |
| `flink-store` | `Store` trait (async key-value over fixed `Table`s). `SqlStore` (SQLCipher, desktop) and `BrowserStore` (sealed snapshot, browser). Database key handling with the OS keychain. | crypto |
| `flink-net` | libp2p node: transports, Kademlia, relay, DCUtR, AutoNAT, the `/flink/<v>/rpc` request-response protocol with the signed version handshake, rate and IP-range limits. Runs on tokio. | types, crypto |
| `flink-mailbox` | Mailbox holder logic, mailbox owner requests, send tokens, quotas, TTL, storage probes, availability tables, holder selection, blob holder for file chunks. No I/O of its own. | types, crypto |
| `flink-registry` | Name registry on akd: claims, epochs, signed roots, witnesses, client-side proof checking. | types, crypto |
| `flink-chat` | The messenger: accounts, devices, contacts, 1:1 and group messages, device linking, calls (`CallSession`, `CallFrames`), invite links and QR codes, local history and settings. Produces `OutgoingEnvelope`s; does no networking. | types, crypto, store, mailbox |
| `flink-update` | Release manifests: pinned master set, 5-of-9 verification, rollback and expiry, rotation, artifact hash check. | types, crypto |
| `flink-core` | `FlinkClient`: connects a `Messenger` to a `flink-net` node. Holder lookup, mailbox create/put/fetch/delete, direct delivery, prekey and presence publishing, file sharing and download, manifest fetch, registry root gossip helpers. Also the `flink-cli` test client. | types, crypto, store, net, mailbox, registry, chat, update |
| `flink-node` | Library behind every server: serves mailboxes and file blobs, both kept on disk. `start_registry_node` (library only) serves the registry. | types, net, mailbox, registry, update |
| `flink-ui-bridge` | Rust side of the UI command protocol: request parsing, JSON answer views, commands that need only the store, image header checks. | types, crypto, store, chat |

### Apps and tools

| Path | What it is | Uses |
|---|---|---|
| `apps/native` | `flink-native`, the desktop app: a gpui window without a browser (D-077). Own workspace, Rust 1.100. | desktop |
| `apps/native/calls` | `flink-calls`, the call engine of the desktop app: connection, sound, noise suppression, camera, screen (D-084). With `picture` (colours and sizes), `vpx` (VP8, wraps libvpx) and `screen` (the program `flink-screen`, Linux). | desktop |
| `crates/flink-turn` | The closed call relay of the servers and its client, without input or output of its own (D-083). | server, desktop |
| `apps/android` | `flink-android`: core and `ui/` in a Tauri window; `DevicePlugin.kt` opens links and files and installs updates (D-078). | desktop |
| `apps/server` | `flink-server`: node without a window, systemd service, updates itself (D-072, D-075). | node, core, update |
| `apps/desktop` | Library with the session and all commands (`Desktop`, `Host`, `Device`), and a Tauri 2 shell for development. One IPC command `core_call`, no plugins (D-048). Runs the full core with networking; `desktop_network.rs` manages servers and the server inside the app. | core, chat, net, node, store, mailbox, update, ui-bridge |
| `apps/web` | `flink-web`: the core compiled to WebAssembly, run in a dedicated Worker (`src/worker.ts`); also the call frame worker (`src/call_worker.ts`). No networking (OQ-027). | chat, crypto, store, types, ui-bridge |
| `ui/` | TypeScript UI shared by both shells: screens, i18n (en, de), `core_api.ts`. Holds no secrets and does no cryptography. | - |
| `tools/ceremony` | Offline key ceremony: master key generation, manifest and rotation signing, combining and verifying (D-057). No network code. | crypto, types, update |
| `sim/` | `flink-sim`, a deterministic network simulator for holder selection and availability (results in `docs/SIMULATION_RESULTS.md`). | mailbox |

`flink-node` is a dependency of `apps/desktop` (the server inside the app, D-061) and a
`[dev-dependencies]` entry of `flink-core` (tests).

## 2. Node types

All node types are the same `flink-net` node with different `NetConfig` flags.

| Type | Where | Kademlia | Serves |
|---|---|---|---|
| Light client | desktop app (`dht_server = false`), `flink-cli` | client mode, never in routing tables (D-034) | direct deliveries; blob `get` / `index` from its own store |
| Full node | `flink-server`, or the desktop app when hosting is on (D-061) | server mode | mailboxes (`MailboxHolder`) and blobs (`BlobHolder`), both on disk |
| Server | `flink-server` | server mode | as a full node, plus the libp2p relay server; listen addresses are treated as external |
| Helper | every desktop app unless switched off (D-088) | client mode until it can be reached from outside, then server mode | as a server |
| Registry node | `start_registry_node` in `flink-node` (no CLI flag) | server mode | `RpcKind::Registry` requests |

The browser would be a light client, but it has no network stack yet (OQ-027). Its libp2p
WebRTC transport is also missing (OQ-011). `flink-node` keeps its node key
and everything it stores in its data directory.

## 3. Threading model

- **Desktop** (`apps/desktop/src/desktop_session.rs`, D-050): the core is not `Send`
  (SQLCipher connection, libsignal futures). `Desktop::start` spawns one thread, `flink-core`,
  with an 8 MiB stack (`flink_core::STACK_SIZE`, D-032) and a single-threaded tokio runtime.
  Tauri's `core_call` handler puts a `Job { cmd, req, reply }` on a channel (capacity 64) and
  awaits the oneshot reply. The core thread `select!`s between jobs and a 250 ms tick:
  - every tick: process queued direct deliveries;
  - every 8th tick (2 s): fetch both mailboxes from all holders;
  - every 7 200th tick (30 min): publish prekeys and presence, fetch missing prekeys, apply
    message retention;
  - often: send waiting envelopes again when their time has come (`messenger_outbox.rs`, D-068);
  - every 86 400th tick (6 h): look for a new manifest; downloads run in their own task.
  While locked there is no session, only the server hosted in the app keeps running.
  The libp2p swarm runs as its own task on the same runtime (`tokio::spawn` in `start_node`).
- **Browser** (`apps/web/src/worker.ts`): the page creates a dedicated module Worker that loads
  the WASM core. The page sends `{ id, cmd, req }` with `postMessage` and gets `{ id, ok, value |
  error }`. `WebCore` runs one command at a time; a second concurrent call is refused. Call frame
  encryption runs in a separate worker attached through `RTCRtpScriptTransform`.
- **flink-node**: one current-thread tokio runtime; blob writes go to `spawn_blocking`.
- **flink-cli**: `flink_core::create_runtime`, a multi-thread runtime (4 workers, 8 MiB stacks).

## 4. Storage

Both stores implement `flink_store::Store` over the same `Table` ids (1 Settings .. 15
Registry; the numbers are stored and never reused).

- **Desktop: `SqlStore`.** One SQLCipher file `flink.db`, opened with a raw 256-bit key
  (no SQLCipher KDF), `cipher_memory_security` and `secure_delete` on. The database key is
  created by `create_database_key` and protected in one of three ways (`KeyProtection`): OS
  keychain; keychain plus Argon2id passphrase wrap; passphrase only (key file `flink.key`, magic
  `FLKK1`). With an app lock the file is `FLKK2` with two slots (`app_lock.rs`, D-066). With neither keychain nor passphrase, account creation is refused (D-050). Keychain
  use is untested on macOS and Windows and has open dependency questions on Linux (OQ-010).
- **Browser: `BrowserStore`** (D-049). All records live in memory inside the Worker. The core
  seals them into one snapshot: `FLKB1 | salt (16) | box(Argon2id(passphrase, salt), database
  key) | box(database key, records)`, XChaCha20-Poly1305. The Worker writes the snapshot to
  IndexedDB (database `flink`, store `snapshot`, key `account`) after each command that changed
  something (`is_dirty`). The page and IndexedDB see only sealed bytes. Passphrases must have at
  least 10 characters.
- **Other local files**: the desktop blob store (`<data>/blobs`, quota 8 GiB) and download
  `.part` / `.state` files. Servers keep mailboxes (`mailbox_files.rs`) and blobs
  with their index on disk. The registry's akd directory is in memory only
  (OQ-015).
- Local-only protobuf records are in `proto/local.proto` (contacts, devices, groups, stored
  messages, link bundle, update state). Messages are sealed again inside the database
  (D-067). A chat shows its newest 100 messages and more on request,
  with optional retention in days (D-052).

## 5. UI command protocol

- `ui/src/core_api.ts` lists every command with its request and answer type (`Commands`), the UI
  event types, and the error codes (`network_unavailable`, `bad_invite`, `wrong_passphrase`,
  `not_allowed`, `too_large`, `not_found`, `bad_recovery_code`, `passphrase_needed`, `bad_server`,
  `server_unreachable`, `contact_unreachable`, `short_password`, `code_in_use`, `bad_update`,
  `key_not_in_set`, `failed`). `createTransport` picks Tauri IPC if
  `__TAURI_INTERNALS__` exists, else the Worker.
- Requests and answers are JSON at this local boundary only; ids are lowercase hex; every field is
  validated in Rust (D-047). serde is not used on the wire or in the store.
- `crates/flink-ui-bridge` implements the store-only commands (`local_command`): `profile`,
  `invite_qr`, `recovery_code`, `preview_invite`, `contacts`, `block_contact`, `safety_code`,
  `mark_verified`, `groups`, `history`, `chat_list`, `mark_read`, `get_settings`, `set_setting`. It also maps
  `ChatEvent`s to UI events (`event_view`) and checks image headers before previews (D-051).
- The desktop (`desktop_commands.rs`, `desktop_calls.rs`) adds `status`, `create_account`,
  `unlock`, `lock`, the password commands, `events`, `update_*` (`desktop_update.rs`), `release_*` for key
  holders (`desktop_release.rs`), contact, message, group, file, link-opening and call
  commands, and the connection commands `network_status`, `add_server`, `remove_server`,
  `host_start`, `host_stop`, `set_public_host` (`desktop_network.rs`). It also puts the server
  addresses into `profile`, `invite_qr` and `preview_invite` (D-060). `call_start` and `call_relays` answer the relays of a call (D-083), `call_media` tells the other
  side what is switched on (D-084).
- The browser (`apps/web/src/lib.rs`, `worker.ts`) adds `status`, `create_account`, `unlock`
  and an empty `events`; every network command answers `network_unavailable` (OQ-027).
- The UI polls `events` every 1.5 s (250 ms on screens that ask for fast polling).
- Not in the command list: device linking and revocation, group member changes, registry names,
  group calls (OQ-032), QR scanning (OQ-029).

## 6. Data flow: sending a text message (desktop)

1. The chat screen calls `core.call("send_text", { id, text })`; `TauriTransport` invokes
   `core_call`.
2. Tauri's handler sends a `Job` to the core thread, which runs `desktop_commands::dispatch`.
   The text is checked (not empty, at most 4 000 characters).
3. `FlinkClient::send_text` calls `Messenger::send_text`: a `ChatContent { message_id, sent_at,
   text }` is encrypted with libsignal for each non-revoked device of the contact that has a
   session and a mailbox, sealed with sealed sender, wrapped in an `Envelope` with that device's
   mailbox id and send token, and padded to a bucket. A `SentTranscript` copy goes to our own
   other devices.
4. The message is stored in the local history (`Table::Messages`).
5. For each envelope, `deliver` tries direct delivery to the device's peer id (presence record,
   dial or hole punching (D-087), handshake, `RpcKind::Direct`). If that fails, it asks the 20 members closest to
   the mailbox id in groups of five until enough proved to have a copy (D-088). If no holder stores it, it goes into the
   outbox, the message is marked as waiting, and the background loop tries again (D-068).
6. The answer `{ id }` returns through the oneshot channel and IPC to the UI.
7. On the recipient's desktop, the 250 ms tick processes direct frames, and every 2 s the
   mailboxes are fetched, frames decrypted and dispatched, history stored, and holders told to
   delete. The UI picks up a `message` event on its next `events` poll.

## 7. Known gaps (summary)

| Gap | Id |
|---|---|
| Browser networking unimplemented | OQ-027 (and OQ-011) |
| HTTPS mirrors and PWA service worker unimplemented | OQ-036 |
| Group calls not in the UI | OQ-032 |
| Registry storage in memory only | OQ-015 |
| Call key is a random secret, not derived from the session (deviation) | OQ-034, D-054 |
| Device list not published in the registry | OQ-019 |
| No delivery receipts sent | OQ-040 |
| Mailbox secrets not rotated (tokens are renewed) | OQ-041 |
| Stored envelopes are not copied again when holders vanish | OQ-042 |
| Members see the addresses of those who send and fetch | OQ-068 |
| Device linking has no transport or UI | OQ-043 |
| Registry not wired into the apps or node binary | OQ-044 |
| Group member changes without UI | OQ-045 |
