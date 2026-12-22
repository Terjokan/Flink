# Flink

Flink is an end-to-end encrypted peer-to-peer messenger with hybrid post-quantum encryption,
for the desktop (its own window, no browser inside), Android and the browser (WebAssembly). There are no central servers: messages go
directly between devices or through encrypted mailboxes held by other nodes.

**Status: not release-ready.** See [docs/FINAL_REPORT.md](docs/FINAL_REPORT.md) for what
works, what does not, and what was never tested. In short: the desktop and Android apps can
create an account, add contacts by invite link, chat 1:1 and in groups, send files, and call
each other with camera, shared screen and noise suppression (calls were never tried between two
real computers). The browser app has no networking yet. No production
release keys exist, so no update can be accepted until nine people have created them
([KEY_HOLDER_GUIDE](docs/KEY_HOLDER_GUIDE.md)).

## Start

```bash
./start.sh
```

This checks what is missing (and offers to install it), builds Flink and opens it. Then:

1. Type a name.
2. The first of you picks **I am the first one here**: Flink hosts a small server on that
   computer while the app is open.
3. Copy the invite link and send it. Your friend picks **A friend invited me** and pastes it.
   The link brings the server address along, so there is nothing else to set up.

This works at once in the same home network. For friends elsewhere, Flink asks your router to open
the port itself. If the router does not allow that (Settings > Connection says so), forward one port
(TCP for messages, UDP for calls) yourself and enter your public address under Settings > Connection, or run a server on a
machine that is always on:

```bash
./start.sh server --public-host chat.example.org
```

| Command | What it does |
|---|---|
| `./start.sh install` | builds the fast version and adds Flink to the application menu (Linux) |
| `./start.sh uninstall` | removes it from the menu, keeps your account |
| `./start.sh demo` | shows the interface with made-up data in a browser |
| `./start.sh check` | only checks the tools |

### A server that is always on

Copy `Flink-server-<version>-linux-x86_64` and `install_server.sh` (both made by
`scripts/build_portable.sh server`) into one folder on a Linux machine and run:

```bash
sudo bash install_server.sh --host chat.example.org
```

Open port 4001 there, TCP for messages and UDP for calls, and UDP port 5001, which helps devices to find a direct way to each other. Then paste the printed address in Flink under Settings > Connection.
The server keeps waiting messages on disk and cannot read them. It updates itself with the same
five signatures as the apps; `--no-auto-update` turns that off. Run the script with `--help` for
all options, including how to remove the server.

### Calls

- 1:1 calls with voice, camera and shared screen, between the desktop apps and Android. Phones can
  watch a shared screen but not share their own.
- **Noise suppression** lets only voices through: "strong" (a small neural network that runs on your
  own computer), "light" or off. Settings > Calls also chooses microphone, speakers and camera. On
  Android the phone's own filter is used.
- In a call green means on, red and crossed out means muted, grey and crossed out means off, with
  the state written below each button.
- All members carry the network together: every computer that can be reached from outside does the
  same as a server while Flink runs (can be switched off). Servers are only online more reliably.
- Two people behind routers are connected directly where the routers allow it. Calls
  otherwise go through a Flink server, which cannot hear or see the call. "Hide my IP address" sends
  every call that way.
- Sharing the screen on Linux needs PipeWire; the system asks which screen or window to share.

### Privacy settings

- **Stay anonymous** (off unless you want it): messages travel encrypted over three random members,
  with random delays and bait packets in between. No member learns both who you are and what you ask
  for. Costs a few seconds per message and about 300 MB a day; files are off meanwhile. This part has
  not been reviewed by outsiders yet, so do not bet your safety on it.
- **App lock**: a password at the start, locking by hand or after some minutes, and an
  **emergency code** that deletes the account from this computer and opens an empty one instead.
- **Privacy**: switch off friend requests, make old invite links useless, unblock people, show or
  hide messages in the chat list. Only the chat you open is decrypted. Screenshots and recordings
  are blocked on Android and Windows (can be switched off). Messages can stay covered until you
  point at them or tap them (off unless you want it).

### Notifications

A notification says who wrote, never what. If your account has a password, it only says that a
message came. No push service of Google or Apple is involved.

- **Computer**: Flink goes on next to the clock when you close the window, and locks itself if
  there is a password. It can start with the computer.
- **Android**: you choose between looking about every 15 minutes (saves battery), staying connected
  (at once, more battery, with a permanent notification) and nothing.

Under each message you see whether it was sent or has arrived on the other device. What got lost
on the way in a 1:1 chat is sent again by itself.

### Updates

Five of nine key holders have to sign an update. They do that in the app under Settings > Updates.
Devices and servers pass the file on to each other, and every app checks the signatures and
the file itself before it offers to install it. On Android the system asks once for permission.

Key holders should renew their keys now and then, on the same page. The old key confirms the new
one, five holders sign the change, and after that the old keys are worthless
([KEY_HOLDER_GUIDE](docs/KEY_HOLDER_GUIDE.md)).

### Files to give to friends

`scripts/build_portable.sh linux`, `windows`, `android` and `server` (all on Linux) put one file
each into `dist/`. Nothing has to be installed to run them:

- `Flink-<version>-linux-x86_64.AppImage`: make it executable and open it. For desktops from about
  2022 on (glibc 2.35).
- `Flink-<version>-windows-x86_64.exe`: Windows 10 or 11. It is not signed, so Windows shows a
  warning at the first start. It was never tested on real Windows.
- `Flink-<version>-android-aarch64.apk`: Android 9 or later. The signing key is made at the first
  build in `~/.config/flink/`. **Back it up**: without it phones refuse every later update.

## Honest limits

- While Flink is unlocked, its keys and the open chat are in memory. The app makes reading them
  harder, but malware or an administrator can do it. Locking is what protects.
- The emergency code cannot delete copies of the disk made earlier, files in Downloads, or
  messages on your friends' devices.
- The browser version trusts the site that serves it on first load.
- Relays can see mailbox-level metadata: when a mailbox is contacted, and envelope size
  buckets (256 B, 1 KiB, 4 KiB, 16 KiB, 64 KiB).
- A recipient can still copy a message or take a photo of the screen.
- A phone confirms "arrived" only once its owner opens the app.
- No external security audit.

## Layout

| Path | What |
|---|---|
| `crates/` | Rust libraries: wire types, crypto wrappers, store, network, mailboxes, registry, chat, updates, core, UI bridge, node daemon |
| `apps/native` | the desktop app (gpui) |
| `apps/desktop` | what all apps share, and a Tauri window for development |
| `apps/android` | the Android app; `ring` is its background service |
| `apps/server` | the server without a window |
| `assets/` | drawings of the icon, built-in font |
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

Reproducible release binaries: [docs/REPRODUCIBLE_BUILD.md](docs/REPRODUCIBLE_BUILD.md).

## Licence

AGPL-3.0-only, the licence of the libsignal release Flink builds on.
