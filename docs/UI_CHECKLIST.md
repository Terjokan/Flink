# UI checklist

The M10 gate requires that this checklist passes. Every item says how it was checked:

- **auto**: an automated test that runs in `scripts/verify.sh`.
- **manual**: done by hand in this build environment, with the evidence named.
- **not tested**: no way to check it here.

Status values:

- **PASS**: checked and works.
- **PARTIAL**: parts are checked, the rest is listed.
- **FAIL**: checked and does not meet the requirement.
- **UNIMPLEMENTED**: not built yet.

Test names:

- **browser test**: `scripts/ui_browser_test.mjs`. It runs Chromium against the built web app, served with the production headers.
- **desktop flow**: `apps/desktop/tests/desktop_flow.rs`. It runs the desktop command layer against relay nodes on localhost.
- **bridge test**: `crates/flink-ui-bridge/tests/bridge.rs`.
- **desktop UI test**: `scripts/ui_desktop_test.mjs`. It runs the desktop interface in Chromium against a stand-in core with made-up data (`scripts/test_pages/demo_core.js`).
- **desktop smoke**: the real Tauri window under Xvfb, driven with xdotool (2026-12-17).

## Spec section 8: usability

| # | Requirement | Check | Status |
|---|-------------|-------|--------|
| 1 | First start in three steps: name, how to connect, invite a friend (D-060, D-061; the spec had name, QR code, start chatting) | auto: desktop UI test "first start"; browser test "onboarding" | PASS |
| 2 | One primary action per screen | The first start and dialogs have one. The friends page (accept, invite) and the connection settings have several, by design of D-062 | PARTIAL |
| 3 | Large targets and text | Base font 16 px, main buttons about 42 px, icon buttons about 38 px (reduced from 18 px and 48 px, D-062); "Big text" gives 20 px and 52 px | PARTIAL |
| 4 | Big-text option | auto: browser test (setting survives a reload, `big-text` class applied) | PASS |
| 5 | Plain words ("safety code", not "fingerprint") | review of `ui/i18n/en.json` and `de.json` | PASS |
| 6 | Settings stay easy to survey | auto: browser test "settings are split into sections"; passphrase, recovery and server details are folded | PASS |
| 7 | Human error messages | auto: browser test (network error, wrong passphrase, invalid link are full sentences); every core error code has a sentence in both languages | PASS |
| 8 | Keyboard support | auto: browser test (Tab reaches the controls, Enter submits); manual: desktop smoke onboarding done with the keyboard only | PASS |
| 9 | Screen-reader support | auto: every control has a label or name; the status line is `aria-live`; focus moves to each screen's heading. **Not tested** with a real screen reader (NVDA, VoiceOver, Orca) | PARTIAL |
| 10 | German and English, strings in JSON files | auto: browser test switches to German; both files have the same keys (checked when written) | PASS |

## Spec section 7: message display

| # | Requirement | Check | Status |
|---|-------------|-------|--------|
| 11 | Plain text only; `textContent`, never `innerHTML`, for peer strings | auto: `check_csp.mjs` forbids HTML sinks in all TypeScript; `ui/src/dom.ts` builds text nodes only; browser test shows a hostile name (`<img src=x onerror=…>`) as text and no alert runs | PASS |
| 12 | No Markdown, HTML, link previews or automatic fetching; no remote images, fonts or scripts | auto: browser test, "no request left localhost"; the CSP allows only `'self'` | PASS |
| 13 | Links shown as text; a click opens a confirmation with the full address, raw and punycode-decoded; then the system browser; http and https only | auto: link parsing and punycode decoding (browser test, in Node); the desktop refuses `javascript:`, `file:` and addresses with control characters (desktop flow). **Not tested**: the dialog itself, because no running UI received a message containing a link | PARTIAL |
| 14 | Bidi and control characters removed from display names and file names | auto: bridge test (name), browser test (bidi control not shown), M9 file-name tests | PASS |
| 15 | Registry names are ASCII only | M7 name rules (`[a-z][a-z0-9_]{2,31}`); the UI has no registry screen yet | PASS (core) / UNIMPLEMENTED (UI) |

## Spec section 7: files

| # | Requirement | Check | Status |
|---|-------------|-------|--------|
| 16 | Saved with a sanitised name, never overwritten | auto: M9 `files.rs`; desktop flow saves `../pic.png` as `_pic.png` | PASS |
| 17 | OS download marker (Zone.Identifier, quarantine) | not built (OQ-022) | UNIMPLEMENTED |
| 18 | Warning before opening executable or script types | auto: the desktop marks `run.sh` as risky (desktop flow); the UI asks before opening risky files. **Not tested**: the dialog in a running UI | PARTIAL |
| 19 | Preview only PNG, JPEG, WebP and GIF up to 20 megapixels, decoded by the webview from a blob URL; no SVG, PDF or HTML | auto: header check before any decoding (bridge test, desktop flow); SVG and PDF are refused. **Not tested**: showing the image in a running UI | PARTIAL |
| 20 | One-time notice that photos can contain location data | built (shown before the first image is sent). **Not tested** in a running UI | PARTIAL |

## Spec section 7: UI hardening

| # | Requirement | Check | Status |
|---|-------------|-------|--------|
| 21 | The exact CSP (default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; …; frame-ancestors 'none') | auto: `check_csp.mjs` (HTML meta tag and Tauri config); browser test (the served header) | PASS |
| 22 | connect-src limited to the app's own origin and the relay hosts from the manifest | auto: `'self'` only (no relay hosts while browser networking is missing); the desktop adds only Tauri's IPC origins | PASS |
| 23 | Trusted Types required | auto: browser test, where `innerHTML` and `insertAdjacentHTML` throw; only the `flink-worker` policy exists. The eval block relies on the policy (no `'unsafe-eval'`), because DevTools evaluation is exempt from CSP eval checks | PASS |
| 24 | No inline scripts or styles | auto: `check_csp.mjs`; browser test with no CSP violations from the app | PASS |
| 25 | Tauri: minimal capabilities, no filesystem, shell or HTTP plugin, a small list of validated IPC commands | auto: `check_csp.mjs` requires the capability to be exactly `allow-core-call` and no plugins; build.rs registers only `core_call`; every request field is validated in Rust (desktop flow refusals) | PASS |
| 26 | Devtools off in release builds | Tauri's `devtools` feature is not enabled, so release builds contain no inspector. **Not tested** at runtime on a release build | PARTIAL |
| 27 | The Rust core holds all secrets; in the browser the core runs in a Worker behind a typed postMessage API | auto: browser test (IndexedDB holds only the `FLKB1` sealed snapshot, no readable name); typed contract in `ui/src/core_api.ts` | PASS |

## Platforms and remaining gaps

| # | Item | Status |
|---|------|--------|
| 28 | QR code is easy to scan | **FAIL**: invite links are about 3.4 KB, so the QR code is close to version 40 (desktop smoke screenshot). Fix in OQ-012 |
| 29 | Scanning a QR code with the camera (rqrr) | UNIMPLEMENTED (OQ-029); a pasted link works |
| 30 | Browser can chat (networking in the Worker) | UNIMPLEMENTED (OQ-027). The browser app creates and unlocks accounts and previews invites; network actions show a clear message |
| 31 | PWA install and signed updates (service worker) | UNIMPLEMENTED after M12 as well (OQ-036); the web manifest and icon are present |
| 32 | Desktop on Linux | PASS (desktop smoke: onboarding, account creation, QR screen through real IPC) |
| 33 | Desktop on Windows and macOS | not tested (no machines here) |
| 34 | Group screen | PASS (desktop flow: create, receive, send); the screen itself is **not tested** in a running UI |

## Live check, 2026-12-17 (after M13)

The release desktop app was driven by hand under Xvfb (Linux, WebKitGTK) against local
`flink-node`s, with `flink-cli` as the other person. Screens were checked by screenshot.

Worked: create an account (name and passphrase), QR screen, add a contact by invite link (name
preview), contact request and acceptance, messages both ways (HTML in a message shown as plain
text), safety code (same 60 digits on both sides) and marking it checked, unlock after restart
(wrong passphrase refused with a clear message; contacts, verification and history kept),
message received while restarting, settings (language switch to German, retention, recovery
code, update line), group creation and a group message, restore from the recovery code (a typo
refused; the restored account has the same keys), three nodes forming one network.

Found and fixed in this check:
- the desktop start screen said "In the browser, Flink cannot connect to the network yet";
- the call button was missing after creating an account (until a restart);
- the safety-code hint showed a literal `{name}`;
- an older invite preview could overwrite a newer one while typing;
- status messages never went away; they now clear after 8 s (errors after 20 s);
- the last settings line was hidden under the status bar;
- the native "Choose File" control is now an "Attach a file" button; group member list and
  opened sections are spaced and framed like the rest;
- unverified contacts now get a small hint in the chat (spec section 4);
- restoring from the recovery code did not exist (D-059);
- `flink-node` could not join other nodes (`--bootstrap` added);
- the restore screen first rendered blank because of an attribute outside the allow list;
  `scripts/check_csp.mjs` now checks every attribute used in the UI code.

Still open: calls do not work in the Linux desktop app (OQ-033, refused with a clear message);
the safety and recovery codes have no QR codes (OQ-048); no unread marker (OQ-049); the invite
QR code is too dense (OQ-012); file attachment was not tried by hand (OQ-049).

## New interface, 2026-12-22 (D-060 to D-063)

Checked: the desktop UI test (first start in all three ways, unlock, writing and drafts, unread
marks, undelivered messages, files, links, groups, requests, safety code, search, settings,
360 px window), the browser test, and screenshots in Chromium and WebKitGTK (dark, light, German,
small window). The connection commands run against the real core in
`apps/desktop/tests/desktop_flow.rs` ("setup without configuration": host, invite, chat, restart).

Live check of the real desktop app: two instances on one computer in an invisible session, driven
with mouse and keyboard and checked by screenshot. Account with passphrase (no keychain there),
hosting, copying and pasting the invite, request, acceptance and messages both ways worked.

Added the same day (D-066 to D-071), covered by the desktop UI test: password, emergency code, lock
now, auto-lock, friend request switch, new link, blocked list, previews, older messages, waiting
messages, updates, and the key holder page up to publishing.

Not checked: two computers in one network, a forwarded port, screen readers, Windows and macOS.
The items above that name the old screens describe the earlier interface.
