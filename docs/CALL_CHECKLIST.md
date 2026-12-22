# Call checklist (M11)

The M11 gate asks for frame-encryption round-trip and tamper tests, and for the manual call checklist to be recorded. Both are below.

This build environment has no second computer and no Windows or macOS machine, and the real camera and microphone were left alone. A real person-to-person call was therefore **not** made. Each item says what was checked, and how.

## Automated (run by scripts/verify.sh)

| Check | Test | Result |
|-------|------|--------|
| Frame round trip for audio, video key frames and video delta frames, every size from 0 bytes to 60 KB | `crates/flink-chat/tests/calls.rs` round_trip_every_kind_and_size | PASS |
| Every flipped bit (two per byte) of an encrypted frame is refused, including the clear codec header (authenticated as AAD); truncated and extended frames too | calls.rs every_flipped_byte_is_refused | PASS |
| Wrong sender index, wrong key, wrong call id, wrong frame type and replays are refused | calls.rs wrong_key_sender_kind_replay | PASS |
| Rotation keeps the two newest generations per sender; a removed participant is refused | calls.rs rotation_keeps_two_generations_and_membership_change_cuts_off | PASS |
| Rotation after 10 minutes; a membership change gives a new generation with a new secret that the leaver cannot use; at most 6 participants | calls.rs sessions_rotate_and_change_membership | PASS |
| Offer and answer travel end to end; each side gets the other's frame secret and frames decrypt both ways; hide my IP of the caller applies to both sides | `crates/flink-chat/tests/messenger.rs` call_signalling_and_frame_keys | PASS |
| The desktop call commands over the real network on localhost: offer, answer, ICE (no key), rekey (generation 1), hangup; only the caller can be answered | `apps/desktop/tests/desktop_flow.rs` | PASS |
| WebRTC in Chromium 158 with a fake camera and microphone. Every frame goes through `call_worker.js` (RTCRtpScriptTransform plus the WebAssembly core), under the production CSP and Trusted Types. Right key: 417 frames encrypted and 417 decrypted, 118 video frames decoded. Wrong key: all 419 frames dropped, 0 decoded | `scripts/ui_browser_test.mjs`, test page `scripts/test_pages/call_loopback.*` | PASS |
| Engine of the desktop app: direct, through a relay, key change, unknown keys, hang-up, noise, echo, jitter | `apps/native/calls` tests | PASS |
| Relayed call between two desktop cores over the real network code on localhost | `apps/desktop/tests/desktop_flow.rs` | PASS |
| Browser interface (as on Android) against the desktop engine, both directions: sound, mute, camera, screen, new keys, hang-up | `scripts/call_interop_test.mjs` | PASS |
| The relay refuses tickets that are wrong or old, rubbish and floods, and sends nothing to other computers | `crates/flink-turn/tests/relay.rs` | PASS |

## Manual checklist

| # | Step | Status |
|---|------|--------|
| 1 | Two desktop apps on two computers, contacts with each other. A calls B; B sees "Incoming call" and nothing is sent before B answers | done with two apps on one computer (made-up camera and voice); **not** on two computers |
| 2 | Video and sound both ways; the status reads "Connected. The call is end-to-end encrypted." | done the same way; the clock and a lock show instead of the sentence |
| 3 | Mute, camera off and hang up work; the other side sees the end of the call | done, also deafen, screen, full screen, decline, calling each other at once, locking and closing the window during a call |
| 4 | A call longer than 10 minutes continues across the key rotation without a visible break | **not done** (a key change during a call is tested automatically) |
| 5 | Hide my IP: the call uses only the TURN relay (no host or server-reflexive candidates in `chrome://webrtc-internals`) | the engine sends and accepts only relayed addresses in the automatic test; **not** looked at in a real network |
| 6 | Linux desktop (WebKitGTK): calls work or the app clearly says they are not possible | done for the native app; the web view version refuses (OQ-033) |
| 7 | Windows (WebView2) and macOS (WKWebView) desktop calls | Windows: sound works under Wine; camera and screen were only compiled. macOS: **not done** |
| 8 | Browser calls | **not possible yet**: the browser has no networking (OQ-027) |
| 9 | Group call, mesh of up to 6 | **UNIMPLEMENTED in the UI** (OQ-032); the signalling and keys support up to 6 participants |
| 10 | Call setup below 3 seconds on a good network | **not measured** with real peers; on localhost the signalling round trip in the desktop flow test takes milliseconds |
