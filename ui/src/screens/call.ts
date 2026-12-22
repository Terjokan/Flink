// A 1:1 call. Media uses WebRTC; every encoded frame passes through the frame-encryption
// worker (RTCRtpScriptTransform with the WebAssembly core), so DTLS-SRTP is only an outer
// layer (spec section 4). Without RTCRtpScriptTransform the call does not start: media is
// never sent with only the transport encryption.
//
// Every call has three lines in this order: microphone, camera, screen. The desktop app does
// the same. Turning something on or off only changes what a line carries.
import type { App, Screen } from "../app.js";
import { avatar } from "../app.js";
import type { CallEvent, CallKey, UiEvent } from "../core_api.js";
import { base64ToBytes, h, icon } from "../dom.js";
import { t } from "../i18n.js";
import { createCallWorker } from "../trusted.js";
import { chatScreen } from "./chat.js";

const REKEY_MS = 10 * 60 * 1000;
// Nobody answers for so long: hang up.
const RING_MS = 60 * 1000;
const MICROPHONE = 1;
const CAMERA = 2;
const SCREEN = 4;

declare class RTCRtpScriptTransform {
  constructor(worker: Worker, options: { role: "send" | "recv"; senderIndex: number });
}

function hexToBytes(hex: string): Uint8Array {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  return out;
}

// Without this browser feature the frames could not be encrypted by us, so there are no calls.
export function callsSupported(): boolean {
  return typeof (globalThis as { RTCRtpScriptTransform?: unknown }).RTCRtpScriptTransform !== "undefined";
}

// Phones have no way to share the screen from a web view.
function screenSupported(): boolean {
  return typeof (navigator.mediaDevices as Partial<MediaDevices> | undefined)?.getDisplayMedia === "function";
}

// Both ways of filtering are built into the browser or system; "strong" asks for the one that
// leaves only voices, where it exists.
function microphoneWish(noise: string): MediaTrackConstraints {
  const wish: MediaTrackConstraints & { voiceIsolation?: boolean } = {
    echoCancellation: true,
    autoGainControl: true,
    noiseSuppression: noise !== "off",
    voiceIsolation: noise === "strong",
  };
  return wish;
}

export function callScreen(peer: string, name: string, offer: CallEvent | null, withCamera: boolean): Screen {
  let view: HTMLElement | null = null;
  let pc: RTCPeerConnection | null = null;
  let worker: Worker | null = null;
  let callId = offer?.callId ?? "";
  let rekey = 0;
  let ringing = 0;
  let ended = false;
  let answered = offer !== null;
  let relayOnly = false;
  let media = MICROPHONE;
  let theirs = MICROPHONE;
  // Ours: microphone, camera, screen.
  const tracks: (MediaStreamTrack | null)[] = [null, null, null];
  let queue: Promise<void> = Promise.resolve();
  const pendingIce: RTCIceCandidateInit[] = [];
  const statusLine = h("p", { attrs: { class: "call-status", "aria-live": "polite" } }, t(offer ? "call.connecting" : "call.ringing"));
  const video = (cls: string, label: string): HTMLVideoElement => {
    const v = h("video", { attrs: { class: cls, "aria-label": label } });
    v.autoplay = true;
    v.muted = true;
    v.playsInline = true;
    return v;
  };
  const local = video("local", t("call.you"));
  const remote = video("remote", t("call.them", { name }));
  const screen = video("screen", t("call.screen_of", { name }));
  const sound = h("audio", null);
  sound.autoplay = true;
  const face = h("div", { attrs: { class: "face" } }, avatar(name, peer));
  const muted = h("p", { attrs: { class: "their-mute", "aria-live": "polite" } }, icon("mic-off"), t("call.they_muted", { name }));
  const stage = h("div", { attrs: { class: "videos" } }, screen, remote, face, sound, local, muted);

  function layout(): void {
    stage.classList.toggle("their-camera", (theirs & CAMERA) !== 0);
    stage.classList.toggle("their-screen", (theirs & SCREEN) !== 0);
    stage.classList.toggle("own-camera", (media & CAMERA) !== 0);
    paint();
  }

  function setKey(type: "own" | "peer", key: { senderIndex: number; generation: number; secret: string }): void {
    worker?.postMessage({ type, callId: hexToBytes(callId), senderIndex: key.senderIndex, generation: key.generation, secret: base64ToBytes(key.secret) });
  }

  function stop(app: App, tellPeer: boolean, message = t("call.ended")): void {
    if (ended) return;
    ended = true;
    clearInterval(rekey);
    clearTimeout(ringing);
    pc?.close();
    for (const track of tracks) track?.stop();
    worker?.terminate();
    if (tellPeer && callId) void app.core.call("call_hangup", { callId }).catch(() => undefined);
    app.say(message);
    app.show(chatScreen(peer, name, false));
  }

  // Before there is a connection, the other side learns it with the first signal after it.
  function tellMedia(app: App): void {
    if (pc?.connectionState === "connected") void app.core.call("call_media", { callId, media }).catch(() => undefined);
  }

  async function put(line: number, track: MediaStreamTrack | null): Promise<void> {
    const old = tracks[line];
    tracks[line] = track;
    if (old && old !== track) old.stop();
    await pc?.getTransceivers()[line]?.sender.replaceTrack(track);
    const bit = 1 << line;
    media = track?.enabled ? media | bit : media & ~bit;
    if (line === 1) local.srcObject = track ? new MediaStream([track]) : null;
    layout();
  }

  async function setCamera(app: App, on: boolean): Promise<void> {
    try {
      const stream = on ? await navigator.mediaDevices.getUserMedia({ video: { width: { ideal: 1280 }, height: { ideal: 720 } } }) : null;
      if (ended) return stream?.getTracks().forEach((tr) => tr.stop());
      await put(1, stream?.getVideoTracks()[0] ?? null);
    } catch {
      app.say(t("call.no_camera"));
    }
    tellMedia(app);
  }

  async function setScreen(app: App, on: boolean): Promise<void> {
    try {
      const stream = on ? await navigator.mediaDevices.getDisplayMedia({ video: { frameRate: { max: 30 } }, audio: false }) : null;
      if (ended) return stream?.getTracks().forEach((tr) => tr.stop());
      const track = stream?.getVideoTracks()[0] ?? null;
      if (track) {
        track.contentHint = "detail";
        // Stopped in the browser's own bar.
        track.addEventListener("ended", () => {
          if (tracks[2] === track) void setScreen(app, false);
        });
      }
      await put(2, track);
    } catch (e) {
      // Closing the choice of the browser is no problem to report.
      if ((e as DOMException).name !== "NotAllowedError") app.say(t("call.no_screen"));
    }
    tellMedia(app);
  }

  // Encryption for all lines, before anything is sent or shown.
  function protect(peerIndex: number): void {
    if (!pc || !worker) return;
    const vp8 = RTCRtpReceiver.getCapabilities("video")?.codecs.filter((c) => c.mimeType === "video/VP8") ?? [];
    pc.getTransceivers().forEach((tr, line) => {
      (tr.sender as RTCRtpSender & { transform: unknown }).transform = new RTCRtpScriptTransform(worker as Worker, { role: "send", senderIndex: 0 });
      (tr.receiver as RTCRtpReceiver & { transform: unknown }).transform = new RTCRtpScriptTransform(worker as Worker, { role: "recv", senderIndex: peerIndex });
      tr.direction = "sendrecv";
      // The clear header length of encrypted video frames is VP8's (D-054).
      if (line > 0 && vp8.length > 0) tr.setCodecPreferences(vp8);
      const show = [sound, remote, screen][line];
      if (show) show.srcObject = new MediaStream([tr.receiver.track]);
    });
  }

  async function setup(app: App): Promise<void> {
    if (!callsSupported()) {
      if (offer) void app.core.call("call_hangup", { callId });
      return stop(app, false, t("call.unsupported"));
    }
    const settings = await app.core.call("get_settings", {});
    relayOnly = settings["hide_my_ip"] === "1" || settings["anonymous"] === "1" || (offer?.relayOnly ?? false);
    try {
      const stream = await navigator.mediaDevices.getUserMedia({ audio: microphoneWish(settings["call_noise"] ?? "strong") });
      if (ended) return stream.getTracks().forEach((tr) => tr.stop());
      tracks[0] = stream.getAudioTracks()[0] ?? null;
    } catch {
      return stop(app, offer !== null, t("call.no_microphone"));
    }
    let key: CallKey | null = null;
    let relays;
    if (offer) {
      relays = await app.core.call("call_relays", { callId });
    } else {
      const started = await app.core.call("call_start", { id: peer, relayOnly });
      if (ended) return void app.core.call("call_hangup", { callId: started.callId }).catch(() => undefined);
      key = started;
      relays = started.relays;
      callId = started.callId;
    }
    if (relayOnly && relays.length === 0) return stop(app, true, t("call.relay_needs_turn"));
    worker = createCallWorker();
    if (key) setKey("own", key);
    if (offer) setKey("peer", offer);
    pc = new RTCPeerConnection({
      iceServers: relays.map((r) => ({ urls: r.urls, username: r.username, credential: r.credential })),
      iceTransportPolicy: relayOnly ? "relay" : "all",
      bundlePolicy: "max-bundle",
    });
    const connection = pc;
    connection.addEventListener("icecandidate", (ev) => {
      if (ev.candidate?.candidate) void app.core.call("call_ice", { callId, peer, candidate: JSON.stringify(ev.candidate.toJSON()) }).catch(() => undefined);
    });
    connection.addEventListener("connectionstatechange", () => {
      const state = connection.connectionState;
      if (state === "connected") {
        clearTimeout(ringing);
        statusLine.textContent = t("call.connected");
        tellMedia(app);
      }
      if (state === "disconnected") statusLine.textContent = t("call.interrupted");
      if (state === "failed") stop(app, true, t("call.failed"));
    });
    if (offer) {
      await connection.setRemoteDescription({ type: "offer", sdp: offer.sdp });
    } else {
      for (const kind of ["audio", "video", "video"]) connection.addTransceiver(kind, { direction: "sendrecv" });
    }
    // 1:1: the two participants have indexes 0 and 1.
    protect(offer ? offer.senderIndex : 1 - (key?.senderIndex ?? 0));
    await put(0, tracks[0] ?? null);
    if (withCamera) await setCamera(app, true);
    if (ended) return;
    if (offer) {
      for (const c of pendingIce.splice(0)) await connection.addIceCandidate(c);
      const desc = await connection.createAnswer();
      // The core knows the call only after this; addresses go out afterwards.
      setKey("own", await app.core.call("call_answer", { callId, peer, sdp: desc.sdp ?? "" }));
      await connection.setLocalDescription(desc);
    } else {
      const desc = await connection.createOffer();
      await app.core.call("call_offer", { callId, peer, sdp: desc.sdp ?? "" });
      await connection.setLocalDescription(desc);
      ringing = setTimeout(() => stop(app, true, t("call.no_answer", { name })), RING_MS);
    }
    // A new key generation every 10 minutes (spec section 4).
    rekey = setInterval(() => {
      void app.core.call("call_rekey", { callId }).then((k) => setKey("own", k)).catch(() => undefined);
    }, REKEY_MS);
  }

  async function onCall(app: App, ev: CallEvent): Promise<void> {
    if (ev.signal === "offer") {
      // Busy. Whoever called is told, and can write instead.
      return void app.core.call("call_hangup", { callId: ev.callId }).catch(() => undefined);
    }
    if (ev.callId !== callId || ev.chat !== peer) return;
    switch (ev.signal) {
      case "answer":
        if (answered || !pc) return;
        answered = true;
        clearTimeout(ringing);
        statusLine.textContent = t("call.connecting");
        setKey("peer", ev);
        await pc.setRemoteDescription({ type: "answer", sdp: ev.sdp });
        for (const c of pendingIce.splice(0)) await pc.addIceCandidate(c);
        break;
      case "ice": {
        const c = JSON.parse(ev.candidate) as RTCIceCandidateInit;
        if (pc?.remoteDescription) await pc.addIceCandidate(c);
        else if (pendingIce.length < 64) pendingIce.push(c);
        break;
      }
      case "rekey":
        setKey("peer", ev);
        break;
      case "media":
        theirs = ev.media;
        layout();
        break;
      case "hangup":
        stop(app, false, answered ? t("call.ended") : t("call.declined", { name }));
        break;
    }
  }

  // Every state is said three times, by colour, picture and word: green goes out to the other
  // side, red is silenced, grey is off.
  const buttons: { el: HTMLButtonElement; bit: number; name: string; action: [string, string] }[] = [];
  function round(picture: string, label: string, state: string, kind: string, run: () => void): HTMLButtonElement {
    return h("button", { attrs: { type: "button", class: `round ${kind}`, "aria-label": label, title: label }, on: { click: run } }, h("i", null, icon(picture)), h("span", null, state));
  }
  function paint(): void {
    for (const b of buttons) {
      const on = (media & b.bit) !== 0;
      const label = t(b.action[on ? 0 : 1]);
      const picture = { mic: "mic", camera: "video", screen: "screen" }[b.name] ?? b.name;
      b.el.className = `round ${on ? "sending" : b.bit === MICROPHONE ? "muted" : "off"}`;
      b.el.title = label;
      b.el.setAttribute("aria-label", label);
      b.el.replaceChildren(h("i", null, icon(on ? picture : `${picture}-off`)), h("span", null, t(`call.state_${b.name}_${on ? "on" : "off"}`)));
    }
    muted.hidden = (theirs & MICROPHONE) !== 0;
  }

  return {
    fastPoll: true,
    async render(app: App) {
      if (view) return view;
      const toggle = (bit: number, name: string, on: string, off: string, run: () => void): HTMLButtonElement => {
        const el = round("mic", "", "", "off", run);
        buttons.push({ el, bit, name, action: [on, off] });
        return el;
      };
      view = h(
        "main",
        { attrs: { class: "call" } },
        h("header", null, avatar(name, peer), h("div", null, h("h1", null, t("call.title", { name })), statusLine)),
        stage,
        h(
          "div",
          { attrs: { class: "actions" } },
          toggle(MICROPHONE, "mic", "action.mute", "action.unmute", () => {
            const track = tracks[0];
            if (!track) return;
            track.enabled = !track.enabled;
            media ^= MICROPHONE;
            layout();
            tellMedia(app);
          }),
          toggle(CAMERA, "camera", "action.camera_off", "action.camera_on", () => void setCamera(app, (media & CAMERA) === 0)),
          screenSupported() ? toggle(SCREEN, "screen", "action.screen_off", "action.screen_on", () => void setScreen(app, (media & SCREEN) === 0)) : null,
          round("phone-off", t("action.hang_up"), t("action.hang_up"), "end", () => stop(app, true)),
        ),
      );
      layout();
      void setup(app).catch(() => stop(app, true, t("call.failed")));
      return view;
    },
    onEvents(app: App, events: UiEvent[]) {
      // One after the other: addresses must not overtake the answer.
      for (const ev of events) if (ev.kind === "call") queue = queue.then(() => onCall(app, ev)).catch(() => undefined);
    },
  };
}
