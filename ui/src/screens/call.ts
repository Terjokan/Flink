// A 1:1 call. Media uses WebRTC; every encoded frame passes through the frame-encryption
// worker (RTCRtpScriptTransform with the WebAssembly core), so DTLS-SRTP is only an outer
// layer (spec section 4). Without RTCRtpScriptTransform the call does not start: media is
// never sent with only the transport encryption.
import type { App, Screen } from "../app.js";
import { avatar, button } from "../app.js";
import type { CallEvent, CallKey, UiEvent } from "../core_api.js";
import { base64ToBytes, h } from "../dom.js";
import { t } from "../i18n.js";
import { createCallWorker } from "../trusted.js";
import { chatScreen } from "./chat.js";

const REKEY_MS = 10 * 60 * 1000;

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

export function callScreen(peer: string, name: string, offer: CallEvent | null): Screen {
  let view: HTMLElement | null = null;
  let pc: RTCPeerConnection | null = null;
  let worker: Worker | null = null;
  let stream: MediaStream | null = null;
  let callId = offer?.callId ?? "";
  let rekey = 0;
  let ended = false;
  const pendingIce: RTCIceCandidateInit[] = [];
  const statusLine = h("p", { attrs: { class: "call-status", "aria-live": "polite" } }, t("call.connecting"));
  const local = h("video", { attrs: { class: "local", "aria-label": t("call.you") } });
  const remote = h("video", { attrs: { class: "remote", "aria-label": t("call.them", { name }) } });
  local.muted = true;
  local.autoplay = true;
  remote.autoplay = true;

  function setKey(type: "own" | "peer", key: { senderIndex: number; generation: number; secret: string }): void {
    worker?.postMessage({ type, callId: hexToBytes(callId), senderIndex: key.senderIndex, generation: key.generation, secret: base64ToBytes(key.secret) });
  }

  function stop(app: App, tellPeer: boolean): void {
    if (ended) return;
    ended = true;
    clearInterval(rekey);
    pc?.close();
    stream?.getTracks().forEach((tr) => tr.stop());
    worker?.terminate();
    if (tellPeer && callId) void app.core.call("call_hangup", { callId }).catch(() => undefined);
    app.say(t("call.ended"));
    app.show(chatScreen(peer, name, false));
  }

  async function setup(app: App): Promise<void> {
    if (!callsSupported()) {
      app.say(t("call.unsupported"));
      if (offer) void app.core.call("call_hangup", { callId });
      return app.show(chatScreen(peer, name, false));
    }
    const settings = await app.core.call("get_settings", {});
    const relayOnly = settings["hide_my_ip"] === "1" || (offer?.relayOnly ?? false);
    const turn = await app.core.call("turn_servers", {});
    if (relayOnly && turn.length === 0) {
      app.say(t("call.relay_needs_turn"));
      if (offer) void app.core.call("call_hangup", { callId });
      return app.show(chatScreen(peer, name, false));
    }
    try {
      stream = await navigator.mediaDevices.getUserMedia({ audio: true, video: true });
    } catch {
      app.say(t("call.no_media"));
      if (offer) void app.core.call("call_hangup", { callId });
      return app.show(chatScreen(peer, name, false));
    }
    local.srcObject = stream;
    worker = createCallWorker();
    pc = new RTCPeerConnection({
      iceServers: turn.map((s) => ({ urls: s.urls, username: s.username, credential: s.credential })),
      iceTransportPolicy: relayOnly ? "relay" : "all",
    });
    let key: CallKey | null = null;
    if (!offer) {
      key = await app.core.call("call_start", { id: peer, relayOnly });
      callId = key.callId;
      setKey("own", key);
    } else {
      setKey("peer", offer);
    }
    // 1:1: the two participants have indexes 0 and 1.
    const peerIndex = offer ? offer.senderIndex : 1 - (key?.senderIndex ?? 0);
    for (const track of stream.getTracks()) {
      const sender = pc.addTrack(track, stream);
      (sender as RTCRtpSender & { transform: unknown }).transform = new RTCRtpScriptTransform(worker, { role: "send", senderIndex: 0 });
    }
    // The clear header length of encrypted video frames is VP8's (D-054): prefer VP8.
    const vp8 = RTCRtpReceiver.getCapabilities("video")?.codecs.filter((c) => c.mimeType === "video/VP8") ?? [];
    for (const tr of pc.getTransceivers()) {
      if (tr.sender.track?.kind === "video" && vp8.length > 0) tr.setCodecPreferences(vp8);
    }
    pc.addEventListener("track", (ev) => {
      (ev.receiver as RTCRtpReceiver & { transform: unknown }).transform = new RTCRtpScriptTransform(worker as Worker, { role: "recv", senderIndex: peerIndex });
      remote.srcObject = ev.streams[0] ?? null;
    });
    pc.addEventListener("icecandidate", (ev) => {
      if (ev.candidate) void app.core.call("call_ice", { callId, peer, candidate: JSON.stringify(ev.candidate.toJSON()) }).catch(() => undefined);
    });
    pc.addEventListener("connectionstatechange", () => {
      if (pc?.connectionState === "connected") statusLine.textContent = t("call.connected");
      if (pc?.connectionState === "failed") stop(app, true);
    });
    if (!offer) {
      const desc = await pc.createOffer();
      await pc.setLocalDescription(desc);
      await app.core.call("call_offer", { callId, peer, sdp: desc.sdp ?? "" });
    } else {
      await pc.setRemoteDescription({ type: "offer", sdp: offer.sdp });
      for (const c of pendingIce.splice(0)) await pc.addIceCandidate(c);
      const desc = await pc.createAnswer();
      await pc.setLocalDescription(desc);
      setKey("own", await app.core.call("call_answer", { callId, peer, sdp: desc.sdp ?? "" }));
    }
    // A new key generation every 10 minutes (spec section 4).
    rekey = setInterval(() => {
      void app.core.call("call_rekey", { callId }).then((k) => setKey("own", k)).catch(() => undefined);
    }, REKEY_MS);
  }

  async function onCall(app: App, ev: CallEvent): Promise<void> {
    if (ev.callId !== callId || ev.chat !== peer || !pc) {
      if (ev.callId === callId && ev.signal === "ice") pendingIce.push(JSON.parse(ev.candidate) as RTCIceCandidateInit);
      return;
    }
    switch (ev.signal) {
      case "answer":
        setKey("peer", ev);
        await pc.setRemoteDescription({ type: "answer", sdp: ev.sdp });
        for (const c of pendingIce.splice(0)) await pc.addIceCandidate(c);
        break;
      case "ice": {
        const c = JSON.parse(ev.candidate) as RTCIceCandidateInit;
        if (pc.remoteDescription) await pc.addIceCandidate(c);
        else pendingIce.push(c);
        break;
      }
      case "rekey":
        setKey("peer", ev);
        break;
      case "hangup":
        stop(app, false);
        break;
      default:
        break;
    }
  }

  return {
    fastPoll: true,
    async render(app: App) {
      if (view) return view;
      const toggle = (kind: "audio" | "video", btn: HTMLButtonElement, on: string, off: string): void => {
        const tracks = kind === "audio" ? stream?.getAudioTracks() : stream?.getVideoTracks();
        const enabled = !(tracks?.[0]?.enabled ?? true);
        tracks?.forEach((tr) => (tr.enabled = enabled));
        const label = btn.querySelector("span");
        if (label) label.textContent = enabled ? on : off;
        btn.setAttribute("aria-pressed", String(!enabled));
      };
      const mute: HTMLButtonElement = button(t("action.mute"), "secondary", () => toggle("audio", mute, t("action.mute"), t("action.unmute")), "mic");
      const cam: HTMLButtonElement = button(t("action.camera_off"), "secondary", () => toggle("video", cam, t("action.camera_off"), t("action.camera_on")), "video");
      view = h(
        "main",
        { attrs: { class: "call" } },
        h("header", null, avatar(name, peer), h("div", null, h("h1", null, t("call.title", { name })), statusLine)),
        h("div", { attrs: { class: "videos" } }, remote, local),
        h(
          "div",
          { attrs: { class: "actions" } },
          mute,
          cam,
          button(t("action.hang_up"), "danger", () => stop(app, true), "phone-off"),
        ),
      );
      void setup(app).catch(() => stop(app, true));
      return view;
    },
    onEvents(app: App, events: UiEvent[]) {
      for (const ev of events) if (ev.kind === "call") void onCall(app, ev);
    },
  };
}
