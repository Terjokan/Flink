// Test page (not shipped): two peer connections in one page, fake camera and microphone,
// every frame through the real call_worker.js (WebAssembly frame encryption). `run(wrongKey)`
// returns what the receiver could decode.
const policy = trustedTypes.createPolicy("flink-worker", {
  createScriptURL: (s) => {
    if (s !== new URL("/call_worker.js", location.href).href) throw new Error("not allowed");
    return s;
  },
});

function worker() {
  return new Worker(policy.createScriptURL(new URL("/call_worker.js", location.href).href), { type: "module" });
}

function stats(w) {
  return new Promise((resolve) => {
    w.addEventListener("message", (ev) => { if (ev.data.type === "stats") resolve(ev.data); }, { once: true });
    w.postMessage({ type: "stats" });
  });
}

async function run(wrongKey) {
  const callId = new Uint8Array(16).fill(7);
  const secretA = crypto.getRandomValues(new Uint8Array(32));
  const send = worker();
  const recv = worker();
  send.postMessage({ type: "own", callId, secret: secretA, senderIndex: 0, generation: 0 });
  const peerSecret = wrongKey ? crypto.getRandomValues(new Uint8Array(32)) : secretA;
  recv.postMessage({ type: "peer", callId, secret: peerSecret, senderIndex: 0, generation: 0 });
  const media = await navigator.mediaDevices.getUserMedia({ audio: true, video: true });
  const a = new RTCPeerConnection();
  const b = new RTCPeerConnection();
  a.onicecandidate = (e) => e.candidate && b.addIceCandidate(e.candidate);
  b.onicecandidate = (e) => e.candidate && a.addIceCandidate(e.candidate);
  for (const track of media.getTracks()) {
    const sender = a.addTrack(track, media);
    sender.transform = new RTCRtpScriptTransform(send, { role: "send", senderIndex: 0 });
  }
  for (const t of a.getTransceivers()) {
    if (t.sender.track?.kind !== "video") continue;
    const vp8 = RTCRtpReceiver.getCapabilities("video").codecs.filter((c) => c.mimeType === "video/VP8");
    t.setCodecPreferences(vp8);
  }
  b.ontrack = (e) => { e.receiver.transform = new RTCRtpScriptTransform(recv, { role: "recv", senderIndex: 0 }); };
  await a.setLocalDescription(await a.createOffer());
  await b.setRemoteDescription(a.localDescription);
  await b.setLocalDescription(await b.createAnswer());
  await a.setRemoteDescription(b.localDescription);
  await new Promise((r) => setTimeout(r, 6000));
  let framesDecoded = 0;
  let audioPackets = 0;
  (await b.getStats()).forEach((s) => {
    if (s.type === "inbound-rtp" && s.kind === "video") framesDecoded = s.framesDecoded ?? 0;
    if (s.type === "inbound-rtp" && s.kind === "audio") audioPackets = s.packetsReceived ?? 0;
  });
  const out = { framesDecoded, audioPackets, sender: await stats(send), receiver: await stats(recv) };
  a.close();
  b.close();
  media.getTracks().forEach((t) => t.stop());
  send.terminate();
  recv.terminate();
  return out;
}

window.callTest = run;
document.getElementById("result").textContent = "ready";
