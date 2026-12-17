// Frame encryption worker for calls (spec section 4): WebRTC hands every encoded audio and
// video frame to this worker through RTCRtpScriptTransform; the WebAssembly core encrypts
// outgoing frames with our key and decrypts incoming frames with the sender's key. A frame
// that fails is dropped, never passed on unencrypted.
import init, { CallFrameTransform } from "./pkg/flink_web.js";

interface KeyMessage {
  type: "own" | "peer" | "remove" | "stats";
  callId?: Uint8Array;
  secret?: Uint8Array;
  senderIndex?: number;
  generation?: number;
}

interface TransformOptions {
  role: "send" | "recv";
  senderIndex: number;
}

interface EncodedFrame {
  data: ArrayBuffer;
  type?: "key" | "delta" | "empty";
}

interface ScriptTransformer {
  readable: ReadableStream<EncodedFrame>;
  writable: WritableStream<EncodedFrame>;
  options: TransformOptions;
}

const ready = init();
let frames: CallFrameTransform | null = null;
const stats = { encrypted: 0, decrypted: 0, dropped: 0 };

// 0 audio, 1 video key frame, 2 video delta frame (the core keeps these bytes in the clear).
function kindOf(frame: EncodedFrame): number {
  if (frame.type === undefined) return 0;
  return frame.type === "key" ? 1 : 2;
}

self.addEventListener("message", (ev: MessageEvent<KeyMessage>) => {
  void ready.then(() => {
    const m = ev.data;
    if (m.type === "stats") {
      self.postMessage({ type: "stats", ...stats });
      return;
    }
    if (m.callId && !frames) frames = new CallFrameTransform(m.callId);
    if (!frames) return;
    try {
      if (m.type === "own" && m.secret) frames.set_own_key(m.secret, m.senderIndex ?? 0, m.generation ?? 0);
      if (m.type === "peer" && m.secret) frames.add_peer_key(m.senderIndex ?? 0, m.generation ?? 0, m.secret);
      if (m.type === "remove") frames.remove_peer(m.senderIndex ?? 0);
    } catch {
      stats.dropped++;
    }
  });
});

function transform(t: ScriptTransformer): void {
  const send = t.options.role === "send";
  const stream = new TransformStream<EncodedFrame, EncodedFrame>({
    async transform(frame, controller) {
      await ready;
      const f = frames;
      if (!f || frame.data.byteLength === 0) {
        stats.dropped++;
        return;
      }
      try {
        const data = new Uint8Array(frame.data);
        const out = send ? f.encrypt(kindOf(frame), data) : f.decrypt(t.options.senderIndex, kindOf(frame), data);
        frame.data = out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength) as ArrayBuffer;
        if (send) stats.encrypted++;
        else stats.decrypted++;
        controller.enqueue(frame);
      } catch {
        stats.dropped++;
      }
    },
  });
  void t.readable.pipeThrough(stream).pipeTo(t.writable);
}

self.addEventListener("rtctransform", (ev: Event) => {
  transform((ev as Event & { transformer: ScriptTransformer }).transformer);
});
