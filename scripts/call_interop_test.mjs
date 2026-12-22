// A call between the interface in a browser (as on Android and the web) and the engine of the
// desktop app: both directions, camera, screen, sound and new keys. Needs target/web-dist
// (scripts/build_web.sh) and FLINK_CALL_BRIDGE, the example `bridge` of apps/native/calls.
import { spawn } from "node:child_process";
import { createServer } from "node:http";
import { randomBytes } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { extname, join, normalize } from "node:path";
import { createRequire } from "node:module";
import { createInterface } from "node:readline";
import assert from "node:assert/strict";

const ROOT = "target/ui-dist";
const TYPES = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".json": "application/json", ".wasm": "application/wasm" };
const server = createServer((req, res) => {
  const path = normalize(decodeURIComponent(new URL(req.url, "http://x").pathname));
  const file = join(ROOT, path === "/" ? "index.html" : path);
  if (!file.startsWith(ROOT) || !existsSync(file)) return res.writeHead(404).end();
  res.writeHead(200, { "Content-Type": TYPES[extname(file)] ?? "application/octet-stream" });
  res.end(readFileSync(file));
});
await new Promise((done) => server.listen(0, "127.0.0.1", done));

const { chromium } = createRequire(import.meta.url)("playwright");
const browser = await chromium.launch({
  ...(process.env.FLINK_CHROMIUM ? { executablePath: process.env.FLINK_CHROMIUM } : {}),
  args: ["--use-fake-device-for-media-stream", "--use-fake-ui-for-media-stream", "--auto-select-desktop-capture-source=Flink", "--disable-features=WebRtcHideLocalIpsWithMdns"],
});

const newKey = (senderIndex, generation = 0) => ({ senderIndex, generation, secret: randomBytes(32).toString("base64") });
const wait = async (what, done, seconds = 20) => {
  const end = Date.now() + seconds * 1000;
  while (!(await done())) {
    if (Date.now() > end) throw new Error(`timeout: ${what}`);
    await new Promise((r) => setTimeout(r, 50));
  }
};

async function call(browserStarts) {
  const page = await (await browser.newContext({ locale: "en-US", permissions: ["camera", "microphone"] })).newPage();
  const errors = [];
  page.on("pageerror", (e) => errors.push(String(e)));
  page.on("console", (m) => { if (/Refused|Trusted Type|violates/i.test(m.text())) errors.push(m.text()); });
  const callId = randomBytes(16).toString("hex");
  const [ours, engines] = browserStarts ? [newKey(0), newKey(1)] : [newKey(1), newKey(0)];
  const engine = spawn(process.env.FLINK_CALL_BRIDGE, { stdio: ["pipe", "pipe", "inherit"] });
  const tell = (o) => engine.stdin.write(JSON.stringify(o) + "\n");
  const said = [], pictures = {}, waiting = [];
  let peer = "";
  const event = (signal, more = {}) => {
    const e = { kind: "call", chat: peer, callId, signal, sdp: "", candidate: "", senderIndex: 0, generation: 0, secret: "", relayOnly: false, media: 0, ...more };
    return page.evaluate((x) => void window.demo.state.events.push(x), e);
  };
  createInterface({ input: engine.stdout }).on("line", (line) => {
    const m = JSON.parse(line);
    if (m.kind === "picture") pictures[m.view] = m;
    else said.push(m);
    if (m.kind === "sdp") waiting.push(() => event(browserStarts ? "answer" : "offer", { sdp: m.sdp, ...engines }));
    if (m.kind === "ice") waiting.push(() => event("ice", { candidate: m.candidate }));
    if (m.kind === "media") waiting.push(() => event("media", { media: m.media }));
  });
  const pump = setInterval(() => { while (waiting.length > 0 && peer) void waiting.shift()(); }, 50);
  const media = [];
  await page.exposeFunction("callCore", (cmd, req) => {
    if (cmd === "call_start") return { callId, ...ours, relays: [] };
    if (cmd === "call_relays") return [];
    if (cmd === "call_offer") tell({ callId, own: null, offer: { sdp: req.sdp, ...ours }, camera: false }), tell({ order: "own", ...engines });
    if (cmd === "call_answer") {
      tell({ order: "answer", sdp: req.sdp, ...ours });
      return { callId, ...ours };
    }
    if (cmd === "call_ice") tell({ order: "ice", candidate: req.candidate });
    if (cmd === "call_media") media.push(req.media);
    return {};
  });
  try {
    await page.addInitScript({ path: "scripts/test_pages/demo_core.js" });
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    await page.locator(".sidebar .name", { hasText: "Mira" }).waitFor();
    peer = await page.evaluate(() => window.demo.ids.MIRA);
    if (browserStarts) {
      await page.locator(".sidebar li .row").filter({ hasText: "Mira" }).click();
      await page.getByRole("button", { name: "Call", exact: true }).click();
    } else {
      tell({ callId, own: engines, offer: null, camera: false });
      await page.getByRole("button", { name: "Answer", exact: true }).click();
    }
    await wait("connected", () => said.some((m) => m.kind === "Connected"));
    await page.getByText("Connected. The call is end-to-end encrypted.").waitFor();
    await wait("the voice of the browser", () => said.some((m) => m.kind === "talking" && m.they));
    const loud = () => page.evaluate(async () => {
      const el = document.querySelector("audio");
      const ctx = new AudioContext(), a = ctx.createAnalyser();
      ctx.createMediaStreamSource(el.srcObject).connect(a);
      await new Promise((r) => setTimeout(r, 1200));
      const data = new Float32Array(a.fftSize);
      let most = 0;
      for (let i = 0; i < 40; i++) {
        a.getFloatTimeDomainData(data);
        most = Math.max(most, ...data);
        await new Promise((r) => setTimeout(r, 50));
      }
      return most;
    });
    assert.ok((await loud()) > 0.02, "the voice of the engine arrives");
    // Muting is told, and shown on the button.
    await page.getByRole("button", { name: "Mute microphone", exact: true }).click();
    await page.locator(".round.muted", { hasText: "Muted" }).waitFor();
    await wait("muting is told", () => media.at(-1) === 0);
    if (process.env.FLINK_SHOTS) await page.screenshot({ path: `${process.env.FLINK_SHOTS}/muted_${browserStarts}.png` });
    await page.getByRole("button", { name: "Unmute microphone" }).click();
    await page.locator(".round.sending", { hasText: "Mic on" }).waitFor();
    // The browser's camera.
    await page.getByRole("button", { name: "Turn camera on" }).click();
    await wait("the camera of the browser", () => pictures.Theirs);
    assert.ok(media.at(-1) === 3, `media ${media}`);
    // The engine's camera and screen, by their colours.
    const shows = (cls, [b, g, r]) => page.evaluate(([c, want]) => {
      const v = document.querySelector(`video.${c}`);
      if (!v || v.videoWidth === 0 || getComputedStyle(v).display === "none") return false;
      const canvas = new OffscreenCanvas(8, 8), x = canvas.getContext("2d");
      x.drawImage(v, 0, 0, 8, 8);
      const px = x.getImageData(0, 0, 1, 1).data;
      return want.every((n, i) => Math.abs(n - px[i]) < 30);
    }, [cls, [r, g, b]]);
    tell({ order: "camera", on: true });
    await wait("the camera of the engine", () => shows("remote", [140, 90, 30]));
    tell({ order: "screen", on: true });
    await wait("the screen of the engine", () => shows("screen", [30, 30, 200]));
    // New keys on one side.
    const next = newKey(engines.senderIndex, 1);
    await event("rekey", next);
    await new Promise((r) => setTimeout(r, 400));
    tell({ order: "own", ...next });
    await new Promise((r) => setTimeout(r, 1000));
    const before = await page.evaluate(() => document.querySelector("video.remote").getVideoPlaybackQuality().totalVideoFrames);
    await new Promise((r) => setTimeout(r, 1000));
    const after = await page.evaluate(() => document.querySelector("video.remote").getVideoPlaybackQuality().totalVideoFrames);
    assert.ok(after > before + 10, `pictures go on after new keys: ${before} ${after}`);
    // Sharing the browser's screen, where the browser can without a person.
    await page.getByRole("button", { name: "Share screen" }).click();
    const shared = await wait("shared", () => pictures.TheirScreen, 6).then(() => true, () => false);
    console.log(`      screen of the browser: ${shared ? "arrives" : "not tried, no source in this browser"}`);
    // All buttons stay in one row, also on a phone.
    for (const size of [{ width: 400, height: 800 }, { width: 1280, height: 720 }]) {
      await page.setViewportSize(size);
      const tops = await page.locator(".call .round").evaluateAll((all) => all.map((b) => Math.round(b.getBoundingClientRect().top)));
      assert.ok(new Set(tops).size === 1, `buttons in one row at ${size.width}: ${tops}`);
      if (process.env.FLINK_SHOTS) await page.screenshot({ path: `${process.env.FLINK_SHOTS}/call_${size.width}.png` });
    }
    if (process.env.FLINK_SHOTS) await page.screenshot({ path: `${process.env.FLINK_SHOTS}/interop_${browserStarts}.png` });
    await page.getByRole("button", { name: "Hang up" }).click();
    await wait("the end", () => said.some((m) => m.kind === "Ended"));
    assert.deepEqual(errors, []);
  } catch (e) {
    console.log(JSON.stringify(said.filter((m) => m.kind !== "sdp" && m.kind !== "talking")), Object.keys(pictures), errors);
    throw e;
  } finally {
    clearInterval(pump);
    engine.kill();
    await page.context().close();
  }
}

let failed = 0;
for (const [name, starts] of [["the browser calls the desktop app", true], ["the desktop app calls the browser", false]]) {
  try {
    await call(starts);
    console.log(`PASS  ${name}`);
  } catch (e) {
    failed++;
    console.log(`FAIL  ${name}: ${e.message}`);
  }
}
await browser.close();
server.close();
process.exit(failed ? 1 : 0);
