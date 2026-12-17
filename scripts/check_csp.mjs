// CSP and UI hardening check (spec section 7, "UI hardening"). No npm dependencies.
// Checks every HTML file in ui/ and apps/web/static, the Tauri config CSP, and the TypeScript sources.
import { readFileSync, readdirSync, statSync, existsSync } from "node:fs";
import { join, extname } from "node:path";

const REQUIRED_CSP = {
  "default-src": ["'none'"],
  "script-src": ["'self'", "'wasm-unsafe-eval'"],
  "style-src": ["'self'"],
  "img-src": ["'self'", "blob:"],
  "media-src": ["'self'", "blob:"],
  "base-uri": ["'none'"],
  "form-action": ["'none'"],
  "frame-ancestors": ["'none'"],
  "require-trusted-types-for": ["'script'"],
};
// connect-src is checked separately: only 'self' and explicit wss:/https: relay hosts, never wildcards.

const errors = [];
const fail = (file, msg) => errors.push(`${file}: ${msg}`);

function walk(dir, out = []) {
  if (!existsSync(dir)) return out;
  for (const name of readdirSync(dir)) {
    if (name === "node_modules" || name === "dist" || name === "pkg") continue;
    const p = join(dir, name);
    if (statSync(p).isDirectory()) walk(p, out);
    else out.push(p);
  }
  return out;
}

export function parseCsp(text) {
  const map = new Map();
  for (const part of text.split(";")) {
    const tokens = part.trim().split(/\s+/).filter(Boolean);
    if (tokens.length === 0) continue;
    map.set(tokens[0].toLowerCase(), tokens.slice(1));
  }
  return map;
}

// Tauri 2's own IPC channel: allowed in the desktop policy only.
const TAURI_IPC = ["ipc:", "http://ipc.localhost"];

export function checkCsp(file, csp, extraConnect = []) {
  const map = parseCsp(csp);
  for (const [dir, want] of Object.entries(REQUIRED_CSP)) {
    const got = map.get(dir);
    if (!got) { fail(file, `missing directive ${dir}`); continue; }
    if (got.length !== want.length || !want.every((w) => got.includes(w))) {
      fail(file, `${dir} must be exactly "${want.join(" ")}", got "${got.join(" ")}"`);
    }
  }
  const connect = map.get("connect-src");
  if (!connect) fail(file, "missing directive connect-src");
  else {
    for (const src of connect) {
      if (src === "'self'" || extraConnect.includes(src)) continue;
      if (/^(wss|https):\/\/[a-z0-9.-]+(:\d+)?$/.test(src) && !src.includes("*")) continue;
      fail(file, `connect-src entry not allowed: ${src}`);
    }
  }
  if (!map.has("trusted-types")) fail(file, "missing directive trusted-types");
  for (const [dir, vals] of map) {
    for (const v of vals) {
      if (v === "'unsafe-inline'" || v === "'unsafe-eval'" || v === "*" || v === "data:") {
        fail(file, `${dir} contains forbidden source ${v}`);
      }
    }
  }
}

function checkHtml(file) {
  const html = readFileSync(file, "utf8");
  const meta = html.match(/<meta\s+http-equiv="Content-Security-Policy"\s+content="([^"]+)"/i);
  if (!meta) fail(file, "no CSP meta tag");
  else checkCsp(file, meta[1]);
  // No inline scripts, no inline styles, no inline event handlers.
  for (const m of html.matchAll(/<script\b([^>]*)>([\s\S]*?)<\/script>/gi)) {
    if (!/\bsrc="/.test(m[1])) fail(file, "inline <script> found");
    if (m[2].trim() !== "") fail(file, "script tag with inline content");
    if (/\bsrc="(https?:)?\/\//.test(m[1])) fail(file, "remote script source");
  }
  if (/<style\b/i.test(html)) fail(file, "inline <style> found");
  if (/\sstyle="/i.test(html)) fail(file, "inline style attribute found");
  if (/\son[a-z]+="/i.test(html)) fail(file, "inline event handler found");
  if (/<link\b[^>]*href="(https?:)?\/\//i.test(html)) fail(file, "remote stylesheet or resource");
}

// Dangerous sinks in our TypeScript: peer data must go through textContent only.
const FORBIDDEN_TS = [
  [/\.innerHTML\b/, "innerHTML"],
  [/\.outerHTML\b/, "outerHTML"],
  [/insertAdjacentHTML/, "insertAdjacentHTML"],
  [/document\.write/, "document.write"],
  [/\beval\s*\(/, "eval"],
  [/\bnew\s+Function\b/, "new Function"],
  [/\bimport\s*\(/, "dynamic import()"],
  [/setTimeout\s*\(\s*["'`]/, "setTimeout with string"],
  [/setInterval\s*\(\s*["'`]/, "setInterval with string"],
  [/\.style\.cssText/, "cssText"],
  [/https?:\/\/[a-z]/i, "hard-coded remote URL"],
];

function checkTs(file) {
  const src = readFileSync(file, "utf8");
  src.split("\n").forEach((line, i) => {
    if (/^\s*\/\//.test(line)) return;
    for (const [re, name] of FORBIDDEN_TS) {
      if (re.test(line)) fail(`${file}:${i + 1}`, `forbidden sink ${name}`);
    }
  });
}

const htmlFiles = [...walk("ui"), ...walk("apps/web/static")].filter((f) => extname(f) === ".html");
const tsFiles = [...walk("ui"), ...walk("apps/web/src")].filter((f) => extname(f) === ".ts" && !f.endsWith(".d.ts"));

for (const f of htmlFiles) checkHtml(f);
for (const f of tsFiles) checkTs(f);

// Every attribute set through h() must be on dom.ts's allow list: h() throws on any other,
// which would leave a screen blank at run time.
if (existsSync("ui/src/dom.ts")) {
  const dom = readFileSync("ui/src/dom.ts", "utf8");
  const list = dom.slice(dom.indexOf("SAFE_ATTRS"), dom.indexOf("]);", dom.indexOf("SAFE_ATTRS")));
  const safe = new Set([...list.matchAll(/"([\w-]+)"/g)].map((m) => m[1]));
  for (const f of tsFiles.filter((x) => x.startsWith("ui/"))) {
    const src = readFileSync(f, "utf8");
    for (const m of src.matchAll(/attrs:\s*\{([^}]*)\}/g)) {
      for (const k of m[1].matchAll(/(?:^|,)\s*"?([\w-]+)"?\s*:/g)) {
        if (!safe.has(k[1])) fail(f, `attribute "${k[1]}" is not in SAFE_ATTRS (h() would throw)`);
      }
    }
  }
}

const tauriConf = "apps/desktop/tauri.conf.json";
if (existsSync(tauriConf)) {
  const conf = JSON.parse(readFileSync(tauriConf, "utf8"));
  const csp = conf?.app?.security?.csp;
  if (typeof csp !== "string") fail(tauriConf, "app.security.csp must be a string");
  else checkCsp(tauriConf, csp, TAURI_IPC);
  if (conf?.app?.withGlobalTauri) fail(tauriConf, "withGlobalTauri must be false");
  if (conf?.plugins && Object.keys(conf.plugins).length > 0) fail(tauriConf, "no Tauri plugins may be configured");
  if (conf?.app?.security?.dangerousDisableAssetCspModification) fail(tauriConf, "CSP modification must stay on");
  // Capabilities: the webview may call the single core command and nothing else.
  const capDir = "apps/desktop/capabilities";
  for (const f of walk(capDir).filter((x) => extname(x) === ".json")) {
    const cap = JSON.parse(readFileSync(f, "utf8"));
    const perms = cap.permissions ?? [];
    if (perms.length !== 1 || perms[0] !== "allow-core-call") fail(f, `capability permissions must be exactly ["allow-core-call"], got ${JSON.stringify(perms)}`);
    if (cap.remote) fail(f, "remote URLs must not get capabilities");
  }
}

if (htmlFiles.length === 0) console.log("no HTML files yet");
if (errors.length > 0) {
  for (const e of errors) console.error("CSP CHECK: " + e);
  process.exit(1);
}
console.log(`CSP check passed (${htmlFiles.length} HTML, ${tsFiles.length} TS files)`);
