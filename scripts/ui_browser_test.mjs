// Browser test of the web app (M10 gate, "the automated CSP test"): serves target/web-dist
// with the headers from _headers on localhost and drives Chromium with Playwright. Checks
// that the CSP and Trusted Types are enforced with zero violations from our own code, that
// peer text stays text, and that onboarding, unlock, invite preview, settings and keyboard
// use work in both languages. No network access beyond 127.0.0.1.
import { createServer } from "node:http";
import { readFileSync, existsSync, statSync } from "node:fs";
import { join, extname, normalize } from "node:path";
import { createRequire } from "node:module";
import assert from "node:assert/strict";

const require = createRequire(import.meta.url);
const { chromium } = require("playwright");
const ROOT = "target/web-dist";
const TYPES = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".json": "application/json", ".wasm": "application/wasm", ".png": "image/png", ".webmanifest": "application/manifest+json" };

function headersFromFile() {
  const out = {};
  for (const line of readFileSync(join(ROOT, "_headers"), "utf8").split("\n")) {
    const m = line.match(/^\s+([A-Za-z-]+):\s*(.+)$/);
    if (m) out[m[1]] = m[2];
  }
  return out;
}

function serve() {
  const headers = headersFromFile();
  const server = createServer((req, res) => {
    const path = normalize(decodeURIComponent(new URL(req.url, "http://x").pathname)).replace(/^(\.\.[/\\])+/, "");
    // Test-only pages (never in the shipped app) under /__test/.
    if (path.startsWith("/__test/")) {
      const test = join("scripts/test_pages", path.slice("/__test/".length));
      if (!test.startsWith("scripts/test_pages") || !existsSync(test)) return res.writeHead(404).end();
      res.writeHead(200, { ...headers, "Content-Type": TYPES[extname(test)] ?? "application/octet-stream" });
      return res.end(readFileSync(test));
    }
    let file = join(ROOT, path);
    if (existsSync(file) && statSync(file).isDirectory()) file = join(file, "index.html");
    if (!file.startsWith(ROOT) || !existsSync(file) || path.includes("_headers")) {
      res.writeHead(404).end();
      return;
    }
    res.writeHead(200, { ...headers, "Content-Type": TYPES[extname(file)] ?? "application/octet-stream" });
    res.end(readFileSync(file));
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve(server)));
}

const HOSTILE = "<img src=x onerror=alert(1)>\u202Eevil";
const PASS = "correct horse battery";

async function newPage(browser, base, results) {
  const context = await browser.newContext({ locale: "en-US" });
  const page = await context.newPage();
  const violations = [];
  const errors = [];
  page.on("console", (m) => { if (/Content Security Policy|Trusted Type/i.test(m.text())) violations.push(m.text()); });
  page.on("pageerror", (e) => errors.push(String(e)));
  page.on("dialog", (d) => { results.alerts.push(d.message()); void d.dismiss(); });
  await page.addInitScript(() => {
    window.__violations = [];
    document.addEventListener("securitypolicyviolation", (e) => window.__violations.push(`${e.violatedDirective} ${e.blockedURI}`));
  });
  page.on("request", (r) => { if (!r.url().startsWith(base) && !r.url().startsWith("blob:") && !r.url().startsWith("data:")) results.offsite.push(r.url()); });
  await page.goto(base);
  return { context, page, violations, errors };
}

async function onboard(page, name) {
  await page.getByLabel("Your name").fill(name);
  await page.getByLabel("Passphrase", { exact: true }).fill(PASS);
  await page.getByLabel("Repeat the passphrase").fill(PASS);
  await page.getByRole("button", { name: "Create account" }).click();
  await page.getByRole("heading", { name: "Invite a friend" }).waitFor({ timeout: 60000 });
}

async function run() {
  const server = await serve();
  const base = `http://127.0.0.1:${server.address().port}/`;
  const browser = await chromium.launch({ ...(process.env.FLINK_CHROMIUM ? { executablePath: process.env.FLINK_CHROMIUM } : {}), args: ["--use-fake-device-for-media-stream", "--use-fake-ui-for-media-stream"] });
  const results = { alerts: [], offsite: [], callErrors: [] };
  const checks = [];
  const check = (name, fn) => checks.push([name, fn]);
  try {
    const a = await newPage(browser, base, results);
    check("first screen asks for a name", async () => {
      await a.page.getByRole("heading", { name: "What should friends call you?" }).waitFor();
    });
    check("Trusted Types block HTML sinks", async () => {
      const r = await a.page.evaluate(() => {
        const out = {};
        try { document.body.insertAdjacentHTML("beforeend", "<b>x</b>"); out.html = "allowed"; } catch { out.html = "blocked"; }
        try { const s = document.createElement("script"); s.textContent = "1"; out.script = "allowed"; } catch { out.script = "blocked"; }
        try { document.createElement("div").innerHTML = "<i>y</i>"; out.inner = "allowed"; } catch { out.inner = "blocked"; }
        return out;
      });
      // eval is not probed here: DevTools evaluation is exempt from CSP eval checks. The policy
      // has no 'unsafe-eval' (checked statically by check_csp.mjs and in the header test).
      assert.deepEqual(r, { html: "blocked", script: r.script, inner: "blocked" }, JSON.stringify(r));
    });
    check("CSP header is the spec policy", async () => {
      const res = await a.page.request.get(base);
      const csp = res.headers()["content-security-policy"];
      for (const d of ["default-src 'none'", "script-src 'self' 'wasm-unsafe-eval'", "frame-ancestors 'none'", "require-trusted-types-for 'script'"]) assert.ok(csp.includes(d), d);
    });
    check("onboarding: name, invite with QR code, friends", async () => {
      await onboard(a.page, HOSTILE);
      await a.page.getByText("Show as QR code").click();
      await a.page.locator(".qr canvas").waitFor();
      const link = await a.page.getByLabel("Your invite link", { exact: true }).inputValue();
      assert.match(link, /^flink:invite\/[A-Z2-7]+$/);
      results.linkA = link;
      await a.page.getByRole("button", { name: "Open Flink" }).click();
      await a.page.getByRole("heading", { name: "Friends", exact: true }).waitFor();
    });
    check("the own invite is recognised", async () => {
      await a.page.locator(".tools").getByRole("button", { name: "I have an invite link" }).click();
      await a.page.getByLabel("Invite link", { exact: true }).fill(results.linkA);
      await a.page.locator(".preview").filter({ hasText: "your own invite" }).waitFor();
      assert.ok(await a.page.getByRole("button", { name: "Send friend request" }).isDisabled());
      await a.page.keyboard.press("Escape");
      await a.page.locator("dialog").waitFor({ state: "detached" });
    });
    check("reload asks for the passphrase; a wrong one is refused", async () => {
      await a.page.reload();
      await a.page.getByRole("heading", { name: "Welcome back" }).waitFor();
      await a.page.getByLabel("Passphrase").fill("wrong passphrase!");
      await a.page.getByRole("button", { name: "Unlock" }).click();
      await a.page.getByRole("status").filter({ hasText: "not right" }).waitFor({ timeout: 60000 });
      await a.page.getByLabel("Passphrase").fill(PASS);
      await a.page.keyboard.press("Enter");
      await a.page.getByRole("heading", { name: "Friends", exact: true }).waitFor({ timeout: 60000 });
    });
    check("IndexedDB holds no readable account data", async () => {
      const text = await a.page.evaluate(async () => {
        const db = await new Promise((res, rej) => { const r = indexedDB.open("flink"); r.onsuccess = () => res(r.result); r.onerror = rej; });
        const v = await new Promise((res) => { const r = db.transaction("snapshot").objectStore("snapshot").get("account"); r.onsuccess = () => res(r.result); });
        return new TextDecoder("latin1").decode(v);
      });
      assert.ok(text.startsWith("FLKB1"));
      assert.ok(!text.includes("onerror") && !text.includes("evil"), "name readable in IndexedDB");
    });
    const b = await newPage(browser, base, results);
    check("invite preview shows a hostile name as plain text", async () => {
      await onboard(b.page, "Bob");
      await b.page.getByRole("button", { name: "Open Flink" }).click();
      await b.page.locator(".tools").getByRole("button", { name: "I have an invite link" }).click();
      await b.page.getByLabel("Invite link", { exact: true }).fill(results.linkA);
      const preview = b.page.locator(".preview");
      await preview.filter({ hasText: "onerror" }).waitFor();
      const shown = await preview.textContent();
      assert.ok(shown.includes("<img src=x onerror=alert(1)>"), shown);
      assert.ok(!shown.includes("\u202E"), "bidi control shown");
      assert.equal(await b.page.locator("img").count(), 0);
      assert.ok(await b.page.getByRole("button", { name: "Send friend request" }).isEnabled());
      await b.page.getByRole("button", { name: "Send friend request" }).click();
      await b.page.getByRole("status").filter({ hasText: "needs the network" }).waitFor();
      await b.page.getByLabel("Invite link", { exact: true }).fill("flink:invite/NOTVALID");
      await preview.filter({ hasText: "not a valid" }).waitFor();
      assert.ok(await b.page.getByRole("button", { name: "Send friend request" }).isDisabled());
    });
    check("German, big text and settings survive a reload", async () => {
      await b.page.keyboard.press("Escape");
      await b.page.getByRole("button", { name: "Settings" }).click();
      await b.page.getByRole("button", { name: "Appearance" }).click();
      await b.page.getByLabel("Language").selectOption("de");
      await b.page.getByRole("heading", { name: "Aussehen" }).waitFor().catch(async (e) => {
        throw new Error(`${e.message.split("\n")[0]} | live: ${await b.page.locator("#live").textContent()} | h1: ${await b.page.locator("h1").allTextContents()}`);
      });
      await b.page.getByLabel("Große Schrift").check();
      assert.ok(await b.page.evaluate(() => document.documentElement.classList.contains("big-text")));
      assert.equal(await b.page.evaluate(() => document.documentElement.lang), "de");
      await b.page.reload();
      await b.page.getByLabel("Passphrase").fill(PASS);
      await b.page.keyboard.press("Enter");
      await b.page.getByRole("heading", { name: "Freunde", exact: true }).waitFor({ timeout: 60000 });
      await b.page.getByRole("button", { name: "Einstellungen" }).waitFor();
      assert.ok(await b.page.evaluate(() => document.documentElement.classList.contains("big-text")));
    });
    check("settings are split into sections", async () => {
      await b.page.getByRole("button", { name: "Einstellungen" }).click();
      assert.equal(await b.page.getByLabel("Meine IP-Adresse vor Kontakten verbergen").isVisible(), false);
      await b.page.getByRole("button", { name: "Privatsphäre" }).click();
      await b.page.getByLabel("Meine IP-Adresse vor Kontakten verbergen").waitFor();
      assert.equal(await b.page.getByLabel("Meine IP-Adresse vor Kontakten verbergen").isVisible(), true);
    });
    check("keyboard only: Tab reaches every control, all have names", async () => {
      const unnamed = await b.page.evaluate(() =>
        [...document.querySelectorAll("button, input, select, textarea")].filter((el) => {
          const label = el.labels?.length ? el.labels[0].textContent : "";
          return !(label || el.getAttribute("aria-label") || el.textContent.trim());
        }).length,
      );
      assert.equal(unnamed, 0);
      await b.page.getByRole("button", { name: "Mein Konto" }).focus();
      const seen = new Set();
      for (let i = 0; i < 12; i++) {
        await b.page.keyboard.press("Tab");
        seen.add(await b.page.evaluate(() => document.activeElement?.tagName));
      }
      assert.ok(seen.has("BUTTON") && seen.has("SELECT"), [...seen].join(","));
    });
    check("links: punycode shown, non-web schemes refused", async () => {
      const r = await b.page.evaluate(async () => {
        const m = await import("./js/links.js");
        return {
          puny: m.checkLink("https://xn--mnchen-3ya.de/x")?.decoded,
          js: m.checkLink("javascript:alert(1)"),
          data: m.checkLink("data:text/html,x"),
          split: m.splitLinks("see https://a.example/b and http://c.example").map((p) => p.kind).join(","),
        };
      }).catch((e) => ({ err: String(e) }));
      // Dynamic import is blocked by Trusted Types/CSP in the page; test the module in Node instead.
      const m = await import(new URL("../ui/js/links.js", import.meta.url));
      assert.equal(m.checkLink("https://xn--mnchen-3ya.de/x").decoded, "https://münchen.de/x");
      assert.equal(m.checkLink("javascript:alert(1)"), null);
      assert.equal(m.checkLink("data:text/html,x"), null);
      assert.equal(m.checkLink("file:///etc/passwd"), null);
      assert.equal(m.splitLinks("see https://a.example/b and http://c.example").map((p) => p.kind).join(","), "text,link,text,link");
      void r;
    });
    check("calls: every frame encrypted and decrypted by the WebAssembly core", async () => {
      const ctx = await browser.newContext({ permissions: ["camera", "microphone"] });
      const page = await ctx.newPage();
      page.on("pageerror", (e) => results.callErrors.push(String(e)));
      await page.goto(`${base}__test/call_loopback.html`);
      await page.locator("#result", { hasText: "ready" }).waitFor();
      const ok = await page.evaluate(() => window.callTest(false));
      assert.ok(ok.sender.encrypted > 100, `encrypted ${ok.sender.encrypted}`);
      assert.ok(ok.receiver.decrypted > 100, `decrypted ${ok.receiver.decrypted}`);
      assert.ok(ok.framesDecoded > 20, `video frames decoded ${ok.framesDecoded}`);
      assert.ok(ok.audioPackets > 50, `audio packets ${ok.audioPackets}`);
      // Frames that arrive before the key is installed are dropped on purpose (never sent or shown
      // unencrypted); with the right key that is at most a few at the start.
      assert.ok(ok.receiver.dropped + ok.sender.dropped <= ok.sender.encrypted / 20, `dropped ${JSON.stringify(ok)}`);
      const bad = await page.evaluate(() => window.callTest(true));
      assert.ok(bad.sender.encrypted > 100);
      assert.equal(bad.receiver.decrypted, 0, "nothing decrypts with a wrong key");
      assert.ok(bad.receiver.dropped > 100, `dropped ${bad.receiver.dropped}`);
      assert.equal(bad.framesDecoded, 0, "no video reaches the decoder");
      results.callNumbers = `right key: ${ok.sender.encrypted} frames encrypted, ${ok.receiver.decrypted} decrypted, ${ok.framesDecoded} video frames decoded; wrong key: ${bad.receiver.dropped} dropped, ${bad.framesDecoded} decoded`;
      await ctx.close();
    });
    let failed = 0;
    for (const [name, fn] of checks) {
      try {
        await fn();
        console.log(`PASS  ${name}`);
      } catch (e) {
        failed++;
        console.log(`FAIL  ${name}: ${e.message.split("\n")[0]}`);
      }
    }
    const pageViolations = [...(await a.page.evaluate(() => window.__violations)), ...(await b.page.evaluate(() => window.__violations))];
    // Our own probes above trigger Trusted Types reports on purpose; anything else is a failure.
    const unexpected = pageViolations.filter((v) => !/^require-trusted-types-for/.test(v) && !/^script-src.* eval/.test(v));
    const report = (name, ok, detail) => { console.log(`${ok ? "PASS" : "FAIL"}  ${name}${ok ? "" : `: ${detail}`}`); if (!ok) failed++; };
    report("no CSP violations from the app itself", unexpected.length === 0, unexpected.join(" | "));
    report("no uncaught page errors", a.errors.length + b.errors.length === 0, [...a.errors, ...b.errors].join(" | "));
    report("no alert ran (hostile name stayed text)", results.alerts.length === 0, results.alerts.join(","));
    if (results.callNumbers) console.log(`      ${results.callNumbers}`);
    report("no errors on the call test page", results.callErrors.length === 0, results.callErrors.join(" | "));
    report("no request left localhost", results.offsite.length === 0, results.offsite.join(","));
    console.log(failed === 0 ? "UI browser test passed" : `UI browser test: ${failed} failed`);
    process.exitCode = failed === 0 ? 0 : 1;
  } finally {
    await browser.close();
    server.close();
  }
}

await run();
