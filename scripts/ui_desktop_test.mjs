// Browser test of the desktop interface: Chromium shows target/ui-dist with the stand-in core
// of scripts/test_pages/demo_core.js. Covers the first start, connecting, chats, unread
// marks, drafts, failed messages, groups, dialogs, settings and small windows.
// With --serve it only serves the interface with demo data, to look at it in any browser.
import { createServer } from "node:http";
import { existsSync, readFileSync } from "node:fs";
import { extname, join, normalize } from "node:path";
import { createRequire } from "node:module";
import assert from "node:assert/strict";

const ROOT = "target/ui-dist";
const DEMO = "scripts/test_pages/demo_core.js";
const TYPES = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".json": "application/json" };
const serveOnly = process.argv.includes("--serve");

const server = createServer((req, res) => {
  const path = normalize(decodeURIComponent(new URL(req.url, "http://x").pathname));
  const file = path === "/demo_core.js" ? DEMO : join(ROOT, path === "/" ? "index.html" : path);
  if ((file !== DEMO && !file.startsWith(ROOT)) || !existsSync(file)) return res.writeHead(404).end();
  let body = readFileSync(file);
  if (serveOnly && path === "/") body = body.toString().replace('<script type="module"', '<script src="demo_core.js"></script>\n<script type="module"');
  res.writeHead(200, { "Content-Type": TYPES[extname(file)] ?? "application/octet-stream" });
  res.end(body);
});
await new Promise((done) => server.listen(serveOnly ? 4173 : 0, "127.0.0.1", done));
const base = `http://127.0.0.1:${server.address().port}/`;

if (serveOnly) {
  console.log(`Flink with demo data: ${base}`);
} else {
  await test();
}

async function test() {
  const { chromium } = createRequire(import.meta.url)("playwright");
  const browser = await chromium.launch(process.env.FLINK_CHROMIUM ? { executablePath: process.env.FLINK_CHROMIUM } : {});
  const errors = [];
  let failed = 0;
  const open = async (start, width = 1180, height = 760) => {
    const context = await browser.newContext({ locale: "en-US", viewport: { width, height } });
    const page = await context.newPage();
    page.setDefaultTimeout(8000);
    page.on("pageerror", (e) => errors.push(String(e)));
    page.on("console", (m) => {
      if (/Refused|Trusted Type|violates/i.test(m.text())) errors.push(m.text());
    });
    page.on("request", (r) => {
      if (!r.url().startsWith(base) && !/^(blob|data):/.test(r.url())) errors.push(`request to ${r.url()}`);
    });
    await page.addInitScript(`window.demoStart = "${start}"`);
    await page.addInitScript({ path: DEMO });
    await page.goto(base);
    await page.locator("h1").first().waitFor();
    return page;
  };
  const check = async (name, start, fn, ...size) => {
    const page = await open(start, ...size);
    try {
      await fn(page);
      console.log(`PASS  ${name}`);
    } catch (e) {
      failed++;
      console.log(`FAIL  ${name}: ${e.message.split("\n").slice(0, 8).join(" ")}`);
    }
    await page.context().close();
  };
  const chat = (page, name) => page.locator(".sidebar li .row").filter({ has: page.locator(".name", { hasText: name }) });
  const receive = (page, from, text) =>
    page.evaluate(
      ([who, body]) => {
        const { state, ids, msg } = window.demo;
        state.history[ids[who]].push(msg(ids[who], body, 0));
        state.unread[ids[who]] = (state.unread[ids[who]] ?? 0) + 1;
        state.events.push({ kind: "message", chat: ids[who] });
      },
      [from, text],
    );

  await check("first start: name, host, invite, friends", "new", async (page) => {
    await page.getByLabel("Your name").fill("Sam");
    await page.keyboard.press("Enter");
    await page.getByRole("button", { name: /I am the first one/ }).click();
    await page.getByRole("button", { name: "Start hosting" }).click();
    await page.getByRole("heading", { name: "Invite a friend" }).waitFor();
    assert.match(await page.getByLabel("Your invite link").inputValue(), /^flink:invite\//);
    await page.getByRole("button", { name: "Open Flink" }).click();
    await page.getByRole("heading", { name: "Bring in your first friend" }).waitFor();
    await page.locator(".account", { hasText: "Connected" }).waitFor();
  });
  await check("first start with an invite: shows who and which servers", "new", async (page) => {
    await page.getByLabel("Your name").fill("Sam");
    await page.getByRole("button", { name: "Create account" }).click();
    await page.getByRole("button", { name: /I have a server/ }).click();
    await page.getByRole("button", { name: "Choose something else" }).click();
    await page.getByRole("button", { name: /A friend invited me/ }).click();
    await page.getByLabel("Invite link", { exact: true }).fill("nonsense");
    await page.locator(".problem", { hasText: "not a valid" }).waitFor();
    await page.getByLabel("Invite link", { exact: true }).fill("flink:invite/ABC");
    await page.locator(".preview .name", { hasText: "<b>Ada</b> Lang" }).waitFor();
    const send = await page.getByRole("button", { name: "Send friend request" }).boundingBox();
    assert.ok(send && send.y + send.height < 760, "the button is in view without scrolling");
    await page.getByText("Connects through your friend's server").click();
    await page.locator(".preview .address", { hasText: "192.0.2.10" }).waitFor();
    await page.getByRole("button", { name: "Send friend request" }).click();
    await chat(page, "Ada").waitFor();
    await chat(page, "Ada").click();
    await page.locator(".callout", { hasText: "as soon as they accept" }).waitFor();
    assert.equal(await page.locator(".composer").count(), 0, "no writing before they accept");
  });
  await check("skipping the connection leaves a visible way back", "new", async (page) => {
    await page.getByLabel("Your name").fill("Sam");
    await page.getByRole("button", { name: "Create account" }).click();
    await page.getByRole("button", { name: "Skip for now" }).click();
    await page.getByRole("button", { name: "Set up the connection" }).click();
    await page.getByLabel("Server address").fill("example.org");
    await page.getByRole("button", { name: "Connect", exact: true }).click();
    await page.getByRole("status").filter({ hasText: "not a valid address" }).waitFor();
    await page.getByLabel("Server address").fill("/dns/chat.example.org/tcp/4001/p2p/x");
    await page.getByRole("button", { name: "Connect", exact: true }).click();
    await page.locator(".servers li").waitFor();
  });
  await check("unlock: wrong and right passphrase", "locked", async (page) => {
    await page.getByLabel("Passphrase").fill("wrong");
    await page.keyboard.press("Enter");
    await page.getByRole("status").filter({ hasText: "not right" }).waitFor();
    await page.getByLabel("Passphrase").fill("correct horse");
    await page.keyboard.press("Enter");
    await page.getByRole("heading", { name: "Friends", exact: true }).waitFor();
  });
  await check("writing: Enter sends, Shift+Enter breaks the line, a draft survives new messages", "chats", async (page) => {
    await chat(page, "Mira").click();
    const input = page.getByLabel("Message Mira Albrecht");
    await input.pressSequentially("alpha");
    await page.keyboard.press("Shift+Enter");
    await page.keyboard.type("beta");
    await page.keyboard.press("Enter");
    await page.locator(".message .text", { hasText: "alpha" }).waitFor();
    assert.equal(await page.locator(".message .text", { hasText: "alpha" }).last().textContent(), "alpha\nbeta");
    assert.equal(await input.inputValue(), "");
    await input.pressSequentially("half a sentence");
    await receive(page, "MIRA", "<img src=x onerror=alert(1)>");
    await page.locator(".message .text", { hasText: "<img src=x" }).waitFor();
    assert.equal(await input.inputValue(), "half a sentence");
    assert.ok(await input.evaluate((el) => el === document.activeElement), "focus stays in the composer");
    assert.equal(await page.locator(".messages img").count(), 0);
  });
  await check("unread marks appear and go away", "chats", async (page) => {
    await chat(page, "Climbing").locator(".badge", { hasText: "2" }).waitFor();
    await receive(page, "JONAS", "ping");
    await chat(page, "Jonas").locator(".badge", { hasText: "1" }).waitFor();
    await chat(page, "Jonas").click();
    await chat(page, "Jonas").locator(".badge").waitFor({ state: "detached" });
    assert.doesNotMatch(await chat(page, "Jonas").textContent(), /ping/, "no message text in the list by default");
    await receive(page, "MIRA", "secret");
    await chat(page, "Mira").getByText("New message").waitFor();
    await page.getByRole("button", { name: "Settings" }).click();
    await page.getByRole("button", { name: "Privacy" }).click();
    await page.getByLabel("Show messages in the chat list").check();
    await page.keyboard.press("Escape");
    await chat(page, "Mira").getByText("secret").waitFor();
  });
  await check("a message that was not delivered says so", "chats", async (page) => {
    await chat(page, "Mira").click();
    await page.evaluate(() => (window.demo.state.failNext = "send_text"));
    await page.getByLabel("Message Mira Albrecht").fill("lost");
    await page.keyboard.press("Enter");
    await page.locator(".message.failed", { hasText: "Not delivered" }).waitFor();
    await page.getByRole("status").filter({ hasText: "not connected right now" }).waitFor();
  });
  await check("waiting messages are marked; long chats open in parts", "chats", async (page) => {
    await page.evaluate(() => {
      const { state, ids, msg } = window.demo;
      state.history[ids.JONAS] = Array.from({ length: 250 }, (_x, i) => msg(ids.JONAS, `line ${i}.`, 9000 - i));
      state.history[ids.JONAS].push(msg(ids.ME, "on its way", 0, { waiting: true }));
    });
    await chat(page, "Jonas").click();
    await page.locator(".message", { hasText: "Waiting for a connection" }).waitFor();
    assert.equal(await page.getByText("line 100.", { exact: true }).count(), 0);
    await page.getByRole("button", { name: "Show older messages" }).click();
    await page.getByText("line 0.", { exact: true }).waitFor({ state: "attached" });
    assert.equal(await page.getByRole("button", { name: "Show older messages" }).count(), 0);
  });
  await check("app lock: set, emergency code, lock now, remove", "chats", async (page) => {
    await page.getByRole("button", { name: "Settings" }).click();
    await page.getByRole("button", { name: "App lock" }).click();
    await page.getByLabel("New password", { exact: true }).fill("short");
    await page.getByLabel("Repeat the new password").fill("short");
    await page.getByRole("button", { name: "Set password" }).click();
    await page.getByRole("status").filter({ hasText: "8" }).waitFor();
    await page.getByLabel("New password", { exact: true }).fill("open sesame");
    await page.getByLabel("Repeat the new password").fill("open sesame");
    await page.getByRole("button", { name: "Set password" }).click();
    await page.getByText("Set or remove the code").click();
    const card = page.locator(".card", { has: page.getByRole("heading", { name: "Emergency code" }) });
    await card.getByLabel("Your current password").fill("open sesame");
    await card.getByLabel("Emergency code", { exact: true }).fill("let me in");
    await card.getByLabel("Repeat the emergency code").fill("let me in");
    await card.getByRole("button", { name: "Set code" }).click();
    await page.locator("dialog").getByRole("button", { name: "Set code" }).click();
    await page.getByRole("status").filter({ hasText: "works from now on" }).waitFor();
    await page.locator(".card").getByRole("button", { name: "Lock now" }).click();
    await page.getByLabel("Passphrase").waitFor();
    assert.doesNotMatch(await page.locator("body").innerText(), /Mira|Jonas|Climbing/);
    await page.getByLabel("Passphrase").fill("open sesame");
    await page.keyboard.press("Enter");
    await page.getByRole("heading", { name: "Friends", exact: true }).waitFor();
    await page.locator(".account").getByRole("button", { name: "Lock now" }).waitFor();
  });
  await check("the app locks itself when nobody is there", "chats", async (page) => {
    await page.evaluate(() => (window.demo.state.password = "open sesame"));
    await page.getByRole("button", { name: "Settings" }).click();
    await page.getByRole("button", { name: "App lock" }).click();
    await page.getByLabel("New password", { exact: true }).waitFor({ state: "attached" });
    await page.evaluate(() => (window.demo.state.password = ""));
    await page.getByLabel("New password", { exact: true }).fill("open sesame");
    await page.getByLabel("Repeat the new password").fill("open sesame");
    await page.getByRole("button", { name: "Set password" }).click();
    await page.getByLabel("Lock by itself").selectOption("1");
    await page.waitForFunction(() => window.demo.state.settings.auto_lock === "1");
    await page.evaluate(() => {
      const real = Date.now.bind(Date);
      Date.now = () => real() + 61000;
    });
    await page.getByLabel("Passphrase").waitFor();
  });
  await check("who can write to me: requests, new link, blocking and back", "chats", async (page) => {
    await page.getByRole("button", { name: "Settings" }).click();
    await page.getByRole("button", { name: "Privacy" }).click();
    await page.getByLabel("Allow friend requests").uncheck();
    await page.waitForFunction(() => window.demo.state.settings.requests === "0");
    await page.getByRole("button", { name: "New link" }).click();
    await page.locator("dialog").getByRole("button", { name: "New link" }).click();
    await page.waitForFunction(() => window.demo.state.calls.includes("reset_invite"));
    await page.getByText("You have not blocked anybody").waitFor();
    await page.evaluate(() => {
      const { state, ids } = window.demo;
      state.contacts.find((c) => c.id === ids.JONAS).state = "blocked";
      state.events.push({ kind: "contact_ready", id: ids.JONAS });
    });
    await page.keyboard.press("Escape");
    await chat(page, "Jonas").waitFor({ state: "detached" });
    await page.getByRole("button", { name: "Settings" }).click();
    await page.getByRole("button", { name: "Privacy" }).click();
    await page.getByRole("button", { name: "Unblock" }).click();
    await page.getByText("You have not blocked anybody").waitFor();
  });
  await check("updates: found, loaded, installed", "chats", async (page) => {
    await page.evaluate(() => {
      const { state } = window.demo;
      Object.assign(state.update, { latest: "0.2.0", phase: "available", critical: true, signers: [1, 2, 5, 7, 9], sha256: "cd".repeat(32) });
    });
    await page.getByRole("button", { name: "Settings" }).click();
    await page.getByRole("button", { name: "Updates" }).click();
    await page.getByText("closes a security hole").first().waitFor();
    await page.getByRole("button", { name: "Download" }).click();
    await page.getByRole("button", { name: "Update and restart" }).waitFor();
    await page.getByText("How do I know it is real?").click();
    await page.getByText("key holders 1, 2, 5, 7, 9").waitFor();
    await page.evaluate(() => window.demo.state.events.push({ kind: "update" }));
    await page.keyboard.press("Escape");
    await page.getByRole("button", { name: "Update to 0.2.0" }).click();
    await page.getByRole("button", { name: "Update and restart" }).click();
    await page.waitForFunction(() => window.demo.state.calls.includes("update_install"));
  });
  await check("key holder: key, draft, signature", "chats", async (page) => {
    await page.getByRole("button", { name: "Settings" }).click();
    await page.getByRole("button", { name: "Updates" }).click();
    await page.getByText("For key holders").click();
    await page.getByRole("button", { name: "Create a key" }).click();
    await page.getByLabel("Passphrase of the key").fill("a long passphrase");
    await page.getByLabel("Repeat the passphrase").fill("a long passphrase");
    await page.locator("dialog").getByRole("button", { name: "Create a key" }).click();
    await page.getByText("not in this build of Flink").waitFor();
    await page.getByLabel("Version", { exact: true }).fill("0.2.0");
    await page.locator(".release li", { hasText: "AppImage" }).locator("input[type=file]").setInputFiles({ name: "Flink.AppImage", mimeType: "application/octet-stream", buffer: Buffer.alloc(5 * 1024 * 1024, 1) });
    await page.getByRole("button", { name: "Prepare update" }).click();
    await page.getByText("No signatures yet").waitFor();
    assert.equal(await page.evaluate(() => window.demo.state.calls.filter((c) => c === "release_file").length), 2, "sent in parts");
    assert.equal(await page.getByRole("button", { name: "Publish", exact: true }).count(), 0);
  });
  await check("key holder: a draft from a chat gets the fifth signature and is published", "chats", async (page) => {
    await page.evaluate(() => {
      const { state, ids, msg } = window.demo;
      Object.assign(state.release, { publicKey: "{}", keyNumber: 3 });
      state.history[ids.MIRA].push(msg(ids.MIRA, "", 0, { file: { name: "Flink-0.2.0.flink-update", size: 9000, mime: "application/octet-stream" } }));
    });
    await chat(page, "Mira").click();
    await page.getByRole("button", { name: "Review update" }).click();
    await page.getByText("4 of 5 signatures (keys 1, 5, 7, 8)").waitFor();
    await page.getByRole("button", { name: "Sign", exact: true }).click();
    await page.getByLabel("Passphrase of the key").fill("a long passphrase");
    await page.locator("dialog").getByRole("button", { name: "Sign", exact: true }).click();
    await page.getByText("5 of 5 signatures").waitFor();
    await page.getByRole("button", { name: "Publish", exact: true }).click();
    await page.locator("dialog").getByRole("button", { name: "Publish", exact: true }).click();
    await page.getByLabel("Version", { exact: true }).waitFor();
  });
  await check("key holder: new keys are made, collected, signed and put in use", "chats", async (page) => {
    await page.evaluate(() => {
      const { state, ids, msg } = window.demo;
      Object.assign(state.release, { publicKey: "{}", keyNumber: 3 });
      state.history[ids.MIRA].push(msg(ids.MIRA, "", 0, { file: { name: "Flink-0.flink-keys", size: 9000, mime: "application/octet-stream" } }));
    });
    await page.getByRole("button", { name: "Settings" }).click();
    await page.getByRole("button", { name: "Updates" }).click();
    await page.getByText("For key holders").click();
    await page.getByRole("button", { name: "Make my new key" }).click();
    const dialog = page.locator("dialog");
    await dialog.getByLabel("Passphrase of your current key").fill("a long passphrase");
    await dialog.getByLabel("Passphrase for the new key").fill("another passphrase");
    await dialog.getByLabel("Repeat the passphrase").fill("another passphrase");
    await dialog.getByRole("button", { name: "Make my new key" }).click();
    await page.getByText("Key 3 (yours)").waitFor();
    await page.keyboard.press("Escape");
    await chat(page, "Mira").click();
    await page.getByRole("button", { name: "Review new keys" }).click();
    await page.getByText("9 of 9 new keys").waitFor();
    await page.getByText("ask this person before you sign").waitFor();
    await page.screenshot({ path: process.env.FLINK_SHOT_KEYS || "/dev/null", type: "png", fullPage: true });
    await page.getByRole("button", { name: "Sign the new keys" }).click();
    await dialog.getByText("No old key vouches for the new key 9").waitFor();
    await dialog.getByLabel("Passphrase of the key").fill("a long passphrase");
    await dialog.getByRole("button", { name: "Sign the new keys" }).click();
    await page.getByText("5 of 5 signatures").waitFor();
    await page.getByRole("button", { name: "Replace the keys now" }).click();
    await dialog.getByRole("button", { name: "Replace the keys now" }).click();
    await page.getByText("The keys have been in use since").waitFor();
  });
  await check("files: picture on request, attach, photo notice", "chats", async (page) => {
    await chat(page, "Mira").click();
    assert.equal(await page.evaluate(() => window.demo.state.calls.includes("download_file")), false);
    await page.getByRole("button", { name: "Show picture" }).click();
    await page.locator(".file img").waitFor();
    await receive(page, "MIRA", "still there?");
    await page.locator(".message .text", { hasText: "still there?" }).waitFor();
    assert.equal(await page.locator(".file img").count(), 1, "the picture survives an update");
    await page.locator("input[type=file]").setInputFiles({ name: "me.png", mimeType: "image/png", buffer: Buffer.from("x") });
    await page.getByRole("button", { name: "Send photo" }).click();
    await page.locator(".file .name", { hasText: "me.png" }).waitFor();
  });
  await check("a dropped file asks first and never replaces the app", "chats", async (page) => {
    const drop = (name) =>
      page.evaluate((n) => {
        const data = new DataTransfer();
        data.items.add(new File(["x"], n, { type: "text/plain" }));
        return !document.body.dispatchEvent(new DragEvent("drop", { dataTransfer: data, bubbles: true, cancelable: true }));
      }, name);
    assert.equal(await drop("nowhere.txt"), true, "handled without an open chat");
    await chat(page, "Mira").click();
    await page.getByLabel("Message Mira Albrecht").waitFor();
    await drop("no.txt");
    await page.locator("dialog").getByRole("button", { name: "Cancel" }).click();
    await drop("notes.txt");
    await page.locator("dialog").getByRole("button", { name: "Send" }).click();
    await page.locator(".file .name", { hasText: "notes.txt" }).waitFor();
    assert.equal(await page.locator(".file .name", { hasText: "no.txt" }).count(), 0);
  });
  await check("links ask first; emoji goes into the text", "chats", async (page) => {
    await chat(page, "Mira").click();
    await page.getByRole("button", { name: "https://example.org/map" }).click();
    await page.locator("dialog .address", { hasText: "https://example.org/map" }).waitFor();
    await page.keyboard.press("Escape");
    await page.getByRole("button", { name: "Emoji" }).click();
    await page.getByRole("button", { name: "🎉" }).click();
    assert.equal(await page.getByLabel("Message Mira Albrecht").inputValue(), "🎉");
  });
  await check("groups: members, names, a new group", "chats", async (page) => {
    await page.locator(".rail").getByRole("button", { name: "Climbing crew" }).click();
    await page.locator(".members li", { hasText: "(you)" }).filter({ hasText: "Admin" }).waitFor();
    assert.equal(await page.locator(".members li").count(), 4);
    await page.locator(".rail").getByRole("button", { name: "New group" }).click();
    await page.getByLabel("Group name").fill("Book club");
    await page.locator("dialog").getByText("Jonas").click();
    await page.getByRole("button", { name: "Create group" }).click();
    await page.getByRole("heading", { name: "Book club", level: 1 }).waitFor();
  });
  await check("requests: accept opens the chat; safety code", "chats", async (page) => {
    await page.getByRole("button", { name: "Accept" }).click();
    await page.getByRole("heading", { name: "Noor", level: 1 }).waitFor();
    await page.getByRole("button", { name: "Compare safety code" }).click();
    await page.locator(".safety-code").waitFor();
    assert.equal(await page.locator(".safety-code span").count(), 12);
    await page.getByRole("button", { name: "The codes match" }).click();
    await page.locator(".chat-panel", { hasText: "Safety code checked" }).waitFor();
  });
  await check("search with Ctrl+K", "chats", async (page) => {
    await page.keyboard.press("Control+k");
    await page.keyboard.type("jon");
    await chat(page, "Mira").waitFor({ state: "detached" });
    await page.keyboard.press("Enter");
    await page.getByRole("heading", { name: "Jonas", level: 1 }).waitFor();
  });
  await check("settings: theme, language, hosting, recovery code", "chats", async (page) => {
    await page.getByRole("button", { name: "Settings" }).click();
    await page.getByRole("button", { name: "Show recovery code" }).click();
    await page.locator(".recovery", { hasText: "ABCDE" }).waitFor();
    await page.getByRole("button", { name: "Connection" }).click();
    await page.getByRole("button", { name: "Start hosting" }).click();
    await page.getByRole("button", { name: "Stop hosting" }).waitFor();
    await page.getByText("Friends outside your home").click();
    await page.getByLabel("Public address").fill("chat.example.org");
    await page.getByRole("button", { name: "Save" }).click();
    await page.waitForFunction(() => window.demo.state.network.publicHost === "chat.example.org");
    await page.getByRole("button", { name: "Appearance" }).click();
    await page.getByLabel("Theme").selectOption("light");
    await page.waitForFunction(() => document.documentElement.classList.contains("theme-light"));
    await page.getByLabel("Language").selectOption("de");
    await page.getByRole("heading", { name: "Aussehen" }).waitFor();
    await page.keyboard.press("Escape");
    await page.getByRole("heading", { name: "Freunde", exact: true }).waitFor();
  });
  await check(
    "small window: list and chat take turns, nothing sticks out",
    "chats",
    async (page) => {
      const fits = () => page.evaluate(() => document.documentElement.scrollWidth <= innerWidth);
      await page.getByRole("button", { name: "Back" }).click();
      await chat(page, "Mira").click();
      await page.getByLabel("Message Mira Albrecht").waitFor();
      assert.ok(await fits());
      assert.equal(await page.locator(".sidebar").isVisible(), false);
      await page.getByRole("button", { name: "Back" }).click();
      assert.ok(await page.locator(".sidebar").isVisible());
      assert.ok(await fits());
    },
    360,
    640,
  );
  await check("every control has a name", "chats", async (page) => {
    await chat(page, "Mira").click();
    await page.locator(".composer").waitFor();
    const unnamed = await page.evaluate(() => [...document.querySelectorAll("button, input:not([aria-hidden]), select, textarea")].filter((el) => !(el.labels?.length || el.getAttribute("aria-label") || el.textContent.trim())).map((el) => el.outerHTML));
    assert.deepEqual(unnamed, []);
  });
  if (errors.length) {
    failed++;
    console.log(`FAIL  no page errors, policy violations or outside requests: ${errors.join(" | ")}`);
  } else console.log("PASS  no page errors, policy violations or outside requests");
  console.log(failed === 0 ? "UI desktop test passed" : `UI desktop test: ${failed} failed`);
  process.exitCode = failed === 0 ? 0 : 1;
  await browser.close();
  server.close();
}
