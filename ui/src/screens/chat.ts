// One conversation. Peer text is shown with textContent only; links are text that opens a
// confirmation first; files are downloaded only on request; executables need a warning.
// The screen keeps its elements between updates, so a half-typed message is never lost.
import { ask, autofocus, avatar, busy, button, iconButton, type App, type Screen } from "../app.js";
import type { Contact, SavedFile, StoredMessage } from "../core_api.js";
import { safetyDialog } from "../dialogs.js";
import { base64ToBytes, bytesToBase64, cleanText, h, icon } from "../dom.js";
import { lang, t } from "../i18n.js";
import { checkLink, splitLinks } from "../links.js";
import { openReleasePanel } from "../release.js";
import { mainHeader } from "../shell.js";
import { callScreen, callsSupported } from "./call.js";
import { blockPerson, friendsScreen } from "./friends.js";
import { settingsScreen } from "./settings.js";

// Larger files would pass through IPC in one piece (OQ-026).
const MAX_SEND_BYTES = 100 * 1024 * 1024;
const MAX_TEXT = 4000;
const IMAGE_TYPES = ["image/png", "image/jpeg", "image/webp", "image/gif"];
// Messages by one person within this time stand under one name.
const GROUP_SECONDS = 5 * 60;
// Only the messages on the page are decrypted; older ones on request.
const PAGE = 100;
const DRAFT_END = ".flink-update";
const KEYS_END = ".flink-keys";
const EMOJI = [..."😀😁😂🤣😊😍😘😎🤔😅😉🙃😴😢😭😡🥳🤯😱🙈👍👎👋🙏👏💪🤝✌️💜💔🔥✨🎉🎂☕🍕🚀✅❌❓"].filter((c) => c !== "\uFE0F");

async function openLink(app: App, raw: string): Promise<void> {
  const link = checkLink(raw);
  if (!link) return app.say(t("link.refused"));
  const body: (string | HTMLElement)[] = [t("link.text"), h("p", { attrs: { class: "address" } }, link.raw)];
  if (link.decoded !== link.raw) body.push(t("link.decoded"), h("p", { attrs: { class: "address" } }, link.decoded));
  const choice = await ask(t("link.title"), body, [
    { label: t("action.cancel"), value: "no" },
    { label: t("action.open"), value: "yes", primary: true },
  ]);
  if (choice !== "yes") return;
  if (app.status.platform === "web") {
    // The browser opens it in a new tab with no opener and no referrer.
    window.open(link.href, "_blank", "noopener,noreferrer");
    return;
  }
  try {
    await app.core.call("open_link", { url: link.href });
  } catch (e) {
    app.fail(e);
  }
}

// Whether a sent message reached the other side: only the recipient's device can confirm that.
function arrival(app: App, m: StoredMessage, group: string | null): string {
  if (!m.delivered) return `✓ ${t("chat.sent")}`;
  const others = group ? (app.data.groups.find((g) => g.id === group)?.members.length ?? 1) - 1 : 1;
  return `✓✓ ${m.arrived < others ? t("chat.delivered_some", { n: m.arrived, all: others }) : t("chat.delivered")}`;
}

function messageText(app: App, s: string): HTMLElement {
  const p = h("p", { attrs: { class: "text", dir: "auto" } });
  for (const piece of splitLinks(cleanText(s))) {
    if (piece.kind === "text") p.append(piece.value);
    else p.append(h("button", { attrs: { type: "button", class: "link" }, on: { click: () => void openLink(app, piece.value) } }, piece.value));
  }
  return p;
}

function formatSize(n: number): string {
  const units = ["B", "KB", "MB", "GB"];
  let v = n;
  let u = 0;
  while (v >= 1024 && u < units.length - 1) {
    v /= 1024;
    u++;
  }
  return `${v.toFixed(u === 0 ? 0 : 1)} ${units[u]}`;
}

function fileBlock(app: App, chat: string, m: StoredMessage): HTMLElement {
  const file = m.file;
  if (!file) return h("span", null);
  const name = cleanText(file.name);
  const tools = h("div", { attrs: { class: "file-tools" } });
  const box = h(
    "div",
    { attrs: { class: "file" } },
    h("div", { attrs: { class: "file-info" } }, icon("file"), h("div", { attrs: { class: "row-text" } }, h("span", { attrs: { class: "name" } }, name), h("span", { attrs: { class: "row-sub" } }, formatSize(file.size)))),
    tools,
  );
  if (m.outgoing) return box;
  let saved: SavedFile | null = null;
  const download = async (): Promise<SavedFile> => {
    if (saved) return saved;
    app.say(t("file.downloading", { name }));
    saved = await app.core.call("download_file", { chat, message: m.id });
    app.say(t("file.saved", { name: saved.name }));
    return saved;
  };
  const open = async (risky: boolean): Promise<void> => {
    if (risky) {
      const choice = await ask(t("file.risky_title"), [t("file.risky_text", { name })], [
        { label: t("action.cancel"), value: "no", primary: true },
        { label: t("action.open_anyway"), value: "yes" },
      ]);
      if (choice !== "yes") return;
    }
    try {
      await app.core.call("open_file", { chat, message: m.id });
    } catch (e) {
      app.fail(e);
    }
  };
  const showPicture = async (): Promise<void> => {
    const p = await app.core.call("file_preview", { chat, message: m.id });
    if (!IMAGE_TYPES.includes(p.mime)) return app.say(t("file.no_preview"));
    const url = URL.createObjectURL(new Blob([base64ToBytes(p.data)], { type: p.mime }));
    const img = h("img", { attrs: { alt: t("file.preview_alt", { name }) } });
    img.addEventListener("load", () => URL.revokeObjectURL(url), { once: true });
    img.src = url;
    box.append(img);
  };
  const keys = file.name.endsWith(KEYS_END);
  if (keys || file.name.endsWith(DRAFT_END)) {
    // An update or new keys that wait for signatures: for key holders.
    const review: HTMLButtonElement = button(t(keys ? "keys.review" : "release.review"), "secondary", () => {
      void busy(review, async () => {
        try {
          await download();
          await app.core.call(keys ? "release_keys_import" : "release_import", { chat, message: m.id });
          openReleasePanel();
          app.show(settingsScreen("updates"));
        } catch (e) {
          app.fail(e);
        }
      });
    });
    tools.append(review);
    return box;
  }
  // Nothing is fetched until the person asks; a picture is then shown at once.
  const picture = IMAGE_TYPES.includes(file.mime);
  const get: HTMLButtonElement = button(picture ? t("action.preview") : t("action.download"), "secondary", () => {
    void (async () => {
      get.disabled = true;
      try {
        const s = await download();
        get.replaceWith(button(t("action.open"), "secondary", () => void open(s.risky)));
        if (s.image) await showPicture();
      } catch (e) {
        get.disabled = false;
        app.fail(e);
      }
    })();
  });
  tools.append(get);
  return box;
}

interface Draft {
  text: string;
}

export function chatScreen(id: string, name: string, group: boolean): Screen {
  let view: HTMLElement | null = null;
  let shown = "";
  let latest = 0;
  let known = new Set<string>();
  let limit = PAGE;
  const drafts: Draft[] = [];
  const failed = new Set<string>();
  // File blocks keep their state (downloaded, picture shown) between updates.
  const files = new Map<string, HTMLElement>();
  const list = h("ol", { attrs: { class: "messages", "aria-live": "polite" } });
  // With covered messages: the one that was tapped last.
  let uncovered = "";
  list.addEventListener("click", (ev) => {
    const row = ev.target instanceof Element ? ev.target.closest<HTMLElement>(".message") : null;
    uncovered = row?.dataset["id"] ?? "";
    for (const el of list.querySelectorAll(".message.shown")) el.classList.remove("shown");
    if (uncovered) row?.classList.add("shown");
  });
  const scroller = h("div", { attrs: { class: "chat-scroll" } }, list);
  const head = h("div", { attrs: { class: "chat-head" } });
  const foot = h("div", { attrs: { class: "chat-foot" } });
  const panel = h("aside", { attrs: { class: "chat-panel" } });

  const contactOf = (app: App): Contact | undefined => (group ? undefined : app.data.contacts.find((c) => c.id === id));

  function nameOf(app: App, account: string): string {
    if (account === app.data.profile.accountId) return app.data.profile.name;
    return app.data.contacts.find((c) => c.id === account)?.name ?? t("group.unknown", { id: account.slice(0, 6) });
  }

  function intro(): HTMLElement {
    return h("li", { attrs: { class: "chat-start" } }, avatar(name, id, "large"), h("h2", null, name), h("p", { attrs: { class: "hint" } }, t(group ? "chat.start_group" : "chat.start", { name })));
  }

  function older(app: App): HTMLElement {
    const more: HTMLButtonElement = button(t("chat.older"), "secondary", () => {
      limit += PAGE * 2;
      const below = scroller.scrollHeight - scroller.scrollTop;
      void busy(more, async () => {
        await update(app);
        // Keep the place: the new messages appear above it.
        scroller.scrollTop = scroller.scrollHeight - below;
      });
    });
    return h("li", { attrs: { class: "older" } }, more);
  }

  function drawMessages(app: App, messages: StoredMessage[]): void {
    const me = app.data.profile;
    const clock = new Intl.DateTimeFormat(lang(), { timeStyle: "short" });
    const day = new Intl.DateTimeFormat(lang(), { dateStyle: "full" });
    const full = new Intl.DateTimeFormat(lang(), { dateStyle: "long", timeStyle: "short" });
    const atEnd = scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight < 80;
    const rows: HTMLElement[] = [messages.length < limit ? intro() : older(app)];
    let lastDay = "";
    let lastAuthor = "";
    let lastTime = 0;
    const line = (author: string, at: number, content: (HTMLElement | null)[], note: HTMLElement | null, extra: string): HTMLElement => {
      const date = new Date(at * 1000);
      const today = day.format(date);
      if (today !== lastDay) {
        rows.push(h("li", { attrs: { class: "day" } }, h("span", null, today)));
        lastDay = today;
        lastAuthor = "";
      }
      const joined = author === lastAuthor && at - lastTime < GROUP_SECONDS;
      lastAuthor = author;
      lastTime = at;
      const who = nameOf(app, author);
      const time = h("span", { attrs: { class: "time", title: full.format(date) } }, clock.format(date));
      return h(
        "li",
        { attrs: { class: `message${joined ? " joined" : ""}${author === me.accountId ? " out" : " in"}${extra}` } },
        joined ? time : avatar(who, author),
        h("div", { attrs: { class: "message-body" } }, joined ? null : h("p", { attrs: { class: "author" } }, h("strong", null, who), time), ...content, note),
      );
    };
    for (const m of messages) {
      // In a 1:1 chat the sender field is empty: it is the other person.
      const author = m.outgoing ? me.accountId : group ? m.sender : id;
      let file: HTMLElement | null = null;
      if (m.file) {
        file = files.get(m.id) ?? fileBlock(app, id, m);
        files.set(m.id, file);
      }
      const bad = failed.has(m.id) || m.failed;
      const note = bad ? h("p", { attrs: { class: "problem" } }, t("chat.not_delivered")) : m.waiting ? h("p", { attrs: { class: "delivered" } }, t("chat.queued")) : m.outgoing ? h("p", { attrs: { class: "delivered" } }, arrival(app, m, group ? id : null)) : null;
      const row = line(author, m.sentAt, [m.text ? messageText(app, m.text) : null, file], note, (bad ? " failed" : "") + (m.id === uncovered ? " shown" : ""));
      row.dataset["id"] = m.id;
      rows.push(row);
    }
    for (const d of drafts) rows.push(line(me.accountId, Math.floor(Date.now() / 1000), [messageText(app, d.text)], h("p", { attrs: { class: "delivered" } }, t("chat.sending")), " sending"));
    list.setAttribute("aria-label", t("chat.messages"));
    list.replaceChildren(...rows);
    if (atEnd || drafts.length > 0) scroller.scrollTop = scroller.scrollHeight;
  }

  async function update(app: App): Promise<void> {
    const mine = ++latest;
    const messages = await app.core.call("history", { id, limit });
    if (mine !== latest) return;
    known = new Set(messages.map((m) => m.id));
    drawMessages(app, messages);
    const summary = app.data.chats.get(id);
    if (summary && summary.unread > 0 && document.hasFocus()) {
      await app.core.call("mark_read", { id });
      summary.unread = 0;
      app.updateShell();
    }
  }

  async function send(app: App, input: HTMLTextAreaElement): Promise<void> {
    const text = input.value.trim();
    if (!text) return;
    const draft = { text };
    drafts.push(draft);
    input.value = "";
    input.dispatchEvent(new Event("input"));
    const before = known;
    await update(app);
    try {
      await app.core.call(group ? "send_group_text" : "send_text", { id, text });
      drafts.splice(drafts.indexOf(draft), 1);
    } catch (e) {
      drafts.splice(drafts.indexOf(draft), 1);
      // The core stores a message before it tries to deliver it: mark that one. If it was not
      // even stored, give the text back.
      const now = await app.core.call("history", { id, limit: PAGE }).catch((): StoredMessage[] => []);
      const lost = now.filter((m) => m.outgoing && m.text === text && !before.has(m.id)).pop();
      if (lost) failed.add(lost.id);
      else if (!input.value) input.value = text;
      app.fail(e);
    }
    app.refresh();
  }

  async function sendFile(app: App, f: File): Promise<void> {
    if (f.size > MAX_SEND_BYTES) return app.say(t("error.too_large"));
    if (f.type.startsWith("image/")) {
      const settings = await app.core.call("get_settings", {});
      if (settings["photo_notice_seen"] !== "1") {
        const answer = await ask(t("photo.title"), [t("photo.text")], [
          { label: t("action.cancel"), value: "no" },
          { label: t("photo.send"), value: "ok", primary: true },
        ]);
        if (answer !== "ok") return;
        await app.core.call("set_setting", { key: "photo_notice_seen", value: "1" });
      }
    }
    app.say(t("file.sending", { name: f.name }));
    try {
      const data = bytesToBase64(new Uint8Array(await f.arrayBuffer()));
      await app.core.call("send_file", { id, name: f.name, mime: f.type, data });
      app.say(t("file.sent", { name: f.name }));
    } catch (e) {
      app.fail(e);
    }
    app.refresh();
  }

  function composer(app: App): HTMLElement {
    const input = autofocus(h("textarea", { attrs: { rows: "1", "aria-label": t("chat.input_label", { name }), placeholder: t("chat.input_label", { name }), maxlength: String(MAX_TEXT) } }));
    const grow = (): void => {
      input.style.height = "auto";
      input.style.height = `${Math.min(input.scrollHeight, 200)}px`;
    };
    input.addEventListener("input", grow);
    input.addEventListener("keydown", (ev) => {
      // Enter that ends an input-method composition must not send.
      if (ev.key !== "Enter" || ev.shiftKey || ev.isComposing) return;
      ev.preventDefault();
      void send(app, input);
    });
    // The native file control is hidden; a normal button opens it.
    const picker = h("input", { attrs: { type: "file", class: "visually-hidden", tabindex: "-1", "aria-hidden": "true" } });
    picker.addEventListener("change", () => {
      const f = picker.files?.[0];
      picker.value = "";
      if (f) void sendFile(app, f);
    });
    if (!group) {
      input.dataset["drop"] = "";
      input.addEventListener("dropfile", (ev) => {
        const f: unknown = ev instanceof CustomEvent ? ev.detail : null;
        if (!(f instanceof File)) return;
        // A drop happens easily by accident, so it asks first.
        void ask(t("file.drop", { name }), [f.name], [
          { label: t("action.cancel"), value: "no" },
          { label: t("action.send"), value: "yes", primary: true },
        ]).then((sure) => (sure === "yes" ? sendFile(app, f) : undefined));
      });
      input.addEventListener("paste", (ev) => {
        const f = ev.clipboardData?.files[0];
        if (!f) return;
        ev.preventDefault();
        void sendFile(app, f);
      });
    }
    const emoji = h("div", { attrs: { class: "emoji", role: "group", "aria-label": t("chat.emoji") } });
    emoji.hidden = true;
    emoji.append(
      ...EMOJI.map((c) =>
        h(
          "button",
          {
            attrs: { type: "button", "aria-label": c },
            on: {
              click: () => {
                input.setRangeText(c, input.selectionStart, input.selectionEnd, "end");
                emoji.hidden = true;
                emojiButton.setAttribute("aria-expanded", "false");
                input.focus();
              },
            },
          },
          c,
        ),
      ),
    );
    const emojiButton = iconButton("smile", t("chat.emoji"), () => {
      emoji.hidden = !emoji.hidden;
      emojiButton.setAttribute("aria-expanded", String(!emoji.hidden));
    });
    emojiButton.setAttribute("aria-expanded", "false");
    const form = h(
      "form",
      { attrs: { class: "composer" } },
      group ? null : iconButton("plus", t("chat.file_label"), () => picker.click()),
      group ? null : picker,
      input,
      emojiButton,
      h("button", { attrs: { type: "submit", class: "icon-button send", "aria-label": t("action.send"), title: t("action.send") } }, icon("send")),
      emoji,
    );
    form.addEventListener("submit", (ev) => {
      ev.preventDefault();
      void send(app, input);
    });
    form.addEventListener("keydown", (ev) => {
      if (ev.key !== "Escape" || emoji.hidden) return;
      emoji.hidden = true;
      input.focus();
    });
    return form;
  }

  function drawPanel(app: App, contact: Contact | undefined): void {
    panel.setAttribute("aria-label", t("chat.details"));
    if (group) {
      const members = app.data.groups.find((g) => g.id === id)?.members ?? [];
      panel.replaceChildren(
        h("h2", null, t("group.count", { n: members.length })),
        h(
          "ul",
          { attrs: { class: "members" } },
          ...members
            .map((m) => ({ ...m, name: nameOf(app, m.id), self: m.id === app.data.profile.accountId }))
            .sort((a, b) => Number(b.admin) - Number(a.admin) || a.name.localeCompare(b.name))
            .map((m) => h("li", null, avatar(m.name, m.id, "small"), h("span", { attrs: { class: "name" } }, m.self ? t("group.you", { name: m.name }) : m.name), m.admin ? h("span", { attrs: { class: "tag" } }, t("group.admin")) : null)),
        ),
      );
      return;
    }
    if (!contact) return panel.replaceChildren();
    const block = async (): Promise<void> => {
      if (await blockPerson(app, id, name)) app.show(friendsScreen());
    };
    panel.replaceChildren(
      h("div", { attrs: { class: "panel-person" } }, avatar(name, id, "large"), h("h2", null, name)),
      h(
        "section",
        { attrs: { class: "card" } },
        h("h3", null, icon(contact.verified ? "shield-check" : "shield"), t(contact.verified ? "friends.verified" : "friends.unverified")),
        h("p", { attrs: { class: "hint" } }, t(contact.verified ? "chat.verified_text" : "chat.unverified", { name })),
        contact.state === "accepted" ? button(t(contact.verified ? "action.show_safety_code" : "action.safety_code"), "secondary", () => void safetyDialog(app, id, name)) : null,
      ),
      button(t("action.block"), "ghost", () => void block()),
    );
  }

  // Header, footer and side panel change rarely; the composer must not be rebuilt under the
  // person's fingers.
  function drawFrame(app: App): void {
    const contact = contactOf(app);
    const members = app.data.groups.find((g) => g.id === id)?.members;
    const state = JSON.stringify([lang(), contact, members, app.data.contacts.length]);
    if (state === shown) return;
    shown = state;
    const waiting = contact?.state === "outgoing";
    const sub = group ? t("group.count", { n: members?.length ?? 0 }) : waiting ? t("list.waiting") : t("chat.encrypted");
    const call = (camera: boolean): void => {
      if (!callsSupported()) return app.say(t("call.unsupported"));
      app.show(callScreen(id, name, null, camera));
    };
    const details = iconButton(group ? "users" : "info", t("chat.details"), () => {
      const root = view;
      if (!root) return;
      // Wide windows show the panel unless closed, small ones only when opened.
      const visible = getComputedStyle(panel).display !== "none";
      root.classList.toggle("panel-open", !visible);
      root.classList.toggle("panel-closed", visible);
    });
    head.replaceChildren(
      mainHeader(
        app,
        name,
        avatar(name, id, "small"),
        h("span", { attrs: { class: "row-sub" } }, sub),
        !group && !waiting && app.status.network ? iconButton("phone", t("action.call"), () => call(false)) : null,
        !group && !waiting && app.status.network ? iconButton("video", t("action.video_call"), () => call(true)) : null,
        details,
      ),
    );
    const composing = foot.querySelector("form") !== null;
    if (waiting) foot.replaceChildren(h("p", { attrs: { class: "callout" } }, t("chat.waiting", { name })));
    else if (!composing) foot.replaceChildren(composer(app));
    drawPanel(app, contact);
  }

  return {
    shell: true,
    key: id,
    async render(app: App) {
      drawFrame(app);
      await update(app);
      if (!view) {
        view = h("main", { attrs: { class: "chat" } }, head, h("div", { attrs: { class: "chat-columns" } }, h("div", { attrs: { class: "chat-main" } }, scroller, foot), panel));
        // The list has no height until it is on the page.
        requestAnimationFrame(() => (scroller.scrollTop = scroller.scrollHeight));
      }
      return view;
    },
    onEvents(app: App) {
      app.refresh();
    },
  };
}
