// One conversation. Peer text is shown with textContent only; links are text that opens a
// confirmation first; files are downloaded only on request; executables need a warning.
import { ask, screenHeader, type App, type Screen } from "../app.js";
import type { StoredMessage } from "../core_api.js";
import { base64ToBytes, bytesToBase64, cleanText, h } from "../dom.js";
import { lang, t } from "../i18n.js";
import { checkLink, splitLinks } from "../links.js";
import { homeScreen } from "./home.js";
import { callScreen } from "./call.js";
import { safetyScreen } from "./safety.js";

// Larger files would pass through IPC in one piece (OQ-026).
const MAX_SEND_BYTES = 100 * 1024 * 1024;
const IMAGE_TYPES = ["image/png", "image/jpeg", "image/webp", "image/gif"];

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
  const box = h("div", { attrs: { class: "file" } }, h("span", { attrs: { class: "name" } }, cleanText(file.name)), h("span", { attrs: { class: "hint" } }, formatSize(file.size)));
  if (m.outgoing) return box;
  const preview = async (): Promise<void> => {
    try {
      const p = await app.core.call("file_preview", { chat, message: m.id });
      if (!IMAGE_TYPES.includes(p.mime)) return app.say(t("file.no_preview"));
      const url = URL.createObjectURL(new Blob([base64ToBytes(p.data)], { type: p.mime }));
      const img = h("img", { attrs: { alt: t("file.preview_alt", { name: file.name }) } });
      img.src = url;
      img.addEventListener("load", () => URL.revokeObjectURL(url), { once: true });
      box.append(img);
    } catch (e) {
      app.fail(e);
    }
  };
  const open = async (risky: boolean): Promise<void> => {
    if (risky) {
      const choice = await ask(t("file.risky_title"), [t("file.risky_text", { name: file.name })], [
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
  const download = async (): Promise<void> => {
    app.say(t("file.downloading", { name: file.name }));
    try {
      const saved = await app.core.call("download_file", { chat, message: m.id });
      app.say(t("file.saved", { name: saved.name }));
      box.append(h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => void open(saved.risky) } }, t("action.open")));
      if (saved.image) box.append(h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => void preview() } }, t("action.preview")));
    } catch (e) {
      app.fail(e);
    }
  };
  box.append(h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => void download() } }, t("action.download")));
  return box;
}

export function chatScreen(id: string, name: string, group: boolean): Screen {
  return {
    async render(app: App) {
      const messages = await app.core.call("history", { id });
      // A small hint until the safety code was compared; never a blocking dialog (spec section 4).
      const contact = group ? undefined : (await app.core.call("contacts", {})).find((c) => c.id === id);
      const unverified = contact !== undefined && !contact.verified;
      const time = new Intl.DateTimeFormat(lang(), { dateStyle: "short", timeStyle: "short" });
      const list = h("ol", { attrs: { class: "messages", "aria-label": t("chat.messages"), "aria-live": "polite" } });
      for (const m of messages) {
        list.append(
          h(
            "li",
            { attrs: { class: m.outgoing ? "out" : "in" } },
            m.text ? messageText(app, m.text) : null,
            m.file ? fileBlock(app, id, m) : null,
            h("span", { attrs: { class: "meta" } }, time.format(new Date(m.sentAt * 1000)), m.outgoing && m.delivered ? ` · ${t("chat.delivered")}` : ""),
          ),
        );
      }
      const input = h("textarea", { attrs: { rows: "2", "aria-label": t("chat.input_label"), maxlength: "4000" } });
      const send = async (ev: Event): Promise<void> => {
        ev.preventDefault();
        const text = input.value.trim();
        if (!text) return;
        try {
          await app.core.call(group ? "send_group_text" : "send_text", { id, text });
          input.value = "";
          app.refresh();
        } catch (e) {
          app.fail(e);
        }
      };
      input.addEventListener("keydown", (ev) => {
        if (ev.key === "Enter" && !ev.shiftKey) void send(ev);
      });
      // The native file control is hidden; a normal button opens it.
      const picker = h("input", { attrs: { type: "file", class: "visually-hidden", tabindex: "-1", "aria-hidden": "true" } });
      const attach = h("button", { attrs: { type: "button", class: "secondary", "aria-label": t("chat.file_label") }, on: { click: () => picker.click() } }, t("action.attach"));
      picker.addEventListener("change", () => {
        void (async () => {
          const f = picker.files?.[0];
          picker.value = "";
          if (!f) return;
          if (f.size > MAX_SEND_BYTES) return app.say(t("error.too_large"));
          if (f.type.startsWith("image/")) {
            const settings = await app.core.call("get_settings", {});
            if (settings["photo_notice_seen"] !== "1") {
              await ask(t("photo.title"), [t("photo.text")], [{ label: t("action.ok"), value: "ok", primary: true }]);
              await app.core.call("set_setting", { key: "photo_notice_seen", value: "1" });
            }
          }
          try {
            const data = bytesToBase64(new Uint8Array(await f.arrayBuffer()));
            await app.core.call("send_file", { id, name: f.name, mime: f.type, data });
            app.refresh();
          } catch (e) {
            app.fail(e);
          }
        })();
      });
      return h(
        "main",
        { attrs: { class: "chat" } },
        screenHeader(name, () => app.show(homeScreen())),
        group ? null : h("div", { attrs: { class: "toolbar" } },
          h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => app.show(safetyScreen(id, name)) } }, t("action.safety_code")),
          app.status.network ? h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => app.show(callScreen(id, name, null)) } }, t("action.call")) : null,
        ),
        unverified ? h("p", { attrs: { class: "hint" } }, t("chat.unverified", { name })) : null,
        messages.length ? list : h("p", { attrs: { class: "empty" } }, t("chat.empty")),
        h("form", { attrs: { class: "composer" }, on: { submit: (ev) => void send(ev) } }, input, h("button", { attrs: { type: "submit", class: "primary" } }, t("action.send")), group ? null : attach, group ? null : picker),
      );
    },
    onEvents(app: App) {
      app.refresh();
    },
  };
}
