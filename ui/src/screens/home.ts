// The chat list: open requests first (accept or block), then contacts and groups.
import { ask, screenHeader, type App, type Screen } from "../app.js";
import type { Contact, Group } from "../core_api.js";
import { h } from "../dom.js";
import { t } from "../i18n.js";
import { addContactScreen } from "./add_contact.js";
import { chatScreen } from "./chat.js";
import { newGroupScreen } from "./new_group.js";
import { qrScreen } from "./onboarding.js";
import { settingsScreen } from "./settings.js";

function requestRow(app: App, c: Contact): HTMLElement {
  const accept = async (): Promise<void> => {
    try {
      await app.core.call("accept_contact", { id: c.id });
      app.say(t("home.accepted", { name: c.name }));
      app.refresh();
    } catch (e) {
      app.fail(e);
    }
  };
  const block = async (): Promise<void> => {
    const sure = await ask(t("home.block_title"), [t("home.block_text", { name: c.name })], [
      { label: t("action.cancel"), value: "no" },
      { label: t("action.block"), value: "yes", primary: true },
    ]);
    if (sure !== "yes") return;
    try {
      await app.core.call("block_contact", { id: c.id });
      app.refresh();
    } catch (e) {
      app.fail(e);
    }
  };
  return h(
    "li",
    { attrs: { class: "request" } },
    h("span", { attrs: { class: "name" } }, c.name),
    h("span", { attrs: { class: "hint" } }, t("home.wants_contact")),
    h("button", { attrs: { type: "button", class: "primary" }, on: { click: () => void accept() } }, t("action.accept")),
    h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => void block() } }, t("action.block")),
  );
}

function chatRow(app: App, id: string, name: string, badge: string, group: boolean): HTMLElement {
  return h(
    "li",
    null,
    h(
      "button",
      { attrs: { type: "button", class: "chat-row" }, on: { click: () => app.show(chatScreen(id, name, group)) } },
      h("span", { attrs: { class: "name" } }, name),
      badge ? h("span", { attrs: { class: "badge" } }, badge) : null,
    ),
  );
}

export function homeScreen(): Screen {
  return {
    async render(app: App) {
      const [contacts, groups]: [Contact[], Group[]] = await Promise.all([app.core.call("contacts", {}), app.core.call("groups", {})]);
      const requests = contacts.filter((c) => c.state === "incoming");
      const chats = contacts.filter((c) => c.state === "accepted" || c.state === "outgoing");
      const list = h("ul", { attrs: { class: "chats", "aria-label": t("home.chats") } });
      for (const c of chats) {
        const badge = c.state === "outgoing" ? t("home.waiting") : c.verified ? t("home.verified") : "";
        list.append(chatRow(app, c.id, c.name, badge, false));
      }
      for (const g of groups.filter((g) => g.member)) list.append(chatRow(app, g.id, g.title, t("home.group"), true));
      return h(
        "main",
        null,
        screenHeader(t("home.title")),
        h(
          "nav",
          { attrs: { class: "toolbar", "aria-label": t("home.actions") } },
          h("button", { attrs: { type: "button", class: "primary" }, on: { click: () => app.show(addContactScreen()) } }, t("action.add_contact")),
          h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => app.show(qrScreen()) } }, t("action.my_qr")),
          h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => app.show(newGroupScreen()) } }, t("action.new_group")),
          h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => app.show(settingsScreen()) } }, t("action.settings")),
        ),
        requests.length ? h("section", { attrs: { "aria-labelledby": "req-title" } }, h("h2", { attrs: { id: "req-title" } }, t("home.requests")), h("ul", { attrs: { class: "requests" } }, ...requests.map((c) => requestRow(app, c)))) : null,
        chats.length || groups.length ? list : h("p", { attrs: { class: "empty" } }, t("home.empty")),
      );
    },
    onEvents(app: App) {
      app.refresh();
    },
  };
}
