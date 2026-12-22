// The start page: open requests, everyone you know, and what to do next when it is empty.
import { ask, avatar, button, type App, type Screen } from "../app.js";
import type { Contact } from "../core_api.js";
import { addFriendDialog, inviteDialog } from "../dialogs.js";
import { h, icon } from "../dom.js";
import { t } from "../i18n.js";
import { mainHeader } from "../shell.js";
import { chatScreen } from "./chat.js";
import { settingsScreen } from "./settings.js";

export async function blockPerson(app: App, id: string, name: string): Promise<boolean> {
  const sure = await ask(t("block.title", { name }), [t("block.text", { name })], [
    { label: t("action.cancel"), value: "no" },
    { label: t("action.block"), value: "yes", danger: true },
  ]);
  if (sure !== "yes") return false;
  try {
    await app.core.call("block_contact", { id });
    return true;
  } catch (e) {
    app.fail(e);
    return false;
  }
}

function requestRow(app: App, c: Contact): HTMLElement {
  const accept = async (): Promise<void> => {
    try {
      await app.core.call("accept_contact", { id: c.id });
      app.say(t("friends.accepted", { name: c.name }));
      app.show(chatScreen(c.id, c.name, false));
    } catch (e) {
      app.fail(e);
      app.refresh();
    }
  };
  const block = async (): Promise<void> => {
    if (await blockPerson(app, c.id, c.name)) app.refresh();
  };
  return h(
    "li",
    { attrs: { class: "friend" } },
    avatar(c.name, c.id),
    h("div", { attrs: { class: "row-text" } }, h("span", { attrs: { class: "name" } }, c.name), h("span", { attrs: { class: "row-sub" } }, t("friends.wants"))),
    button(t("action.accept"), "primary", () => void accept()),
    button(t("action.block"), "secondary", () => void block()),
  );
}

function friendRow(app: App, c: Contact): HTMLElement {
  const open = (): void => app.show(chatScreen(c.id, c.name, false));
  const sub = c.state === "outgoing" ? t("list.waiting") : c.verified ? t("friends.verified") : t("friends.unverified");
  return h(
    "li",
    { attrs: { class: "friend" } },
    avatar(c.name, c.id),
    h("div", { attrs: { class: "row-text" } }, h("span", { attrs: { class: "name" } }, c.name), h("span", { attrs: { class: "row-sub" } }, sub)),
    button(t("action.message"), "secondary", open),
  );
}

function choice(iconName: string, title: string, text: string, run: () => void): HTMLElement {
  return h("button", { attrs: { type: "button", class: "choice" }, on: { click: run } }, icon(iconName), h("span", null, h("strong", null, title), h("span", { attrs: { class: "hint" } }, text)));
}

export function friendsScreen(): Screen {
  return {
    shell: true,
    key: "friends",
    async render(app: App) {
      const { contacts, network } = app.data;
      const requests = contacts.filter((c) => c.state === "incoming");
      const friends = contacts.filter((c) => c.state === "accepted" || c.state === "outgoing").sort((a, b) => a.name.localeCompare(b.name));
      const add = button(t("add.have_link"), "secondary", () => addFriendDialog(app), "mail");
      const offline =
        network === null
          ? h("div", { attrs: { class: "callout" } }, h("p", null, t("net.web_text")))
          : network.online
            ? null
            : h(
                "div",
                { attrs: { class: "callout" } },
                h("div", null, h("strong", null, t("net.offline")), h("p", null, network.servers.length ? t("net.retrying") : t("net.offline_text"))),
                button(t("net.set_up"), "primary", () => app.show(settingsScreen("connection"))),
              );
      return h(
        "main",
        { attrs: { class: "page" } },
        mainHeader(app, t("friends.title"), icon("users"), null, add, button(t("action.invite"), "primary", () => inviteDialog(app), "user-plus")),
        h(
          "div",
          { attrs: { class: "page-scroll" } },
          offline,
          requests.length ? h("section", { attrs: { "aria-labelledby": "req-title" } }, h("h2", { attrs: { id: "req-title" } }, t("friends.requests", { n: requests.length })), h("ul", { attrs: { class: "friends" } }, ...requests.map((c) => requestRow(app, c)))) : null,
          friends.length
            ? h("section", { attrs: { "aria-labelledby": "all-title" } }, h("h2", { attrs: { id: "all-title" } }, t("friends.all", { n: friends.length })), h("ul", { attrs: { class: "friends" } }, ...friends.map((c) => friendRow(app, c))))
            : requests.length
              ? null
              : h(
                  "div",
                  { attrs: { class: "welcome" } },
                  h("h2", null, t("friends.empty_title")),
                  h("p", { attrs: { class: "hint" } }, t("friends.empty_text")),
                  h(
                    "div",
                    { attrs: { class: "choices" } },
                    choice("user-plus", t("action.invite"), t("friends.invite_text"), () => inviteDialog(app)),
                    choice("mail", t("add.have_link"), t("friends.link_text"), () => addFriendDialog(app)),
                  ),
                ),
        ),
      );
    },
    onEvents(app: App) {
      app.refresh();
    },
  };
}
