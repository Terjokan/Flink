// The frame around every chat: groups on the far left, then the list of conversations with
// the own account below it, then the current screen.
import { avatar, button, iconButton, type App } from "./app.js";
import type { ChatSummary, Hex } from "./core_api.js";
import { newGroupDialog, inviteDialog } from "./dialogs.js";
import { cleanText, h, icon } from "./dom.js";
import { lang, t } from "./i18n.js";
import { chatScreen } from "./screens/chat.js";
import { friendsScreen } from "./screens/friends.js";
import { unlockScreen } from "./screens/onboarding.js";
import { settingsScreen } from "./screens/settings.js";

export interface Shell {
  root: HTMLElement;
  main: HTMLElement;
  update(app: App, key: string): void;
  showMain(): void;
  showList(): void;
}

interface Entry {
  id: Hex;
  name: string;
  group: boolean;
  waiting: boolean;
  summary: ChatSummary | undefined;
}

function preview(app: App, e: Entry): string {
  if (e.waiting) return t("list.waiting");
  const last = e.summary?.last;
  if (!last) return e.group ? t("list.group_empty") : t("list.empty");
  if (last.hidden || document.documentElement.classList.contains("cover")) {
    // Previews are off (then the text stays encrypted until the chat is opened) or messages are covered.
    if ((e.summary?.unread ?? 0) > 0) return t("list.new");
    const date = new Date(last.sentAt * 1000);
    const today = date.toDateString() === new Date().toDateString();
    return new Intl.DateTimeFormat(lang(), today ? { timeStyle: "short" } : { dateStyle: "medium" }).format(date);
  }
  const what = last.file ? t("list.file", { name: cleanText(last.file.name) }) : cleanText(last.text);
  if (last.outgoing) return t("list.you", { text: what });
  if (!e.group) return what;
  const who = app.data.contacts.find((c) => c.id === last.sender)?.name;
  return who ? `${who}: ${what}` : what;
}

function badge(count: number): HTMLElement | null {
  return count > 0 ? h("span", { attrs: { class: "badge", "aria-label": t("list.unread", { n: count }) } }, count > 99 ? "99+" : String(count)) : null;
}

export function createShell(app: App): Shell {
  const groupsBar = h("div", { attrs: { class: "rail-groups" } });
  const homeButton = h("button", { attrs: { type: "button", class: "rail-item home", "aria-label": t("friends.title"), title: t("friends.title") }, on: { click: () => app.show(friendsScreen()) } }, icon("flink"));
  const rail = h("nav", { attrs: { class: "rail" } }, homeButton, h("span", { attrs: { class: "rail-line" } }), groupsBar);
  const filter = h("input", { attrs: { type: "text", class: "filter", autocomplete: "off", spellcheck: "false" } });
  const list = h("div", { attrs: { class: "list-scroll" } });
  const account = h("div", { attrs: { class: "account" } });
  const update = h("div", { attrs: { class: "update-bar" } });
  const sidebar = h("aside", { attrs: { class: "sidebar" } }, h("div", { attrs: { class: "sidebar-top" } }, filter), list, update, account);
  const main = h("div", { attrs: { class: "main" } });
  const root = h("div", { attrs: { class: "shell" } }, rail, sidebar, main);
  let key = "";

  function row(e: Entry): HTMLElement {
    const unread = e.summary?.unread ?? 0;
    const attrs: Record<string, string | boolean> = { type: "button", class: unread > 0 ? "row unread" : "row" };
    if (e.id === key) attrs["aria-current"] = "page";
    return h(
      "li",
      null,
      h(
        "button",
        { attrs, on: { click: () => app.show(chatScreen(e.id, e.name, e.group)) } },
        avatar(e.name, e.id),
        h("span", { attrs: { class: "row-text" } }, h("span", { attrs: { class: "name" } }, e.name), h("span", { attrs: { class: "row-sub" } }, preview(app, e))),
        badge(unread),
      ),
    );
  }

  function section(title: string, entries: Entry[], add: { label: string; run: () => void }): HTMLElement {
    return h(
      "section",
      { attrs: { "aria-label": title } },
      h("div", { attrs: { class: "section-head" } }, h("h2", null, title), iconButton("plus", add.label, add.run)),
      h("ul", null, ...entries.map(row)),
    );
  }

  function drawList(): void {
    const { contacts, groups, chats } = app.data;
    const newest = (e: Entry): number => e.summary?.last?.sentAt ?? 0;
    const order = (a: Entry, b: Entry): number => newest(b) - newest(a) || a.name.localeCompare(b.name);
    const people: Entry[] = contacts
      .filter((c) => c.state === "accepted" || c.state === "outgoing")
      .map((c) => ({ id: c.id, name: c.name, group: false, waiting: c.state === "outgoing", summary: chats.get(c.id) }))
      .sort(order);
    const rooms: Entry[] = groups
      .filter((g) => g.member)
      .map((g) => ({ id: g.id, name: g.title, group: true, waiting: false, summary: chats.get(g.id) }))
      .sort(order);
    const requests = contacts.filter((c) => c.state === "incoming").length;
    const wanted = filter.value.trim().toLocaleLowerCase();
    const match = (e: Entry): boolean => e.name.toLocaleLowerCase().includes(wanted);
    const friendsAttrs: Record<string, string | boolean> = { type: "button", class: "row slim" };
    if (key === "friends") friendsAttrs["aria-current"] = "page";
    const scroll = list.scrollTop;
    list.replaceChildren(
      ...(wanted
        ? []
        : [
            h("button", { attrs: friendsAttrs, on: { click: () => app.show(friendsScreen()) } }, icon("users"), h("span", { attrs: { class: "row-text" } }, t("friends.title")), badge(requests)),
            h("button", { attrs: { type: "button", class: "row slim" }, on: { click: () => inviteDialog(app) } }, icon("user-plus"), h("span", { attrs: { class: "row-text" } }, t("action.invite"))),
          ]),
      section(t("list.people"), people.filter(match), { label: t("action.invite"), run: () => inviteDialog(app) }),
      section(t("list.groups"), rooms.filter(match), { label: t("action.new_group"), run: () => newGroupDialog(app) }),
    );
    list.scrollTop = scroll;
    homeButton.classList.toggle("active", !rooms.some((g) => g.id === key));
    // The groups again as round buttons: always one click away, also while searching.
    groupsBar.replaceChildren(
      ...rooms
        .sort((a, b) => a.name.localeCompare(b.name))
        .map((g) => {
          const unread = g.summary?.unread ?? 0;
          return h(
            "button",
            {
              attrs: { type: "button", class: `rail-item${g.id === key ? " active" : ""}${unread ? " unread" : ""}`, "aria-label": g.name, title: g.name },
              on: { click: () => app.show(chatScreen(g.id, g.name, true)) },
            },
            avatar(g.name, g.id),
            badge(unread),
          );
        }),
      h("button", { attrs: { type: "button", class: "rail-item add", "aria-label": t("action.new_group"), title: t("action.new_group") }, on: { click: () => newGroupDialog(app) } }, icon("plus")),
    );
  }

  function drawAccount(): void {
    const { profile, network } = app.data;
    const online = network?.online ?? false;
    const state = network === null ? t("net.web") : online ? t("net.online") : t("net.offline");
    account.replaceChildren(
      h(
        "button",
        { attrs: { type: "button", class: "account-state", title: t("settings.connection") }, on: { click: () => app.show(settingsScreen("connection")) } },
        avatar(profile.name, profile.accountId),
        h(
          "span",
          { attrs: { class: "row-text" } },
          h("span", { attrs: { class: "name" } }, profile.name),
          h("span", { attrs: { class: online ? "row-sub state on" : "row-sub state" } }, state),
        ),
      ),
      app.status.password ? iconButton("lock", t("lock.now"), () => void app.lock(unlockScreen())) : "",
      iconButton("gear", t("action.settings"), () => app.show(settingsScreen("account"))),
    );
    update.replaceChildren(
      app.updateReady ? button(t("update.bar", { v: app.updateReady }), "primary", () => app.show(settingsScreen("updates")), "download") : "",
    );
  }

  filter.addEventListener("input", drawList);
  filter.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") list.querySelector<HTMLButtonElement>("li .row")?.click();
    if (ev.key !== "Enter" && ev.key !== "Escape") return;
    filter.value = "";
    drawList();
  });
  document.addEventListener("keydown", (ev) => {
    if ((ev.ctrlKey || ev.metaKey) && ev.key.toLowerCase() === "k" && root.isConnected) {
      ev.preventDefault();
      root.classList.remove("show-main");
      filter.focus();
    }
  });

  return {
    root,
    main,
    update(_app, k) {
      key = k;
      // The language can change while the shell lives.
      filter.placeholder = t("list.filter");
      filter.setAttribute("aria-label", t("list.filter"));
      rail.setAttribute("aria-label", t("list.groups"));
      sidebar.setAttribute("aria-label", t("list.label"));
      homeButton.setAttribute("aria-label", t("friends.title"));
      homeButton.title = t("friends.title");
      drawList();
      drawAccount();
    },
    showMain: () => root.classList.add("show-main"),
    showList: () => root.classList.remove("show-main"),
  };
}

// The bar above a screen inside the shell. The arrow is visible on small windows only.
export function mainHeader(app: App, title: string, before: Element | null, sub: HTMLElement | null, ...tools: (HTMLElement | null)[]): HTMLElement {
  const back = iconButton("back", t("action.back"), () => app.showList());
  back.classList.add("only-small");
  return h("header", { attrs: { class: "main-head" } }, back, before, h("div", { attrs: { class: "main-title" } }, h("h1", null, title), sub), h("div", { attrs: { class: "tools" } }, ...tools));
}
