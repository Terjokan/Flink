// Settings in named sections: account, appearance, connection, privacy, updates.
import { ask, avatar, button, copyText, field, iconButton, type App, type Screen } from "../app.js";
import { connectionPanel } from "../connection.js";
import { lockPanel } from "../lock.js";
import { releasePanel } from "../release.js";
import { updatesPanel } from "../updates.js";
import type { Settings } from "../core_api.js";
import { h, icon } from "../dom.js";
import { detectLang, setLang, t, type Lang } from "../i18n.js";
import { friendsScreen } from "./friends.js";

export type SettingsSection = "account" | "appearance" | "connection" | "privacy" | "notify" | "calls" | "lock" | "updates";
const SECTIONS: [SettingsSection, string][] = [
  ["account", "user"],
  ["appearance", "palette"],
  ["connection", "server"],
  ["privacy", "shield"],
  ["notify", "bell"],
  ["calls", "phone"],
  ["lock", "lock"],
  ["updates", "info"],
];
const THEMES = ["dark", "light", "system"];

export function applyLook(s: Settings): void {
  const root = document.documentElement;
  root.classList.toggle("big-text", s["big_text"] === "1");
  root.classList.toggle("cover", s["hide_messages"] === "1");
  for (const theme of THEMES) root.classList.toggle(`theme-${theme}`, (s["theme"] ?? "dark") === theme);
}

// Language and look from the stored settings (they can be read only once unlocked).
export async function applyPrefs(app: App): Promise<void> {
  const s = await app.core.call("get_settings", {});
  await setLang(detectLang(s["lang"] ?? ""));
  applyLook(s);
  app.autoLock = Number(s["auto_lock"] ?? 0);
  document.title = t("app.title");
}

async function resetInvite(app: App): Promise<void> {
  const sure = await ask(t("privacy.reset"), [t("privacy.reset_hint")], [
    { label: t("action.cancel"), value: "no" },
    { label: t("privacy.reset_button"), value: "yes", primary: true },
  ]);
  if (sure !== "yes") return;
  try {
    await app.core.call("reset_invite", {});
    app.say(t("privacy.reset_done"));
    app.refresh();
  } catch (e) {
    app.fail(e);
  }
}

function blockedList(app: App): HTMLElement {
  const people = app.data.contacts.filter((c) => c.state === "blocked");
  const unblock = async (id: string, name: string): Promise<void> => {
    try {
      await app.core.call("unblock_contact", { id });
      app.say(t("privacy.unblocked", { name }));
      app.refresh();
    } catch (e) {
      app.fail(e);
    }
  };
  return h(
    "div",
    { attrs: { class: "stack" } },
    h("h3", null, t("privacy.blocked")),
    people.length
      ? h("ul", { attrs: { class: "friends" } }, ...people.map((c) => h("li", { attrs: { class: "friend" } }, avatar(c.name, c.id, "small"), h("span", { attrs: { class: "row-text name" } }, c.name), button(t("privacy.unblock"), "secondary", () => void unblock(c.id, c.name)))))
      : h("p", { attrs: { class: "hint" } }, t("privacy.blocked_none")),
  );
}

export function settingsScreen(section: SettingsSection): Screen {
  // Follows server changes while the connection is shown; the other sections hold still.
  let drawn = "";
  let view: HTMLElement | null = null;
  return {
    async render(app: App) {
      const state = JSON.stringify([section, document.documentElement.lang, app.data.network, app.status.password, app.data.contacts.filter((c) => c.state === "blocked")]);
      if (view && drawn === state) return view;
      const s = await app.core.call("get_settings", {});
      const save = async (key: string, value: string): Promise<void> => {
        s[key] = value;
        applyLook(s);
        app.autoLock = Number(s["auto_lock"] ?? 0);
        try {
          await app.core.call("set_setting", { key, value });
          app.say(t("settings.saved"));
        } catch (e) {
          app.fail(e);
        }
      };
      const select = (key: string, options: [string, string][], value: string, after?: (v: string) => Promise<void>): HTMLSelectElement => {
        const el = h("select", null, ...options.map(([v, label]) => h("option", { attrs: { value: v } }, label)));
        el.value = value;
        el.addEventListener("change", () => void save(key, el.value).then(() => after?.(el.value)));
        return el;
      };
      const check = (id: string, key: string, label: string, hint?: string): HTMLElement => {
        const box = h("input", { attrs: { type: "checkbox", class: "switch", id, checked: s[key] === "1" } });
        if (hint) box.setAttribute("aria-describedby", `${id}-hint`);
        box.addEventListener("change", () => void save(key, box.checked ? "1" : "0"));
        return h("div", { attrs: { class: "field check" } }, h("div", null, h("label", { attrs: { for: id } }, label), hint ? h("p", { attrs: { class: "hint", id: `${id}-hint` } }, hint) : null), box);
      };
      const body: Record<SettingsSection, () => Promise<(HTMLElement | null)[]>> = {
        account: async () => {
          const { profile } = app.data;
          const place = h("div", { attrs: { class: "stack", "aria-live": "polite" } });
          const show = async (): Promise<void> => {
            try {
              const { code } = await app.core.call("recovery_code", {});
              place.replaceChildren(h("p", { attrs: { class: "recovery" } }, code), button(t("action.copy"), "secondary", () => void copyText(app, code), "copy"));
            } catch (e) {
              app.fail(e);
            }
          };
          return [
            h("div", { attrs: { class: "card profile" } }, avatar(profile.name, profile.accountId, "large"), h("div", null, h("p", { attrs: { class: "name" } }, profile.name), h("p", { attrs: { class: "hint" } }, t("settings.account_hint")))),
            h("section", { attrs: { class: "card" } }, h("h2", null, t("settings.recovery")), h("p", { attrs: { class: "hint" } }, t("settings.recovery_hint")), button(t("action.show_recovery"), "secondary", () => void show()), place),
          ];
        },
        appearance: async () => [
          field("theme", t("settings.theme"), select("theme", THEMES.map((v) => [v, t(`settings.theme_${v}`)]), s["theme"] ?? "dark")),
          field(
            "lang",
            t("settings.language"),
            select("lang", [["de", "Deutsch"], ["en", "English"]], document.documentElement.lang, async (v) => {
              await setLang(v as Lang);
              app.refresh();
            }),
          ),
          check("big", "big_text", t("settings.big_text"), t("settings.big_text_hint")),
        ],
        connection: async () => [
          connectionPanel(app, [
            check("help", "help_network", t("net.help_on"), t("net.help_hint")),
            check("router", "open_router", t("net.router_on"), t("net.router_hint")),
          ]),
        ],
        privacy: async () => [
          h(
            "section",
            { attrs: { class: "card wide" } },
            h("h2", null, t("privacy.who")),
            check("requests", "requests", t("privacy.requests"), t("privacy.requests_hint")),
            h("div", { attrs: { class: "field check" } }, h("div", null, h("strong", null, t("privacy.reset")), h("p", { attrs: { class: "hint" } }, t("privacy.reset_hint"))), button(t("privacy.reset_button"), "secondary", () => void resetInvite(app))),
            blockedList(app),
          ),
          check("previews", "previews", t("privacy.previews"), t("privacy.previews_hint")),
          check("cover", "hide_messages", t("privacy.hide"), t("privacy.hide_hint")),
          app.status.platform === "android" ? check("capture", "block_capture", t("privacy.capture"), t("privacy.capture_hint")) : null,
          field(
            "keep",
            t("settings.retention"),
            select("retention_days", [["0", t("settings.keep_forever")], ["30", t("settings.keep_days", { n: 30 })], ["365", t("settings.keep_days", { n: 365 })]], s["retention_days"] ?? "0"),
            t("settings.retention_hint"),
          ),
          app.status.platform === "web" ? null : check("anonymous", "anonymous", t("settings.anonymous"), t("settings.anonymous_hint")),
          check("hide", "hide_my_ip", t("settings.hide_my_ip"), t("settings.hide_my_ip_hint")),
        ],
        notify: async () => [
          check("notify", "notify", t("notify.on"), t("notify.on_hint")),
          field("background", t("notify.phone"), select("background", ["0", "1", "2"].map((n): [string, string] => [n, t(`notify.phone_${n}`)]), s["background"] ?? "1"), t("notify.phone_hint")),
        ],
        calls: async () => [
          field("noise", t("calls.noise"), select("call_noise", ["strong", "light", "off"].map((v): [string, string] => [v, t(`calls.noise_${v}`)]), s["call_noise"] ?? "strong"), t("calls.noise_web_hint")),
        ],
        lock: async () => [
          app.status.platform === "web" ? h("p", { attrs: { class: "callout" } }, t("lock.web")) : null,
          ...(app.status.platform === "web"
            ? []
            : lockPanel(
                app,
                app.status.password
                  ? field(
                      "auto",
                      t("lock.auto"),
                      select("auto_lock", [["0", t("lock.never")], ...["1", "5", "15", "60"].map((n): [string, string] => [n, t("lock.minutes", { n })])], s["auto_lock"] ?? "0"),
                      t("lock.auto_hint"),
                    )
                  : null,
              )),
        ],
        updates: async () => (app.status.platform === "web" ? [h("p", null, t("update.web"))] : [updatesPanel(app), check("auto_update", "auto_update", t("update.auto"), t("update.auto_hint")), releasePanel(app)]),
      };
      const close = (): void => app.show(friendsScreen());
      const nav = h(
        "nav",
        { attrs: { class: "settings-nav", "aria-label": t("settings.title") } },
        h("p", { attrs: { class: "nav-title" } }, t("settings.title")),
        // Only the phone app and the native desktop app can notify.
        ...SECTIONS.filter(([id]) => id !== "notify" || app.status.platform === "android").map(([id, iconName]) => {
          const attrs: Record<string, string | boolean> = { type: "button", class: "row slim" };
          if (id === section) attrs["aria-current"] = "page";
          return h("button", { attrs, on: { click: () => app.show(settingsScreen(id)) } }, icon(iconName), h("span", { attrs: { class: "row-text" } }, t(`settings.${id}`)));
        }),
      );
      const scroll = view?.querySelector(".settings-body")?.scrollTop ?? 0;
      const content = h("div", { attrs: { class: "settings-body" } }, h("div", { attrs: { class: "settings-inner" } }, h("header", null, h("h1", null, t(`settings.${section}`)), iconButton("close", t("action.close"), close)), ...(await body[section]())));
      drawn = state;
      if (view) {
        const focused = view.contains(document.activeElement) ? document.activeElement?.id : "";
        view.replaceChildren(nav, content);
        content.scrollTop = scroll;
        if (focused) document.getElementById(focused)?.focus();
        return view;
      }
      const page = h("main", { attrs: { class: "settings" } }, nav, content);
      view = page;
      const onKey = (ev: KeyboardEvent): void => {
        if (!page.isConnected) return document.removeEventListener("keydown", onKey);
        if (ev.key === "Escape" && !document.querySelector("dialog[open]")) close();
      };
      // After the page is shown: before that it would count as closed.
      requestAnimationFrame(() => document.addEventListener("keydown", onKey));
      return page;
    },
    onEvents(app: App, events) {
      if (section === "connection" && events.some((e) => e.kind === "network")) app.refresh();
    },
  };
}
