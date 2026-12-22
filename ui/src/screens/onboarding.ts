// The first start in three steps: your name, how to connect, invite a friend. Everything
// optional (passphrase, restoring an account) is folded away.
import { CoreError } from "../core_api.js";
import { autofocus, busy, button, field, submitButton, type App, type Screen } from "../app.js";
import { addServerForm } from "../connection.js";
import { MIN_CODE } from "../lock.js";
import { addFriendForm, inviteBox } from "../dialogs.js";
import { h, icon, type Child } from "../dom.js";
import { t } from "../i18n.js";
import { friendsScreen } from "./friends.js";
import { applyPrefs } from "./settings.js";

const STEPS = 3;

function setupPage(step: number, title: string, intro: string, ...body: Child[]): HTMLElement {
  const dots = Array.from({ length: STEPS }, (_x, i) => h("span", { attrs: { class: i < step ? "dot on" : "dot" } }));
  return h(
    "main",
    { attrs: { class: "setup" } },
    h(
      "div",
      { attrs: { class: "setup-card" } },
      h("div", { attrs: { class: "brand" } }, icon("flink"), "Flink"),
      step ? h("p", { attrs: { class: "steps" } }, h("span", { attrs: { class: "dots", "aria-hidden": "true" } }, ...dots), t("setup.step", { n: step, of: STEPS })) : null,
      h("h1", null, title),
      h("p", { attrs: { class: "lead" } }, intro),
      ...body,
    ),
  );
}

export function nameScreen(): Screen {
  return {
    async render(app: App) {
      const web = app.status.platform === "web";
      const name = autofocus(h("input", { attrs: { type: "text", maxlength: "64", autocomplete: "nickname", required: true } }));
      const pass = h("input", { attrs: { type: "password", autocomplete: "new-password" } });
      const pass2 = h("input", { attrs: { type: "password", autocomplete: "new-password" } });
      const passFields = [field("pass", t("field.passphrase"), pass, t(web ? "setup.passphrase_web" : "setup.passphrase_desktop")), field("pass2", t("field.passphrase_repeat"), pass2)];
      // Restoring an account: the recovery code from the settings of the old device.
      const recovery = h("textarea", { attrs: { rows: "3", spellcheck: "false", autocomplete: "off" } });
      const passBox = web ? null : h("details", null, h("summary", null, t("setup.passphrase_optional")), ...passFields);
      const go = submitButton(t("setup.create"));
      const submit = (ev: Event): void => {
        ev.preventDefault();
        if (name.value.trim().length === 0) return app.say(t("setup.name_missing"));
        // In the browser the passphrase alone protects the data, so it has to be longer.
        const least = web ? 10 : MIN_CODE;
        if ((web || pass.value) && [...pass.value].length < least) return app.say(t("setup.passphrase_short", { n: least }));
        if (pass.value !== pass2.value) return app.say(t("setup.passphrase_mismatch"));
        app.say(t("setup.creating"));
        void busy(go, async () => {
          try {
            await app.core.call("create_account", { name: name.value.trim(), passphrase: pass.value, recovery: recovery.value.trim() });
            app.status.account = true;
            app.status.locked = false;
            app.status.network = !web;
            app.status.password = pass.value !== "";
            app.say("");
            app.show(web ? shareScreen() : connectScreen());
          } catch (e) {
            app.fail(e);
            // No keychain on this computer: show where the passphrase goes.
            if (e instanceof CoreError && e.code === "passphrase_needed" && passBox) {
              passBox.open = true;
              pass.focus();
            }
          }
        });
      };
      return setupPage(
        1,
        t("setup.name_title"),
        t("setup.name_intro"),
        h(
          "form",
          { attrs: { autocomplete: "off" }, on: { submit } },
          field("name", t("field.name"), name, t("setup.name_hint")),
          ...(web ? passFields : []),
          go,
          passBox,
          h("details", null, h("summary", null, t("setup.restore")), field("recovery", t("setup.restore_label"), recovery, t("setup.restore_hint"))),
        ),
      );
    },
  };
}

type Way = "invite" | "host" | "server";

// Three plain choices; each one ends with a working connection.
function connectScreen(): Screen {
  return {
    async render(app: App) {
      const place = h("div", { attrs: { class: "way", "aria-live": "polite" } });
      const cards = new Map<Way, HTMLButtonElement>();
      const other = button(t("setup.other"), "ghost", () => {
        for (const card of cards.values()) {
          card.hidden = false;
          card.setAttribute("aria-pressed", "false");
        }
        place.replaceChildren();
        other.hidden = true;
        cards.get("invite")?.focus();
      });
      other.hidden = true;
      const pick = (way: Way): void => {
        // Only the chosen card stays, so that everything it needs fits the window.
        for (const [w, card] of cards) {
          card.setAttribute("aria-pressed", String(w === way));
          card.hidden = w !== way;
        }
        other.hidden = false;
        if (way === "invite") place.replaceChildren(addFriendForm(app, () => app.show(friendsScreen())));
        if (way === "server") place.replaceChildren(addServerForm(app, () => app.show(shareScreen())));
        if (way === "host") {
          const start: HTMLButtonElement = button(t("net.host_start"), "primary", () => {
            void busy(start, async () => {
              try {
                await app.core.call("host_start", {});
                app.show(shareScreen());
              } catch (e) {
                app.fail(e);
              }
            });
          });
          place.replaceChildren(h("p", null, t("net.host_text")), start);
        }
        place.querySelector<HTMLElement>("textarea, input, button")?.focus();
      };
      const card = (way: Way, iconName: string): HTMLElement => {
        const el = h(
          "button",
          { attrs: { type: "button", class: "choice", "aria-pressed": "false" }, on: { click: () => pick(way) } },
          icon(iconName),
          h("span", null, h("strong", null, t(`setup.${way}_title`)), h("span", { attrs: { class: "hint" } }, t(`setup.${way}_text`))),
        );
        cards.set(way, el);
        return el;
      };
      return setupPage(
        2,
        t("setup.connect_title"),
        t("setup.connect_intro"),
        h("div", { attrs: { class: "choices column" } }, card("invite", "mail"), app.status.platform === "android" ? "" : card("host", "laptop"), card("server", "server")),
        place,
        other,
        button(t("setup.skip"), "ghost", () => app.show(friendsScreen())),
      );
    },
  };
}

function shareScreen(): Screen {
  return {
    async render(app: App) {
      return setupPage(
        3,
        t("invite.title"),
        t("invite.intro"),
        app.status.platform === "web" ? h("p", { attrs: { class: "callout" } }, t("net.web_text")) : null,
        inviteBox(app),
        button(t("setup.open"), "secondary", () => app.show(friendsScreen())),
      );
    },
  };
}

export function unlockScreen(): Screen {
  return {
    async render(app: App) {
      const pass = autofocus(h("input", { attrs: { type: "password", autocomplete: "current-password", required: true } }));
      const go = submitButton(t("action.unlock"));
      const submit = (ev: Event): void => {
        ev.preventDefault();
        if (go.disabled) return;
        app.say(t("unlock.working"));
        void busy(go, async () => {
          try {
            await app.core.call("unlock", { passphrase: pass.value });
            app.status.locked = false;
            app.status.network = app.status.platform !== "web";
            await applyPrefs(app);
            app.say("");
            app.show(friendsScreen());
          } catch (e) {
            pass.value = "";
            app.fail(e);
          }
        });
      };
      return setupPage(0, t("unlock.title"), t("unlock.intro"), h("form", { on: { submit } }, field("pass", t("field.passphrase"), pass), go));
    },
  };
}
