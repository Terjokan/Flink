// First start in three screens (spec section 8): choose a name, show your QR code, start
// chatting. One primary action per screen. In the browser a passphrase protects the keys.
import { field, screenHeader, type App, type Screen } from "../app.js";
import type { Qr } from "../core_api.js";
import { h } from "../dom.js";
import { t } from "../i18n.js";
import { addContactScreen } from "./add_contact.js";
import { homeScreen } from "./home.js";
import { applyPrefs } from "./settings.js";

const MIN_PASSPHRASE = 10;

export function nameScreen(): Screen {
  return {
    async render(app: App) {
      const name = h("input", { attrs: { type: "text", maxlength: "64", autocomplete: "nickname", required: true } });
      const pass = h("input", { attrs: { type: "password", autocomplete: "new-password" } });
      const pass2 = h("input", { attrs: { type: "password", autocomplete: "new-password" } });
      const web = app.status.platform === "web";
      const advanced = h("details", null, h("summary", null, t("onboarding.passphrase_optional")), field("pass", t("field.passphrase"), pass), field("pass2", t("field.passphrase_repeat"), pass2));
      // Restoring an account: the recovery code shown once in the settings of the old device.
      const recovery = h("textarea", { attrs: { rows: "3", spellcheck: "false", autocomplete: "off" } });
      const restore = h("details", null, h("summary", null, t("onboarding.restore")), field("recovery", t("onboarding.restore_label"), recovery, t("onboarding.restore_hint")));
      const submit = async (ev: Event): Promise<void> => {
        ev.preventDefault();
        if (name.value.trim().length === 0) return app.say(t("onboarding.name_missing"));
        if ((web || pass.value) && pass.value.length < MIN_PASSPHRASE) return app.say(t("onboarding.passphrase_short", { n: MIN_PASSPHRASE }));
        if (pass.value !== pass2.value) return app.say(t("onboarding.passphrase_mismatch"));
        app.say(t("onboarding.creating"));
        try {
          await app.core.call("create_account", { name: name.value.trim(), passphrase: pass.value, recovery: recovery.value.trim() });
          app.status.account = true;
          app.status.locked = false;
          // The desktop core is online once the account is open; the browser has no network yet.
          app.status.network = !web;
          app.say("");
          app.show(qrScreen());
        } catch (e) {
          app.fail(e);
        }
      };
      return h(
        "main",
        null,
        screenHeader(t("onboarding.name_title")),
        h("p", null, t("onboarding.name_intro")),
        h(
          "form",
          { attrs: { autocomplete: "off" }, on: { submit: (ev) => void submit(ev) } },
          field("name", t("field.name"), name, t("onboarding.name_hint")),
          web ? field("pass", t("field.passphrase"), pass, t("onboarding.passphrase_hint")) : null,
          web ? field("pass2", t("field.passphrase_repeat"), pass2) : null,
          web ? null : advanced,
          restore,
          h("button", { attrs: { type: "submit", class: "primary" } }, t("action.continue")),
        ),
      );
    },
  };
}

export function drawQr(qr: Qr, label: string): HTMLCanvasElement {
  const scale = 4;
  const quiet = 4;
  const size = (qr.width + quiet * 2) * scale;
  const canvas = h("canvas", { attrs: { width: String(size), height: String(size), role: "img", "aria-label": label } });
  const ctx = canvas.getContext("2d");
  if (!ctx) return canvas;
  ctx.fillStyle = "#fff";
  ctx.fillRect(0, 0, size, size);
  ctx.fillStyle = "#000";
  qr.modules.forEach((dark, i) => {
    if (!dark) return;
    const x = (i % qr.width) + quiet;
    const y = Math.floor(i / qr.width) + quiet;
    ctx.fillRect(x * scale, y * scale, scale, scale);
  });
  return canvas;
}

export function qrScreen(): Screen {
  return {
    async render(app: App) {
      const [profile, qr] = await Promise.all([app.core.call("profile", {}), app.core.call("invite_qr", {})]);
      const link = h("textarea", { attrs: { readonly: true, rows: "3", spellcheck: "false" } });
      link.value = profile.inviteLink;
      const copy = async (): Promise<void> => {
        try {
          await navigator.clipboard.writeText(profile.inviteLink);
          app.say(t("qr.copied"));
        } catch {
          link.select();
          app.say(t("qr.copy_manually"));
        }
      };
      return h(
        "main",
        null,
        screenHeader(t("qr.title")),
        h("p", null, t("qr.intro")),
        h("div", { attrs: { class: "qr" } }, drawQr(qr, t("qr.image_label"))),
        field("invite", t("qr.link_label"), link),
        h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => void copy() } }, t("action.copy_link")),
        h("button", { attrs: { type: "button", class: "primary" }, on: { click: () => app.show(startScreen()) } }, t("action.continue")),
      );
    },
  };
}

export function startScreen(): Screen {
  return {
    async render(app: App) {
      return h(
        "main",
        null,
        screenHeader(t("start.title")),
        h("p", null, t("start.intro")),
        app.status.platform === "web" ? h("p", { attrs: { class: "notice" } }, t("start.no_network")) : null,
        h("button", { attrs: { type: "button", class: "primary" }, on: { click: () => app.show(addContactScreen()) } }, t("action.add_contact")),
        h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => app.show(homeScreen()) } }, t("action.later")),
      );
    },
  };
}

export function unlockScreen(): Screen {
  return {
    async render(app: App) {
      const pass = h("input", { attrs: { type: "password", autocomplete: "current-password", required: true } });
      const submit = async (ev: Event): Promise<void> => {
        ev.preventDefault();
        app.say(t("unlock.working"));
        try {
          await app.core.call("unlock", { passphrase: pass.value });
          app.status.locked = false;
          app.status.network = app.status.platform !== "web";
          await applyPrefs(app);
          app.say("");
          app.show(homeScreen());
        } catch (e) {
          pass.value = "";
          app.fail(e);
        }
      };
      return h(
        "main",
        null,
        screenHeader(t("unlock.title")),
        h("form", { on: { submit: (ev) => void submit(ev) } }, field("pass", t("field.passphrase"), pass), h("button", { attrs: { type: "submit", class: "primary" } }, t("action.unlock"))),
      );
    },
  };
}
