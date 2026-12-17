// Add a contact from an invite link (pasted or opened). The name in the link is untrusted
// and shown as plain text; the safety code is compared later in the contact's info screen.
import { field, screenHeader, type App, type Screen } from "../app.js";
import { h } from "../dom.js";
import { t } from "../i18n.js";
import { homeScreen } from "./home.js";

export function addContactScreen(): Screen {
  return {
    async render(app: App) {
      const link = h("textarea", { attrs: { rows: "4", spellcheck: "false", autocomplete: "off" } });
      const preview = h("p", { attrs: { class: "preview", "aria-live": "polite" } });
      const send = h("button", { attrs: { type: "submit", class: "primary", disabled: true } }, t("action.send_request"));
      // Only the answer to the newest input counts: typing sends one check per change, and an
      // older answer must not overwrite a newer one.
      let latest = 0;
      link.addEventListener("input", () => {
        void (async () => {
          const mine = ++latest;
          send.disabled = true;
          preview.textContent = "";
          if (!link.value.trim()) return;
          try {
            const p = await app.core.call("preview_invite", { link: link.value });
            if (mine !== latest) return;
            preview.textContent = t("add.preview", { name: p.name });
            send.disabled = false;
          } catch (e) {
            if (mine !== latest) return;
            preview.textContent = t("error.bad_invite");
          }
        })();
      });
      const submit = async (ev: Event): Promise<void> => {
        ev.preventDefault();
        app.say(t("add.sending"));
        try {
          await app.core.call("add_contact", { link: link.value });
          app.say(t("add.sent"));
          app.show(homeScreen());
        } catch (e) {
          app.fail(e);
        }
      };
      return h(
        "main",
        null,
        screenHeader(t("add.title"), () => app.show(homeScreen())),
        h("p", null, t("add.intro")),
        h("form", { on: { submit: (ev) => void submit(ev) } }, field("link", t("add.link_label"), link), preview, send),
      );
    },
  };
}
