// Safety code comparison (plain words: "safety code", not "fingerprint").
import { screenHeader, type App, type Screen } from "../app.js";
import { h } from "../dom.js";
import { t } from "../i18n.js";
import { chatScreen } from "./chat.js";

export function safetyScreen(id: string, name: string): Screen {
  return {
    async render(app: App) {
      const { code } = await app.core.call("safety_code", { id });
      const groups = code.match(/\d{5}/g) ?? [code];
      const verify = async (): Promise<void> => {
        try {
          await app.core.call("mark_verified", { id });
          app.say(t("safety.verified", { name }));
          app.show(chatScreen(id, name, false));
        } catch (e) {
          app.fail(e);
        }
      };
      return h(
        "main",
        null,
        screenHeader(t("safety.title", { name }), () => app.show(chatScreen(id, name, false))),
        h("p", null, t("safety.intro", { name })),
        h("p", { attrs: { class: "safety-code", "aria-label": t("safety.code_label") } }, ...groups.map((g) => h("span", null, g))),
        h("button", { attrs: { type: "button", class: "primary" }, on: { click: () => void verify() } }, t("action.codes_match")),
        h("p", { attrs: { class: "hint" } }, t("safety.mismatch", { name })),
      );
    },
  };
}
