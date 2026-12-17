// Settings: language and big text up front; everything else behind "advanced".
import { field, screenHeader, type App, type Screen } from "../app.js";
import type { UpdateStatus } from "../core_api.js";
import { h } from "../dom.js";
import { detectLang, setLang, t, type Lang } from "../i18n.js";
import { homeScreen } from "./home.js";

export function applyBigText(on: boolean): void {
  document.documentElement.classList.toggle("big-text", on);
}

// Language and text size from the stored settings (they can be read only once unlocked).
export async function applyPrefs(app: App): Promise<void> {
  const s = await app.core.call("get_settings", {});
  await setLang(detectLang(s["lang"] ?? ""));
  applyBigText(s["big_text"] === "1");
  document.title = t("app.title");
}

export function settingsScreen(): Screen {
  return {
    async render(app: App) {
      const s = await app.core.call("get_settings", {});
      const updates = await app.core.call("update_status", {}).catch((): UpdateStatus => ({ enabled: false }));
      // A quiet line, never a dialog: an old or missing manifest never blocks messaging.
      const updateLine = h(
        "p",
        { attrs: { class: "hint" } },
        !updates.enabled
          ? t("settings.updates_off")
          : updates.stale
            ? t("settings.updates_stale")
            : updates.latest_version
              ? t("settings.updates_latest", { v: updates.latest_version })
              : t("settings.updates_none"),
      );
      const save = async (key: string, value: string): Promise<void> => {
        try {
          await app.core.call("set_setting", { key, value });
          app.say(t("settings.saved"));
        } catch (e) {
          app.fail(e);
        }
      };
      const langSel = h("select", null, h("option", { attrs: { value: "de" } }, "Deutsch"), h("option", { attrs: { value: "en" } }, "English"));
      langSel.value = s["lang"] === "de" || s["lang"] === "en" ? s["lang"] : document.documentElement.lang;
      langSel.addEventListener("change", () => {
        void (async () => {
          await save("lang", langSel.value);
          await setLang(langSel.value as Lang);
          app.refresh();
        })();
      });
      const big = h("input", { attrs: { type: "checkbox", checked: s["big_text"] === "1" } });
      big.addEventListener("change", () => {
        applyBigText(big.checked);
        void save("big_text", big.checked ? "1" : "0");
      });
      const hide = h("input", { attrs: { type: "checkbox", checked: s["hide_my_ip"] === "1" } });
      hide.addEventListener("change", () => void save("hide_my_ip", hide.checked ? "1" : "0"));
      const keep = h(
        "select",
        null,
        h("option", { attrs: { value: "0" } }, t("settings.keep_forever")),
        h("option", { attrs: { value: "30" } }, t("settings.keep_days", { n: 30 })),
        h("option", { attrs: { value: "365" } }, t("settings.keep_days", { n: 365 })),
      );
      keep.value = s["retention_days"] ?? "0";
      keep.addEventListener("change", () => void save("retention_days", keep.value));
      const recovery = h("p", { attrs: { class: "recovery", "aria-live": "polite" } });
      const showRecovery = async (): Promise<void> => {
        try {
          recovery.textContent = (await app.core.call("recovery_code", {})).code;
        } catch (e) {
          app.fail(e);
        }
      };
      const check = (id: string, label: string, box: HTMLInputElement, hint?: string): HTMLElement => {
        box.id = id;
        return h("div", { attrs: { class: "field check" } }, box, h("label", { attrs: { for: id } }, label), hint ? h("p", { attrs: { class: "hint" } }, hint) : null);
      };
      return h(
        "main",
        null,
        screenHeader(t("settings.title"), () => app.show(homeScreen())),
        field("lang", t("settings.language"), langSel),
        check("big", t("settings.big_text"), big),
        h(
          "details",
          null,
          h("summary", null, t("settings.advanced")),
          field("keep", t("settings.retention"), keep, t("settings.retention_hint")),
          check("hide", t("settings.hide_my_ip"), hide, t("settings.hide_my_ip_hint")),
          h("h2", null, t("settings.recovery")),
          h("p", { attrs: { class: "hint" } }, t("settings.recovery_hint")),
          h("button", { attrs: { type: "button", class: "secondary" }, on: { click: () => void showRecovery() } }, t("action.show_recovery")),
          recovery,
          h("h2", null, t("settings.updates")),
          updateLine,
        ),
      );
    },
  };
}
