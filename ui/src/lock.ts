// The app lock: password, emergency code, locking now. The page never says whether an
// emergency code is set, and both codes follow the same length rule.
import { ask, busy, button, field, submitButton, type App } from "./app.js";
import type { CommandName, RequestOf } from "./core_api.js";
import { h, icon, type Child } from "./dom.js";
import { t } from "./i18n.js";
import { unlockScreen } from "./screens/onboarding.js";

export const MIN_CODE = 8;

function secret(kind: "current-password" | "new-password"): HTMLInputElement {
  return h("input", { attrs: { type: "password", autocomplete: kind, required: true } });
}

// New code and its repetition; null (with a notice) when they cannot be used.
function chosen(app: App, a: HTMLInputElement, b: HTMLInputElement): string | null {
  if ([...a.value].length < MIN_CODE) app.say(t("setup.passphrase_short", { n: MIN_CODE }));
  else if (a.value !== b.value) app.say(t("setup.passphrase_mismatch"));
  else return a.value;
  return null;
}

export function lockPanel(app: App, autoLock: HTMLElement | null): (HTMLElement | null)[] {
  const run = async <C extends CommandName>(btn: HTMLButtonElement, cmd: C, req: RequestOf<C>, done: string, inputs: HTMLInputElement[]): Promise<void> => {
    await busy(btn, async () => {
      try {
        await app.core.call(cmd, req);
        if (cmd === "set_password") app.status.password = true;
        if (cmd === "remove_password") app.status.password = false;
        for (const i of inputs) i.value = "";
        app.say(done);
        app.refresh();
      } catch (e) {
        app.fail(e);
      }
    });
  };
  const form = (submit: () => void, ...body: Child[]): HTMLFormElement =>
    h("form", { attrs: { autocomplete: "off" }, on: { submit: (ev) => (ev.preventDefault(), submit()) } }, ...body);

  const now = secret("current-password");
  const next = secret("new-password");
  const again = secret("new-password");
  const save = submitButton(t(app.status.password ? "lock.change" : "lock.set"));
  const passwordForm = form(
    () => {
      const password = chosen(app, next, again);
      if (password !== null) void run(save, "set_password", { current: now.value, password }, t("lock.saved"), [now, next, again]);
    },
    app.status.password ? field("lock-now", t("lock.current"), now) : null,
    field("lock-new", t("lock.new"), next, t("lock.new_hint", { n: MIN_CODE })),
    field("lock-again", t("lock.repeat"), again),
    save,
  );
  if (!app.status.password) {
    return [h("section", { attrs: { class: "card" } }, h("h2", null, icon("lock"), t("lock.title")), h("p", { attrs: { class: "hint" } }, t("lock.off_text")), passwordForm)];
  }

  const own = secret("current-password");
  const code = secret("new-password");
  const code2 = secret("new-password");
  const set = submitButton(t("lock.emergency_set"));
  const clear: HTMLButtonElement = button(t("lock.emergency_clear"), "ghost", () => {
    if (own.value) void run(clear, "set_duress", { current: own.value, code: "" }, t("lock.emergency_cleared"), [own, code, code2]);
    else own.focus();
  });
  const emergencyForm = form(
    () => {
      const value = chosen(app, code, code2);
      if (value === null) return;
      void (async () => {
        const sure = await ask(t("lock.emergency_title"), [t("lock.emergency_sure")], [
          { label: t("action.cancel"), value: "no" },
          { label: t("lock.emergency_set"), value: "yes", danger: true },
        ]);
        if (sure === "yes") await run(set, "set_duress", { current: own.value, code: value }, t("lock.emergency_saved"), [own, code, code2]);
      })();
    },
    field("duress-own", t("lock.current"), own),
    field("duress-code", t("lock.emergency_code"), code, t("lock.new_hint", { n: MIN_CODE })),
    field("duress-again", t("lock.emergency_repeat"), code2),
    h("div", { attrs: { class: "actions" } }, clear, set),
  );

  const last = secret("current-password");
  const off = submitButton(t("lock.remove"));
  return [
    h(
      "section",
      { attrs: { class: "card" } },
      h("h2", null, icon("lock"), t("lock.title")),
      h("p", { attrs: { class: "hint" } }, t("lock.on_text")),
      button(t("lock.now"), "primary", () => void app.lock(unlockScreen()), "lock"),
      autoLock,
      h("details", null, h("summary", null, t("lock.change")), passwordForm),
      h("details", null, h("summary", null, t("lock.remove")), h("p", { attrs: { class: "hint" } }, t("lock.remove_hint")), form(() => void run(off, "remove_password", { current: last.value }, t("lock.removed"), [last]), field("lock-off", t("lock.current"), last), off)),
    ),
    h(
      "section",
      { attrs: { class: "card" } },
      h("h2", null, icon("shield"), t("lock.emergency_title")),
      h("p", null, t("lock.emergency_text")),
      h("p", { attrs: { class: "hint" } }, t("lock.emergency_limits")),
      h("details", null, h("summary", null, t("lock.emergency_open")), emergencyForm),
    ),
  ];
}
