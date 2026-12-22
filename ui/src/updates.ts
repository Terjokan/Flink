// The state of updates in plain words. An old or missing manifest is a quiet line, never a
// dialog: it does not stop messaging.
import { busy, button, type App } from "./app.js";
import type { UpdateStatus } from "./core_api.js";
import { h } from "./dom.js";
import { t } from "./i18n.js";

const FOLLOW_MS = 1500;

export function updatesPanel(app: App): HTMLElement {
  const box = h("section", { attrs: { class: "card", "aria-live": "polite" } });
  let drawn = "";

  const act = (label: string, kind: "primary" | "secondary", run: () => Promise<void>): HTMLButtonElement => {
    const b: HTMLButtonElement = button(label, kind, () => {
      void busy(b, async () => {
        try {
          await run();
        } catch (e) {
          app.fail(e);
        }
      });
    });
    return b;
  };
  const install = async (): Promise<void> => {
    const done = await app.core.call("update_install", {});
    app.say(done.installing ? t("update.installing") : done.restart ? t("update.restarting") : t("update.saved", { name: done.saved ?? "" }));
  };

  function draw(u: UpdateStatus): void {
    const state = JSON.stringify(u);
    if (state === drawn) return;
    drawn = state;
    const v = u.latest ?? "";
    const parts: (HTMLElement | string)[] = [h("h2", null, t("update.version", { v: u.version }))];
    const line = (key: string): HTMLElement => h("p", null, t(key, { v }));
    const check = act(t("update.check"), "secondary", async () => {
      draw(await app.core.call("update_check", {}));
      app.say(t("update.checked"));
    });
    if (!u.enabled) parts.push(h("p", { attrs: { class: "hint" } }, t("update.off")));
    else if (u.phase === "ready") {
      parts.push(line("update.ready"), act(t("update.install"), "primary", install));
    } else if (u.phase === "loading") {
      const bar = h("progress", { attrs: { "aria-label": t("update.loading", { v }) } });
      bar.max = 100;
      bar.value = u.progress ?? 0;
      parts.push(line("update.loading"), bar);
    } else if (u.phase === "available" || u.phase === "failed") {
      parts.push(line(u.phase === "failed" ? "update.failed" : "update.available"));
      parts.push(act(t(u.phase === "failed" ? "update.again" : "action.download"), "primary", async () => draw(await app.core.call("update_download", {}))));
    } else parts.push(line(u.stale ? "update.stale" : u.latest ? "update.current" : "update.none"), check);
    if (u.enabled && u.critical) parts.splice(1, 0, h("p", { attrs: { class: "problem" } }, t("update.critical")));
    if (u.sha256) {
      parts.push(
        h(
          "details",
          null,
          h("summary", null, t("update.proof")),
          h("p", null, t("update.signers", { n: (u.signers ?? []).join(", ") })),
          h("p", { attrs: { class: "address" } }, `SHA-256 ${u.sha256}`),
        ),
      );
    }
    box.replaceChildren(...parts);
  }

  const follow = async (first: boolean): Promise<void> => {
    if (!first && !box.isConnected) return;
    try {
      draw(await app.core.call("update_status", {}));
    } catch {
      // The next round tries again.
    }
    setTimeout(() => void follow(false), FOLLOW_MS);
  };
  void follow(true);
  return box;
}
