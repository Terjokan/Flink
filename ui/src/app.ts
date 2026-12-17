// Screen switching, the live status region, human error messages and modal dialogs.
import { CoreError, type CoreTransport, type Status, type UiEvent } from "./core_api.js";
import { h } from "./dom.js";
import { t } from "./i18n.js";

export interface App {
  core: CoreTransport;
  status: Status;
  show(screen: Screen): void;
  refresh(): void;
  say(message: string): void;
  fail(e: unknown): void;
}

export interface Screen {
  render(app: App): Promise<HTMLElement>;
  // Called when the core reports new events while this screen is visible.
  onEvents?(app: App, events: UiEvent[]): void;
  // Poll the core more often (calls).
  fastPoll?: boolean;
}

export function createApp(core: CoreTransport, status: Status, root: HTMLElement, live: HTMLElement): App {
  let current: Screen | null = null;
  const app: App = {
    core,
    status,
    show(screen) {
      current = screen;
      void draw();
    },
    refresh() {
      void draw();
    },
    say(message) {
      notify(message, NOTICE_MS);
    },
    fail(e) {
      const code = e instanceof CoreError ? e.code : "failed";
      notify(t(`error.${code}`), ERROR_MS);
    },
  };
  // Notices fade after a while so an old one is not taken for news; errors stay longer.
  const NOTICE_MS = 8000;
  const ERROR_MS = 20000;
  let clearTimer: ReturnType<typeof setTimeout> | undefined;
  function notify(message: string, ms: number): void {
    live.textContent = message;
    if (clearTimer !== undefined) clearTimeout(clearTimer);
    clearTimer = message ? setTimeout(() => (live.textContent = ""), ms) : undefined;
  }
  async function draw(): Promise<void> {
    const screen = current;
    if (!screen) return;
    try {
      const view = await screen.render(app);
      if (screen !== current) return;
      root.replaceChildren(view);
      // Move focus to the screen heading so screen readers announce the change.
      const heading = view.querySelector<HTMLElement>("h1");
      if (heading) {
        heading.tabIndex = -1;
        heading.focus();
      }
    } catch (e) {
      app.fail(e);
    }
  }
  return app;
}

// A modal dialog with a message and buttons; resolves with the chosen button's value.
export function ask(title: string, body: (string | HTMLElement)[], buttons: { label: string; value: string; primary?: boolean }[]): Promise<string> {
  return new Promise((resolve) => {
    const dialog = h("dialog", { attrs: { "aria-labelledby": "dialog-title" } });
    const close = (v: string): void => {
      dialog.close();
      dialog.remove();
      resolve(v);
    };
    dialog.append(
      h("h2", { attrs: { id: "dialog-title" } }, title),
      ...body.map((b) => (typeof b === "string" ? h("p", null, b) : b)),
      h(
        "div",
        { attrs: { class: "actions" } },
        ...buttons.map((b) =>
          h("button", { attrs: { type: "button", class: b.primary ? "primary" : "secondary" }, on: { click: () => close(b.value) } }, b.label),
        ),
      ),
    );
    dialog.addEventListener("cancel", () => close("cancel"));
    document.body.append(dialog);
    dialog.showModal();
  });
}

export function screenHeader(title: string, back?: () => void): HTMLElement {
  return h(
    "header",
    null,
    back ? h("button", { attrs: { type: "button", class: "back", "aria-label": t("action.back") }, on: { click: back } }, "←") : null,
    h("h1", null, title),
  );
}

export function field(id: string, label: string, input: HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement, hint?: string): HTMLElement {
  input.id = id;
  const hintEl = hint ? h("p", { attrs: { class: "hint", id: `${id}-hint` } }, hint) : null;
  if (hintEl) input.setAttribute("aria-describedby", `${id}-hint`);
  return h("div", { attrs: { class: "field" } }, h("label", { attrs: { for: id } }, label), input, hintEl);
}
