// Screen switching, the data every screen shares, notices, human error messages and dialogs.
import { CoreError, type ChatSummary, type Contact, type CoreTransport, type Group, type Hex, type NetworkStatus, type Profile, type Status, type UiEvent } from "./core_api.js";
import { h, icon, type Child } from "./dom.js";
import { t } from "./i18n.js";
import { createShell, type Shell } from "./shell.js";

// What the chat list and most screens need; read again after every event.
export interface AppData {
  profile: Profile;
  contacts: Contact[];
  groups: Group[];
  chats: Map<Hex, ChatSummary>;
  // null in the browser, which has no network yet.
  network: NetworkStatus | null;
}

export interface App {
  core: CoreTransport;
  status: Status;
  data: AppData;
  // Minutes without input until the app locks itself (0: never).
  autoLock: number;
  // Version of an update that waits for a restart.
  updateReady: string;
  // Closes the account and forgets everything shown so far.
  lock(screen: Screen): Promise<void>;
  show(screen: Screen): void;
  refresh(): void;
  // Redraws the chat list from `data` (after a screen changed it).
  updateShell(): void;
  // Leaves the current chat on small windows, where only one column fits.
  showList(): void;
  say(message: string): void;
  fail(e: unknown): void;
}

export interface Screen {
  render(app: App): Promise<HTMLElement>;
  // Shown inside the shell (servers, chat list, own account). Others fill the window.
  shell?: boolean;
  // Marks the entry in the chat list: a chat id or "friends".
  key?: string;
  // Called when the core reports new events while this screen is visible.
  onEvents?(app: App, events: UiEvent[]): void;
  // Poll the core more often (calls).
  fastPoll?: boolean;
}

const EMPTY: AppData = { profile: { name: "", accountId: "", inviteLink: "" }, contacts: [], groups: [], chats: new Map(), network: null };

export async function loadData(core: CoreTransport, platform: Status["platform"]): Promise<AppData> {
  const [profile, contacts, groups, chats, network] = await Promise.all([
    core.call("profile", {}),
    core.call("contacts", {}),
    core.call("groups", {}),
    core.call("chat_list", {}),
    platform !== "web" ? core.call("network_status", {}) : Promise.resolve(null),
  ]);
  return { profile, contacts, groups, chats: new Map(chats.map((c) => [c.id, c])), network };
}

export function createApp(core: CoreTransport, status: Status, root: HTMLElement, live: HTMLElement): App {
  let current: Screen | null = null;
  let shell: Shell | null = null;
  let drawing = 0;
  const app: App = {
    core,
    status,
    data: EMPTY,
    autoLock: 0,
    updateReady: "",
    async lock(screen) {
      try {
        await core.call("lock", {});
      } catch (e) {
        return app.fail(e);
      }
      // Names and messages leave the page too, not only the core.
      document.body.append(live);
      for (const d of document.querySelectorAll("dialog")) d.remove();
      live.textContent = "";
      status.locked = true;
      app.data = EMPTY;
      shell = null;
      root.replaceChildren();
      app.show(screen);
    },
    show(screen) {
      current = screen;
      void draw(true);
    },
    refresh() {
      void draw(false);
    },
    updateShell() {
      shell?.update(app, current?.key ?? "");
    },
    showList() {
      shell?.showList();
    },
    say(message) {
      notify(message, NOTICE_MS, false);
    },
    fail(e) {
      const code = e instanceof CoreError ? e.code : "failed";
      const web = code === "network_unavailable" && status.platform === "web";
      notify(t(web ? "error.network_web" : `error.${code}`), ERROR_MS, true);
    },
  };
  // Notices fade after a while so an old one is not taken for news; errors stay longer.
  const NOTICE_MS = 6000;
  const ERROR_MS = 15000;
  let clearTimer: ReturnType<typeof setTimeout> | undefined;
  function notify(message: string, ms: number, error: boolean): void {
    live.textContent = message;
    live.classList.toggle("error", error);
    // Open dialogs cover the page, so the notice moves into the newest one.
    const open = document.querySelectorAll("dialog[open]");
    (open[open.length - 1] ?? document.body).append(live);
    if (clearTimer !== undefined) clearTimeout(clearTimer);
    clearTimer = message ? setTimeout(() => (live.textContent = ""), ms) : undefined;
  }
  async function draw(isNew: boolean): Promise<void> {
    const screen = current;
    if (!screen) return;
    const mine = ++drawing;
    try {
      if (status.account && !status.locked) app.data = await loadData(core, status.platform);
      const view = await screen.render(app);
      if (screen !== current || (mine !== drawing && !isNew)) return;
      let place = root;
      if (screen.shell) {
        shell ??= createShell(app);
        if (root.firstElementChild !== shell.root) root.replaceChildren(shell.root);
        shell.update(app, screen.key ?? "");
        if (isNew) shell.showMain();
        place = shell.main;
      }
      // A screen may keep its element and only update it: focus and a half-typed text survive.
      if (place.firstElementChild !== view) place.replaceChildren(view);
      if (!isNew) return;
      // Move focus so the keyboard and screen readers follow the change.
      const target = view.querySelector<HTMLElement>("[data-autofocus]") ?? view.querySelector<HTMLElement>("h1");
      if (target?.tagName === "H1") target.tabIndex = -1;
      target?.focus();
    } catch (e) {
      app.fail(e);
    }
  }
  return app;
}

export interface Modal {
  root: HTMLDialogElement;
  close(): void;
}

// A dialog with its own content. Closes with Escape, the cross, or a click beside it.
export function modal(title: string, body: Child[], onClose?: () => void): Modal {
  const root = h("dialog", { attrs: { "aria-labelledby": "dialog-title" } });
  const close = (): void => {
    if (!root.isConnected) return;
    // The notice may be inside this dialog: keep it on the page.
    const live = root.querySelector("#live");
    if (live) document.body.append(live);
    root.close();
    root.remove();
    onClose?.();
  };
  root.append(
    h(
      "div",
      { attrs: { class: "dialog-body" } },
      h("header", null, h("h2", { attrs: { id: "dialog-title" } }, title), iconButton("close", t("action.close"), close)),
      ...body.filter((c): c is Node | string => Boolean(c)),
    ),
  );
  root.addEventListener("cancel", (ev) => {
    ev.preventDefault();
    close();
  });
  root.addEventListener("mousedown", (ev) => {
    if (ev.target === root) close();
  });
  document.body.append(root);
  root.showModal();
  root.querySelector<HTMLElement>("[data-autofocus]")?.focus();
  return { root, close };
}

// A question with buttons; resolves with the chosen button's value ("cancel" when closed).
export function ask(title: string, body: (string | HTMLElement)[], buttons: { label: string; value: string; primary?: boolean; danger?: boolean }[]): Promise<string> {
  return new Promise((resolve) => {
    let answer = "cancel";
    const box = modal(
      title,
      [
        ...body.map((b) => (typeof b === "string" ? h("p", null, b) : b)),
        h(
          "div",
          { attrs: { class: "actions" } },
          ...buttons.map((b) =>
            button(b.label, b.danger ? "danger" : b.primary ? "primary" : "secondary", () => {
              answer = b.value;
              box.close();
            }),
          ),
        ),
      ],
      () => resolve(answer),
    );
  });
}

export type ButtonKind = "primary" | "secondary" | "danger" | "ghost";

export function button(label: string, kind: ButtonKind, click: () => void, iconName?: string): HTMLButtonElement {
  return h("button", { attrs: { type: "button", class: kind }, on: { click } }, iconName ? icon(iconName) : null, h("span", null, label));
}

export function submitButton(label: string): HTMLButtonElement {
  return h("button", { attrs: { type: "submit", class: "primary" } }, label);
}

export function iconButton(name: string, label: string, click: () => void): HTMLButtonElement {
  return h("button", { attrs: { type: "button", class: "icon-button", "aria-label": label, title: label }, on: { click } }, icon(name));
}

// Runs an action with its button switched off, so a slow answer cannot be asked for twice.
export async function busy(btn: HTMLButtonElement, action: () => Promise<void>): Promise<void> {
  btn.disabled = true;
  btn.classList.add("busy");
  try {
    await action();
  } finally {
    btn.disabled = false;
    btn.classList.remove("busy");
  }
}

export function autofocus<E extends HTMLElement>(el: E): E {
  el.dataset["autofocus"] = "1";
  return el;
}

export function field(id: string, label: string, input: HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement, hint?: string): HTMLElement {
  input.id = id;
  const hintEl = hint ? h("p", { attrs: { class: "hint", id: `${id}-hint` } }, hint) : null;
  if (hintEl) input.setAttribute("aria-describedby", `${id}-hint`);
  return h("div", { attrs: { class: "field" } }, h("label", { attrs: { for: id } }, label), input, hintEl);
}

export async function copyText(app: App, value: string, source?: HTMLTextAreaElement | HTMLInputElement): Promise<void> {
  try {
    await navigator.clipboard.writeText(value);
    app.say(t("copy.done"));
  } catch {
    source?.select();
    app.say(t("copy.manually"));
  }
}

// A round picture made from the name: initials on one of eight colours chosen by the id.
export function avatar(name: string, id: string, size: "small" | "medium" | "large" = "medium"): HTMLElement {
  const words = name.split(/\s+/).filter((w) => /^[\p{L}\p{N}\p{Extended_Pictographic}]/u.test(w));
  const first = [...(words[0] ?? "?")][0] ?? "?";
  const second = words.length > 1 ? [...(words[words.length - 1] ?? "")][0] ?? "" : "";
  const colour = (parseInt(id.slice(0, 6), 16) || 0) % 8;
  return h("span", { attrs: { class: `avatar ${size} colour-${colour}`, "aria-hidden": "true" } }, (first + second).toUpperCase());
}
