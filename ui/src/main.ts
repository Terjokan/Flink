// Entry point: connect to the core (Tauri IPC or the WebAssembly Worker), load strings,
// pick the first screen and poll the core for events.
import { ask, createApp, type App, type Screen } from "./app.js";
import { createTransport, type CallEvent } from "./core_api.js";
import { callScreen } from "./screens/call.js";
import { detectLang, setLang, t } from "./i18n.js";
import { friendsScreen } from "./screens/friends.js";
import { nameScreen, unlockScreen } from "./screens/onboarding.js";
import { applyLook } from "./screens/settings.js";
import { createCoreWorker } from "./trusted.js";

const POLL_MS = 1500;
const FAST_POLL_MS = 250;

async function start(): Promise<void> {
  const root = document.getElementById("app");
  const live = document.getElementById("live");
  if (!root || !live) return;
  const core = createTransport(createCoreWorker);
  const status = await core.call("status", {});
  const settings = status.account && !status.locked ? await core.call("get_settings", {}) : {};
  await setLang(detectLang(settings["lang"] ?? ""));
  applyLook(settings);
  document.title = t("app.title");
  const app = createApp(core, status, root, live);
  app.autoLock = Number(settings["auto_lock"] ?? 0);
  let screen: Screen = !status.account ? nameScreen() : status.locked ? unlockScreen() : friendsScreen();
  const show = app.show;
  app.show = (s: Screen) => {
    screen = s;
    show(s);
  };
  app.show(screen);
  // Without this, a dropped file or link would open in place of the app.
  const refuse = (ev: DragEvent): boolean => {
    const files = ev.dataTransfer?.types.includes("Files") ?? false;
    const writing = ev.target instanceof HTMLTextAreaElement || ev.target instanceof HTMLInputElement;
    if (files || !writing) ev.preventDefault();
    return files;
  };
  document.addEventListener("dragover", refuse);
  document.addEventListener("drop", (ev) => {
    const file = refuse(ev) ? ev.dataTransfer?.files[0] : undefined;
    if (file && !document.querySelector("dialog[open]")) {
      document.querySelector("[data-drop]")?.dispatchEvent(new CustomEvent("dropfile", { detail: file }));
    }
  });
  // The back button of a phone closes what is on top before it leaves the app.
  if (status.platform === "android") {
    const open = (): HTMLElement | null =>
      [...document.querySelectorAll<HTMLElement>("dialog[open]")].pop() ?? document.querySelector<HTMLElement>(".shell.show-main");
    let waiting = false;
    new MutationObserver(() => {
      if (open() && !waiting) {
        waiting = true;
        history.pushState(null, "");
      }
    }).observe(document.body, { subtree: true, childList: true, attributes: true, attributeFilter: ["class", "open"] });
    window.addEventListener("popstate", () => {
      waiting = false;
      const top = open();
      if (top instanceof HTMLDialogElement) top.dispatchEvent(new Event("cancel", { cancelable: true })) && top.close();
      else app.showList();
    });
  }
  let lastInput = Date.now();
  for (const kind of ["pointerdown", "pointermove", "keydown", "wheel"]) {
    document.addEventListener(kind, () => (lastInput = Date.now()), { capture: true, passive: true });
  }
  const poll = async (): Promise<void> => {
    const idle = Date.now() - lastInput;
    if (app.autoLock > 0 && app.status.password && !app.status.locked && !screen.fastPoll && idle > app.autoLock * 60000) {
      await app.lock(unlockScreen());
    }
    if (app.status.account && !app.status.locked) {
      try {
        const events = await core.call("events", {});
        const request = events.find((e) => e.kind === "contact_request");
        if (request) app.say(t("friends.new_request", { name: request.name }));
        if (events.some((e) => e.kind === "update")) {
          const u = await core.call("update_status", {});
          const ready = u.phase === "ready" ? (u.latest ?? "") : "";
          if (ready && ready !== app.updateReady) app.say(t("update.notice", { v: ready }));
          app.updateReady = ready;
        }
        const offers = events.filter((e): e is CallEvent => e.kind === "call" && e.signal === "offer");
        if (offers.length > 0 && !screen.fastPoll) void incomingCall(app, offers[0] as CallEvent);
        if (events.length > 0) {
          screen.onEvents?.(app, events);
          // Screens inside the shell always follow: the chat list shows every change.
          if (!screen.onEvents && screen.shell) app.refresh();
        }
      } catch {
        // The next poll tries again.
      }
    }
    setTimeout(() => void poll(), screen.fastPoll ? FAST_POLL_MS : POLL_MS);
  };
  void poll();
  // In the background the core notifies, and on a phone it goes to sleep.
  const visible = (): void => {
    if (status.platform !== "web") void core.call("visible", { on: !document.hidden }).catch(() => undefined);
  };
  document.addEventListener("visibilitychange", visible);
  visible();
  // Messages that came while the window was in the background count as read once it is seen.
  window.addEventListener("focus", () => {
    if (screen.shell) app.refresh();
  });
}

// An incoming call asks first; nothing is sent (no camera, no answer) until accepted.
async function incomingCall(app: App, offer: CallEvent): Promise<void> {
  const contacts = await app.core.call("contacts", {});
  const name = contacts.find((c) => c.id === offer.chat)?.name ?? "?";
  const choice = await ask(t("call.incoming_title"), [t("call.incoming_text", { name })], [
    { label: t("action.decline"), value: "no" },
    { label: t("action.answer_video"), value: "video" },
    { label: t("action.answer"), value: "yes", primary: true },
  ]);
  if (choice === "yes" || choice === "video") app.show(callScreen(offer.chat, name, offer, choice === "video"));
  else void app.core.call("call_hangup", { callId: offer.callId }).catch(() => undefined);
}

void start();
