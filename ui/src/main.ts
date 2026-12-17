// Entry point: connect to the core (Tauri IPC or the WebAssembly Worker), load strings,
// pick the first screen and poll the core for events.
import { ask, createApp, type App, type Screen } from "./app.js";
import { createTransport, type CallEvent } from "./core_api.js";
import { callScreen } from "./screens/call.js";
import { detectLang, setLang, t } from "./i18n.js";
import { homeScreen } from "./screens/home.js";
import { nameScreen, unlockScreen } from "./screens/onboarding.js";
import { applyBigText } from "./screens/settings.js";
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
  applyBigText(settings["big_text"] === "1");
  document.title = t("app.title");
  const app = createApp(core, status, root, live);
  let screen: Screen = !status.account ? nameScreen() : status.locked ? unlockScreen() : homeScreen();
  const show = app.show;
  app.show = (s: Screen) => {
    screen = s;
    show(s);
  };
  app.show(screen);
  const poll = async (): Promise<void> => {
    if (app.status.account && !app.status.locked) {
      try {
        const events = await core.call("events", {});
        if (events.some((e) => e.kind === "contact_request")) app.say(t("home.new_request"));
        const offers = events.filter((e): e is CallEvent => e.kind === "call" && e.signal === "offer");
        if (offers.length > 0 && !screen.fastPoll) void incomingCall(app, offers[0] as CallEvent);
        if (events.length > 0) screen.onEvents?.(app, events);
      } catch {
        // The next poll tries again.
      }
    }
    setTimeout(() => void poll(), screen.fastPoll ? FAST_POLL_MS : POLL_MS);
  };
  void poll();
}

// An incoming call asks first; nothing is sent (no camera, no answer) until accepted.
async function incomingCall(app: App, offer: CallEvent): Promise<void> {
  const contacts = await app.core.call("contacts", {});
  const name = contacts.find((c) => c.id === offer.chat)?.name ?? "?";
  const choice = await ask(t("call.incoming_title"), [t("call.incoming_text", { name })], [
    { label: t("action.decline"), value: "no" },
    { label: t("action.answer"), value: "yes", primary: true },
  ]);
  if (choice === "yes") app.show(callScreen(offer.chat, name, offer));
  else void app.core.call("call_hangup", { callId: offer.callId }).catch(() => undefined);
}

void start();
