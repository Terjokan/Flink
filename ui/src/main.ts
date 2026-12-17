// Entry point: connect to the core (Tauri IPC or the WebAssembly Worker), load strings,
// pick the first screen and poll the core for events.
import { createApp, type Screen } from "./app.js";
import { createTransport } from "./core_api.js";
import { detectLang, setLang, t } from "./i18n.js";
import { homeScreen } from "./screens/home.js";
import { nameScreen, unlockScreen } from "./screens/onboarding.js";
import { applyBigText } from "./screens/settings.js";
import { createCoreWorker } from "./trusted.js";

const POLL_MS = 1500;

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
  setInterval(() => {
    if (!app.status.account || app.status.locked) return;
    void core
      .call("events", {})
      .then((events) => {
        if (events.length === 0) return;
        if (events.some((e) => e.kind === "contact_request")) app.say(t("home.new_request"));
        screen.onEvents?.(app);
      })
      .catch(() => undefined);
  }, POLL_MS);
}

void start();
