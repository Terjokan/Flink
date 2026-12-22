// The connection to other people in plain steps: run the server in this app, or use one that
// exists already. Used in the settings; the first start offers the same as three choices.
import { ask, busy, button, copyText, field, submitButton, type App } from "./app.js";
import type { NetworkStatus } from "./core_api.js";
import { h, icon } from "./dom.js";
import { t } from "./i18n.js";

export function addServerForm(app: App, done: (n: NetworkStatus) => void): HTMLFormElement {
  const address = h("input", { attrs: { type: "text", autocomplete: "off", spellcheck: "false", placeholder: "/ip4/…/tcp/4001/p2p/…" } });
  const join = submitButton(t("net.join"));
  const submit = (ev: Event): void => {
    ev.preventDefault();
    if (!address.value.trim()) return;
    void busy(join, async () => {
      app.say(t("net.joining"));
      try {
        const n = await app.core.call("add_server", { address: address.value });
        address.value = "";
        app.say(t("net.joined"));
        done(n);
      } catch (e) {
        app.fail(e);
      }
    });
  };
  return h("form", { on: { submit } }, field("server", t("net.address_label"), address, t("net.address_hint")), join);
}

function hostCard(app: App, n: NetworkStatus): HTMLElement {
  const toggle = button(n.hosting ? t("net.host_stop") : t("net.host_start"), n.hosting ? "secondary" : "primary", () => {
    void (async () => {
      if (n.hosting) {
        const sure = await ask(t("net.host_stop_title"), [t("net.host_stop_text")], [
          { label: t("action.cancel"), value: "no" },
          { label: t("net.host_stop"), value: "yes", danger: true },
        ]);
        if (sure !== "yes") return;
      }
      await busy(toggle, async () => {
        try {
          await app.core.call(n.hosting ? "host_stop" : "host_start", {});
          app.refresh();
        } catch (e) {
          app.fail(e);
        }
      });
    })();
  });
  const card = h("section", { attrs: { class: "card" } }, h("h2", null, icon("laptop"), t("net.host_title")), h("p", { attrs: { class: "hint" } }, t("net.host_text")), toggle);
  if (!n.hosting) return card;
  const host = h("input", { attrs: { type: "text", autocomplete: "off", spellcheck: "false", placeholder: "chat.example.org" } });
  host.value = n.publicHost;
  const saveHost = (ev: Event): void => {
    ev.preventDefault();
    app.core
      .call("set_public_host", { host: host.value })
      .then(() => {
        app.say(t("settings.saved"));
        app.refresh();
      })
      .catch((e: unknown) => app.fail(e));
  };
  card.append(
    h(
      "div",
      { attrs: { class: "stack" } },
      h("h3", null, t("net.your_address")),
      n.hostAddresses.length === 0 ? h("p", { attrs: { class: "hint" } }, t("net.no_address")) : "",
      ...n.hostAddresses.map((a) => h("div", { attrs: { class: "copy-line" } }, h("code", { attrs: { class: "address" } }, a), button(t("action.copy"), "secondary", () => void copyText(app, a), "copy"))),
    ),
    h(
      "details",
      { attrs: { open: n.publicHost !== "" } },
      h("summary", null, t("net.internet_title")),
      h("p", null, t("net.internet_text", { port: n.hostPort ?? 4001 })),
      h("form", { on: { submit: saveHost } }, field("public", t("net.public_label"), host, t("net.public_hint")), submitButton(t("action.save"))),
    ),
  );
  return card;
}

function helpCard(n: NetworkStatus, switches: HTMLElement[]): HTMLElement {
  return h(
    "section",
    { attrs: { class: "card" } },
    h("h2", null, icon("users"), t("net.help_title")),
    h("p", null, t(`net.help_${n.helping}`)),
    h("p", { attrs: { class: "hint" } }, t("net.help_known", { n: n.members })),
    ...switches,
  );
}

export function connectionPanel(app: App, helpSwitches: HTMLElement[]): HTMLElement {
  const n = app.data.network;
  if (!n) return h("div", { attrs: { class: "stack" } }, h("p", { attrs: { class: "callout" } }, t("net.web_text")));
  const remove = async (id: string): Promise<void> => {
    try {
      await app.core.call("remove_server", { id });
      app.refresh();
    } catch (e) {
      app.fail(e);
    }
  };
  return h(
    "div",
    { attrs: { class: "stack" } },
    h(
      "div",
      { attrs: { class: n.online ? "status-line on" : "status-line" } },
      h("strong", null, n.online ? t("net.online") : t("net.offline")),
      h("p", { attrs: { class: "hint" } }, n.online ? t("net.online_text") : n.servers.length ? t("net.retrying") : t("net.offline_text")),
    ),
    // A phone sleeps and changes its address: it cannot be a server.
    app.status.platform === "android" ? "" : helpCard(n, helpSwitches),
    app.status.platform === "android" ? "" : hostCard(app, n),
    h(
      "section",
      { attrs: { class: "card" } },
      h("h2", null, icon("server"), t("net.servers_title")),
      h("p", { attrs: { class: "hint" } }, t("net.servers_text")),
      n.servers.length
        ? h(
            "ul",
            { attrs: { class: "servers" } },
            ...n.servers.map((s) =>
              h(
                "li",
                null,
                h("span", { attrs: { class: s.online ? "state on" : "state" } }, s.online ? t("net.server_up") : t("net.server_down")),
                h("code", { attrs: { class: "address" } }, s.address),
                s.removable ? button(t("action.remove"), "ghost", () => void remove(s.id)) : null,
              ),
            ),
          )
        : null,
      addServerForm(app, () => app.refresh()),
    ),
  );
}
