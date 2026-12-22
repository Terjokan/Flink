// Small tasks that open above the current screen: invite, add a friend, new group, safety code.
import { autofocus, avatar, busy, button, copyText, field, modal, submitButton, type App } from "./app.js";
import type { Hex, Qr } from "./core_api.js";
import { h } from "./dom.js";
import { t } from "./i18n.js";
import { chatScreen } from "./screens/chat.js";
import { friendsScreen } from "./screens/friends.js";
import { settingsScreen } from "./screens/settings.js";

function drawQr(qr: Qr, label: string): HTMLCanvasElement {
  const scale = 4;
  const quiet = 4;
  const size = (qr.width + quiet * 2) * scale;
  const canvas = h("canvas", { attrs: { width: String(size), height: String(size), role: "img", "aria-label": label } });
  const ctx = canvas.getContext("2d");
  if (!ctx) return canvas;
  ctx.fillStyle = "#fff";
  ctx.fillRect(0, 0, size, size);
  ctx.fillStyle = "#000";
  qr.modules.forEach((dark, i) => {
    if (!dark) return;
    const x = (i % qr.width) + quiet;
    const y = Math.floor(i / qr.width) + quiet;
    ctx.fillRect(x * scale, y * scale, scale, scale);
  });
  return canvas;
}

// The own invite: a link to copy, the QR code on request. Used by the dialog and by the setup.
export function inviteBox(app: App): HTMLElement {
  const { profile, network } = app.data;
  const link = h("textarea", { attrs: { readonly: true, rows: "3", spellcheck: "false" } });
  link.value = profile.inviteLink;
  link.addEventListener("focus", () => link.select());
  const qrPlace = h("div", { attrs: { class: "qr" } });
  const qr = h("details", null, h("summary", null, t("invite.show_qr")), qrPlace);
  qr.addEventListener("toggle", () => {
    if (!qr.open || qrPlace.firstChild) return;
    app.core
      .call("invite_qr", {})
      .then((code) => qrPlace.replaceChildren(drawQr(code, t("invite.qr_label"))))
      .catch((e: unknown) => app.fail(e));
  });
  const reach = network?.hosting && !network.publicHost && network.helping !== "member" ? h("p", { attrs: { class: "hint" } }, t("invite.home_only")) : null;
  return h(
    "div",
    { attrs: { class: "stack" } },
    field("invite", t("invite.link_label"), link),
    autofocus(button(t("action.copy_link"), "primary", () => void copyText(app, profile.inviteLink, link), "copy")),
    reach,
    qr,
  );
}

export function inviteDialog(app: App): void {
  const offline = app.data.network !== null && !app.data.network.online;
  const box = modal(t("invite.title"), [
    h("p", null, t("invite.intro")),
    offline
      ? h(
          "div",
          { attrs: { class: "callout" } },
          h("p", null, t("invite.offline")),
          button(t("net.set_up"), "secondary", () => {
            box.close();
            app.show(settingsScreen("connection"));
          }),
        )
      : null,
    inviteBox(app),
    h("p", { attrs: { class: "divider" } }, t("invite.or")),
    button(t("add.have_link"), "secondary", () => {
      box.close();
      addFriendDialog(app);
    }, "mail"),
  ]);
}

// Paste an invite, see whose it is, send the request. `done` runs after it was sent.
export function addFriendForm(app: App, done: () => void): HTMLFormElement {
  const link = autofocus(h("textarea", { attrs: { rows: "4", spellcheck: "false", autocomplete: "off", placeholder: "flink:invite/…" } }));
  const preview = h("div", { attrs: { class: "preview", "aria-live": "polite" } });
  const send = submitButton(t("action.send_request"));
  send.disabled = true;
  // Only the answer to the newest input counts: typing sends one check per change, and an
  // older answer must not overwrite a newer one.
  let latest = 0;
  const check = async (): Promise<void> => {
    const mine = ++latest;
    send.disabled = true;
    preview.replaceChildren();
    if (!link.value.trim()) return;
    try {
      const p = await app.core.call("preview_invite", { link: link.value });
      if (mine !== latest) return;
      const own = p.accountId === app.data.profile.accountId;
      const servers = p.servers ?? [];
      preview.replaceChildren(
        h(
          "div",
          { attrs: { class: "person" } },
          avatar(p.name, p.accountId),
          h("div", null, h("p", { attrs: { class: "name" } }, p.name), h("p", { attrs: { class: "hint" } }, own ? t("add.own") : t("add.preview"))),
        ),
        // The invite can name servers: say so before connecting to them.
        !own && servers.length
          ? h("details", null, h("summary", null, t("add.servers")), h("p", { attrs: { class: "hint" } }, t("add.servers_hint")), ...servers.map((s) => h("p", { attrs: { class: "address" } }, s)))
          : "",
      );
      send.disabled = own;
    } catch {
      if (mine === latest) preview.replaceChildren(h("p", { attrs: { class: "problem" } }, t("error.bad_invite")));
    }
  };
  link.addEventListener("input", () => void check());
  const submit = (ev: Event): void => {
    ev.preventDefault();
    if (send.disabled) return;
    void busy(send, async () => {
      app.say(t("add.sending"));
      try {
        await app.core.call("add_contact", { link: link.value });
        app.say(t("add.sent"));
        done();
      } catch (e) {
        app.fail(e);
      }
    });
  };
  return h("form", { on: { submit } }, field("link", t("add.link_label"), link, t("add.hint")), preview, send);
}

export function addFriendDialog(app: App): void {
  const box = modal(t("add.title"), [
    addFriendForm(app, () => {
      box.close();
      app.show(friendsScreen());
    }),
  ]);
}

export function newGroupDialog(app: App): void {
  const people = app.data.contacts.filter((c) => c.state === "accepted");
  if (people.length === 0) {
    const box = modal(t("group.title"), [
      h("p", null, t("group.no_contacts")),
      button(t("action.invite"), "primary", () => {
        box.close();
        inviteDialog(app);
      }, "user-plus"),
    ]);
    return;
  }
  const title = autofocus(h("input", { attrs: { type: "text", maxlength: "64", required: true, autocomplete: "off" } }));
  const boxes = people.map((c) => {
    const tick = h("input", { attrs: { type: "checkbox", value: c.id, id: `m-${c.id}` } });
    return { tick, row: h("li", null, h("label", { attrs: { for: `m-${c.id}` } }, avatar(c.name, c.id, "small"), h("span", { attrs: { class: "name" } }, c.name), tick)) };
  });
  const create = submitButton(t("action.create_group"));
  const submit = (ev: Event): void => {
    ev.preventDefault();
    const members = boxes.filter((b) => b.tick.checked).map((b) => b.tick.value);
    const name = title.value.trim();
    if (!name || members.length === 0) return app.say(t("group.missing"));
    void busy(create, async () => {
      try {
        const { id } = await app.core.call("create_group", { title: name, members });
        box.close();
        app.show(chatScreen(id, name, true));
      } catch (e) {
        app.fail(e);
      }
    });
  };
  const box = modal(t("group.title"), [
    h(
      "form",
      { on: { submit } },
      field("title", t("group.name"), title),
      h("fieldset", null, h("legend", null, t("group.members")), h("ul", { attrs: { class: "pick" } }, ...boxes.map((b) => b.row))),
      create,
    ),
  ]);
}

// Safety code comparison (plain words: "safety code", not "fingerprint").
export async function safetyDialog(app: App, id: Hex, name: string): Promise<void> {
  let code: string;
  try {
    code = (await app.core.call("safety_code", { id })).code;
  } catch (e) {
    return app.fail(e);
  }
  const groups = code.match(/\d{5}/g) ?? [code];
  const verify = async (): Promise<void> => {
    try {
      await app.core.call("mark_verified", { id });
      box.close();
      app.say(t("safety.verified", { name }));
      app.refresh();
    } catch (e) {
      app.fail(e);
    }
  };
  const box = modal(t("safety.title", { name }), [
    h("p", null, t("safety.intro", { name })),
    h("p", { attrs: { class: "safety-code", role: "img", "aria-label": `${t("safety.code_label")} ${code}` } }, ...groups.map((g) => h("span", null, g))),
    h("p", { attrs: { class: "hint" } }, t("safety.mismatch", { name })),
    h("div", { attrs: { class: "actions" } }, button(t("action.codes_match"), "primary", () => void verify(), "shield-check")),
  ]);
}
