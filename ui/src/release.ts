// For the nine key holders: prepare an update, collect five signatures, publish it. Folded
// away for everyone else.
import { ask, autofocus, busy, button, copyText, field, modal, submitButton, type App } from "./app.js";
import type { KeyChange, ReleaseDraft, ReleaseStatus } from "./core_api.js";
import { bytesToBase64, h, icon, type Child } from "./dom.js";
import { lang, t } from "./i18n.js";

const MIN_KEY_PASSPHRASE = 12;
const PART = 4 * 1024 * 1024;

let openBefore = false;

function filePicker(label: string, pick: (f: File) => void): HTMLElement {
  const input = h("input", { attrs: { type: "file", class: "visually-hidden", tabindex: "-1", "aria-hidden": "true" } });
  input.addEventListener("change", () => {
    const f = input.files?.[0];
    input.value = "";
    if (f) pick(f);
  });
  return h("span", null, button(label, "secondary", () => input.click(), "file"), input);
}

const PLATFORM_NAMES: Record<string, string> = {
  "linux-x86_64": "Linux (AppImage)",
  "windows-x86_64": "Windows (exe)",
  "android-aarch64": "Android (apk)",
  "linux-x86_64-server": "Server (Linux)",
};

function platformName(p: string): string {
  return PLATFORM_NAMES[p] ?? p;
}

async function contents(f: File): Promise<string> {
  return bytesToBase64(new Uint8Array(await f.arrayBuffer()));
}

export function releasePanel(app: App): HTMLElement {
  const body = h("div", { attrs: { class: "stack" } });
  const root = h("details", { attrs: { class: "card release", open: openBefore } }, h("summary", null, t("release.title")), body);
  root.addEventListener("toggle", () => {
    openBefore = root.open;
    if (root.open && !body.firstChild) void load();
  });

  const guard = async (work: () => Promise<void>): Promise<void> => {
    try {
      await work();
    } catch (e) {
      app.fail(e);
    }
  };
  const action = (label: string, kind: "primary" | "secondary" | "ghost", work: () => Promise<void>, iconName?: string): HTMLButtonElement => {
    const b: HTMLButtonElement = button(label, kind, () => void busy(b, () => guard(work)), iconName);
    return b;
  };
  const load = (): Promise<void> => guard(async () => draw(await app.core.call("release_status", {})));

  // Asks for the passphrase of the key file and runs `use`; stays open when it was wrong.
  function askPassphrase(title: string, text: string, isNew: boolean, use: (p: string) => Promise<void>): void {
    const one = autofocus(h("input", { attrs: { type: "password", autocomplete: "off", required: true } }));
    const two = h("input", { attrs: { type: "password", autocomplete: "off" } });
    const go = submitButton(title);
    const submit = (ev: Event): void => {
      ev.preventDefault();
      if (isNew && [...one.value].length < MIN_KEY_PASSPHRASE) return app.say(t("setup.passphrase_short", { n: MIN_KEY_PASSPHRASE }));
      if (isNew && one.value !== two.value) return app.say(t("setup.passphrase_mismatch"));
      void busy(go, () =>
        guard(async () => {
          await use(one.value);
          box.close();
        }),
      );
    };
    const box = modal(title, [
      h("p", null, text),
      h("form", { on: { submit } }, field("key-pass", t("release.passphrase"), one, isNew ? t("lock.new_hint", { n: MIN_KEY_PASSPHRASE }) : undefined), isNew ? field("key-pass2", t("field.passphrase_repeat"), two) : null, go),
    ]);
  }

  function keyCard(s: ReleaseStatus): Child[] {
    const importKey = filePicker(t("release.key_import"), (f) =>
      askPassphrase(t("release.key_import"), t("release.key_import_text"), false, async (passphrase) => draw(await app.core.call("release_key_import", { data: await contents(f), passphrase }))),
    );
    if (!s.publicKey) {
      const create = button(t("release.key_create"), "primary", () =>
        askPassphrase(t("release.key_create"), t("release.key_create_text"), true, async (passphrase) => {
          const { saved } = await app.core.call("release_key_create", { passphrase });
          app.say(t("release.key_created", { name: saved }));
          await load();
        }),
      );
      return [h("p", { attrs: { class: "hint" } }, t("release.key_none")), h("div", { attrs: { class: "actions start" } }, create, importKey)];
    }
    const publicKey = s.publicKey;
    const forget = async (): Promise<void> => {
      const sure = await ask(t("release.key_forget"), [t("release.key_forget_text")], [
        { label: t("action.cancel"), value: "no" },
        { label: t("release.key_forget"), value: "yes", danger: true },
      ]);
      if (sure === "yes") draw(await app.core.call("release_key_forget", {}));
    };
    return [
      h("p", null, s.keyNumber ? t("release.key_number", { n: s.keyNumber }) : t("release.key_unknown")),
      h("div", { attrs: { class: "actions start" } }, button(t("release.key_copy"), "secondary", () => void copyText(app, publicKey), "copy"), action(t("release.key_forget"), "ghost", forget)),
    ];
  }

  function newDraft(s: ReleaseStatus): Child[] {
    const version = h("input", { attrs: { type: "text", autocomplete: "off", inputmode: "decimal", placeholder: "0.2.0", required: true } });
    const critical = h("input", { attrs: { type: "checkbox", id: "critical", class: "switch" } });
    const files = new Map<string, File>();
    const pickers = s.platforms.map((p) => {
      const name = h("span", { attrs: { class: "row-sub" } }, t("release.no_file"));
      return h("li", null, h("span", { attrs: { class: "row-text" } }, h("span", { attrs: { class: "name" } }, platformName(p)), name), filePicker(t("release.choose"), (f) => {
        files.set(p, f);
        name.textContent = f.name;
      }));
    });
    const progress = h("progress", { attrs: { "aria-label": t("release.preparing") } });
    progress.hidden = true;
    const go = submitButton(t("release.prepare"));
    const submit = (ev: Event): void => {
      ev.preventDefault();
      if (files.size === 0) return app.say(t("release.no_files"));
      void busy(go, () =>
        guard(async () => {
          progress.max = [...files.values()].reduce((sum, f) => sum + f.size, 0) || 1;
          progress.value = 0;
          progress.hidden = false;
          try {
            for (const [platform, f] of files) {
              for (let offset = 0; offset === 0 || offset < f.size; offset += PART) {
                const part = new Uint8Array(await f.slice(offset, offset + PART).arrayBuffer());
                await app.core.call("release_file", { platform, offset, data: bytesToBase64(part) });
                progress.value += part.length;
              }
            }
            draw(await app.core.call("release_draft", { version: version.value.trim(), critical: critical.checked, platforms: [...files.keys()] }));
            app.say(t("release.prepared"));
          } finally {
            progress.hidden = true;
          }
        }),
      );
    };
    return [
      h("p", { attrs: { class: "hint" } }, t("release.new_text")),
      h(
        "form",
        { on: { submit } },
        field("release-version", t("release.version"), version, s.latest ? t("release.version_hint", { v: s.latest }) : undefined),
        h("ul", { attrs: { class: "servers" } }, ...pickers),
        h("div", { attrs: { class: "field check" } }, h("label", { attrs: { for: "critical" } }, t("release.critical")), critical),
        progress,
        go,
      ),
      h("p", { attrs: { class: "divider" } }, t("invite.or")),
      filePicker(t("release.open_draft"), (f) => void guard(async () => draw(await app.core.call("release_import", { data: await contents(f) })))),
    ];
  }

  function draftCard(s: ReleaseStatus, d: ReleaseDraft): Child[] {
    const complete = d.signers.length >= d.needed;
    const people = app.data.contacts.filter((c) => c.state === "accepted");
    const to = h("select", null, ...people.map((c) => h("option", { attrs: { value: c.id } }, c.name)));
    const sign = button(t("release.sign"), "primary", () =>
      askPassphrase(t("release.sign"), t("release.sign_text", { v: d.version }), false, async (passphrase) => {
        draw(await app.core.call("release_sign", { passphrase }));
        app.say(t("release.signed"));
      }),
    );
    const publish = async (): Promise<void> => {
      const sure = await ask(t("release.publish"), [t("release.publish_text", { v: d.version })], [
        { label: t("action.cancel"), value: "no" },
        { label: t("release.publish"), value: "yes", primary: true },
      ]);
      if (sure !== "yes") return;
      draw(await app.core.call("release_publish", {}));
      app.say(t("release.published", { v: d.version }));
    };
    const discard = async (): Promise<void> => {
      const sure = await ask(t("release.discard"), [t("release.discard_text")], [
        { label: t("action.cancel"), value: "no" },
        { label: t("release.discard"), value: "yes", danger: true },
      ]);
      if (sure === "yes") draw(await app.core.call("release_discard", {}));
    };
    const marks = Array.from({ length: d.needed }, (_x, i) => h("span", { attrs: { class: i < d.signers.length ? "dot on" : "dot" } }));
    return [
      h("p", null, h("strong", null, t("release.draft", { v: d.version })), " ", new Intl.DateTimeFormat(lang(), { dateStyle: "medium", timeStyle: "short" }).format(new Date(d.createdAt * 1000))),
      d.critical ? h("p", { attrs: { class: "problem" } }, t("update.critical")) : null,
      d.changesKeys ? h("p", { attrs: { class: "problem" } }, t("release.changes_keys")) : null,
      h(
        "ul",
        { attrs: { class: "servers" } },
        ...d.files.map((f) =>
          h(
            "li",
            null,
            h("span", { attrs: { class: "row-text" } }, h("span", { attrs: { class: "name" } }, platformName(f.platform)), h("code", { attrs: { class: "address" } }, `SHA-256 ${f.sha256}`)),
            action(t("release.fetch"), "secondary", async () => app.say(t("release.fetched", { name: (await app.core.call("release_fetch", { platform: f.platform })).saved })), "download"),
          ),
        ),
      ),
      h("p", { attrs: { class: "steps" } }, h("span", { attrs: { class: "dots", "aria-hidden": "true" } }, ...marks), t(d.signers.length ? "release.signatures" : "release.signatures_none", { n: d.signers.length, of: d.needed, keys: d.signers.join(", ") })),
      complete ? null : h("p", { attrs: { class: "hint" } }, t("release.collect")),
      !d.signedByMe && s.keyNumber ? sign : null,
      people.length
        ? h("div", { attrs: { class: "send-draft" } }, field("draft-to", t("release.send_to"), to), action(t("action.send"), "secondary", async () => {
            draw(await app.core.call("release_send", { id: to.value }));
            app.say(t("release.sent"));
          }, "send"))
        : null,
      h("div", { attrs: { class: "actions" } }, action(t("release.discard"), "ghost", discard), complete ? action(t("release.publish"), "primary", publish) : null),
    ];
  }

  // Makes the new key. The old key signs it, so its passphrase is asked for too.
  function renew(s: ReleaseStatus): void {
    const secret = (kind: string): HTMLInputElement => h("input", { attrs: { type: "password", autocomplete: kind, required: true } });
    const known = s.keyNumber !== null;
    const now = secret("off");
    const place = h("select", null, ...Array.from({ length: 9 }, (_x, i) => h("option", { attrs: { value: String(i + 1) } }, String(i + 1))));
    const one = secret("off");
    const two = secret("off");
    const go = submitButton(t("keys.renew"));
    const submit = (ev: Event): void => {
      ev.preventDefault();
      if ([...one.value].length < MIN_KEY_PASSPHRASE) return app.say(t("setup.passphrase_short", { n: MIN_KEY_PASSPHRASE }));
      if (one.value !== two.value) return app.say(t("setup.passphrase_mismatch"));
      void busy(go, () =>
        guard(async () => {
          const who = known ? { current: now.value } : { number: Number(place.value) };
          const { saved } = await app.core.call("release_keys_renew", { ...who, passphrase: one.value });
          box.close();
          app.say(t("release.key_created", { name: saved }));
          await load();
        }),
      );
    };
    const box = modal(t("keys.renew"), [
      h("p", null, t(known ? "keys.renew_text" : "keys.renew_lost_text")),
      h(
        "form",
        { on: { submit } },
        known ? field("keys-now", t("keys.current"), autofocus(now)) : field("keys-place", t("keys.place"), place),
        field("keys-new", t("keys.new_passphrase"), one, t("lock.new_hint", { n: MIN_KEY_PASSPHRASE })),
        field("keys-again", t("field.passphrase_repeat"), two),
        go,
      ),
    ]);
  }

  function changeCard(s: ReleaseStatus, k: KeyChange): Child[] {
    const date = k.since ? new Intl.DateTimeFormat(lang(), { dateStyle: "medium" }).format(new Date(k.since * 1000)) : "";
    const about = h("p", { attrs: { class: k.old ? "problem" : "hint" } }, t(k.old ? "keys.old" : date ? "keys.since" : "keys.first", { date }));
    const mine = k.renewals.some((r) => r.mine);
    const make = button(t("keys.renew"), k.renewals.length && !mine ? "primary" : "secondary", () => renew(s));
    const open = filePicker(t("keys.open"), (f) => void guard(async () => draw(await app.core.call("release_keys_import", { data: await contents(f) }))));
    if (!k.renewals.length) return [about, h("p", { attrs: { class: "hint" } }, t("keys.intro")), h("div", { attrs: { class: "actions start" } }, make, open)];

    const complete = k.signers.length >= k.needed;
    const people = app.data.contacts.filter((c) => c.state === "accepted");
    const to = h("select", null, ...people.map((c) => h("option", { attrs: { value: c.id } }, c.name)));
    const unconfirmed = k.renewals.filter((r) => !r.confirmed).map((r) => r.number).join(", ");
    const missing = 9 - k.renewals.length;
    const sign = button(t("keys.sign"), k.renewals.length === 9 ? "primary" : "secondary", () =>
      askPassphrase(t("keys.sign"), t(unconfirmed ? "keys.sign_unconfirmed" : missing ? "keys.sign_missing" : "keys.sign_text", { n: missing, keys: unconfirmed }), false, async (passphrase) => {
        draw(await app.core.call("release_keys_sign", { passphrase }));
        app.say(t("release.signed"));
      }),
    );
    const sure = async (key: string, danger: boolean): Promise<boolean> =>
      (await ask(t(key), [t(`${key}_text`)], [
        { label: t("action.cancel"), value: "no" },
        { label: t(key), value: "yes", ...(danger ? { danger: true } : { primary: true }) },
      ])) === "yes";
    return [
      about,
      h("p", null, t("keys.count", { n: k.renewals.length })),
      h(
        "ul",
        { attrs: { class: "servers" } },
        ...k.renewals.map((r) =>
          h(
            "li",
            null,
            h(
              "span",
              { attrs: { class: "row-text" } },
              h("span", { attrs: { class: "name" } }, t(r.mine ? "keys.row_mine" : "keys.row", { n: r.number })),
              h("code", { attrs: { class: "address" } }, r.fingerprint),
              h("span", { attrs: { class: r.confirmed ? "row-sub" : "problem" } }, t(r.confirmed ? "keys.confirmed" : "keys.unconfirmed")),
            ),
          ),
        ),
      ),
      h("p", null, t(k.signers.length ? "release.signatures" : "release.signatures_none", { n: k.signers.length, of: k.needed, keys: k.signers.join(", ") })),
      complete ? null : h("p", { attrs: { class: "hint" } }, t("keys.collect")),
      h("div", { attrs: { class: "actions start" } }, mine ? null : make, !k.signedByMe && s.keyNumber ? sign : null, open),
      people.length
        ? h("div", { attrs: { class: "send-draft" } }, field("keys-to", t("release.send_to"), to), action(t("action.send"), "secondary", async () => {
            draw(await app.core.call("release_keys_send", { id: to.value }));
            app.say(t("release.sent"));
          }, "send"))
        : null,
      h(
        "div",
        { attrs: { class: "actions" } },
        action(t("release.discard"), "ghost", async () => {
          if (await sure("keys.discard", true)) draw(await app.core.call("release_keys_discard", {}));
        }),
        complete
          ? action(t("keys.publish"), "primary", async () => {
              if (!(await sure("keys.publish", false))) return;
              draw(await app.core.call("release_keys_publish", {}));
              app.say(t("keys.published"));
            })
          : null,
      ),
    ];
  }

  function draw(s: ReleaseStatus): void {
    const parts: Child[] = [h("p", { attrs: { class: "hint" } }, t("release.intro")), h("h3", null, icon("shield"), t("release.key_title")), ...keyCard(s)];
    if (!s.enabled) parts.push(h("p", { attrs: { class: "callout" } }, t("release.no_set")));
    else parts.push(h("h3", null, icon("download"), t(s.draft ? "release.draft_title" : "release.new_title")), ...(s.draft ? draftCard(s, s.draft) : newDraft(s)));
    if (s.enabled && s.keys) parts.push(h("h3", null, icon("shield"), t("keys.title")), ...changeCard(s, s.keys));
    body.replaceChildren(...parts.filter((p): p is Node | string => Boolean(p)));
  }

  if (openBefore) void load();
  return root;
}

// Shows the key holder part unfolded the next time (a draft arrived in a chat).
export function openReleasePanel(): void {
  openBefore = true;
}
