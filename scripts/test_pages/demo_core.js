// A stand-in for the Rust core with made-up data, injected before the UI starts (never
// shipped). It answers the desktop commands of ui/src/core_api.ts, so the interface can be
// looked at and tested without an account. `window.demoStart` chooses the state:
// "new" (no account), "locked", or "chats" (default).
(() => {
  const start = window.demoStart ?? "chats";
  const id = (n) => n.toString(16).padStart(6, "0").repeat(11).slice(0, 64);
  const now = Math.floor(Date.now() / 1000);
  const ME = id(0x51), MIRA = id(0x22), JONAS = id(0x35), LEO = id(0x14), NOOR = id(0x47), GROUP = id(0x63), STRANGER = id(0x70);
  const server = "/ip4/192.0.2.10/tcp/4001/p2p/12D3KooWDemoDemoDemoDemoDemoDemoDemoDemoDemoDemoDemo";
  let count = 1;
  const msg = (from, text, ago, more = {}) => ({ id: (count++).toString(16).padStart(32, "0"), outgoing: from === ME, text, sentAt: now - ago, delivered: false, waiting: false, failed: false, hidden: false, sender: from, file: null, ...more });
  const filled = start !== "new";
  const s = {
    account: filled,
    locked: start === "locked",
    settings: { lang: "", big_text: "0", theme: "dark", photo_notice_seen: "0", hide_my_ip: "0", anonymous: "0", help_network: "1", open_router: "1", retention_days: "0", requests: "1", previews: "0", auto_lock: "0", auto_update: "1", call_noise: "strong" },
    password: start === "locked" ? "correct horse" : "",
    update: { enabled: true, version: "0.1.0", latest: null, phase: "current", stale: false },
    release: { enabled: true, version: "0.1.0", latest: null, platforms: ["linux-x86_64", "windows-x86_64", "android-aarch64", "linux-x86_64-server"], publicKey: null, keyNumber: null, draft: null, keys: { set: 0, since: null, old: false, renewals: [], signers: [], needed: 5, signedByMe: false } },
    name: "Sam Winter",
    contacts: filled
      ? [
          { id: MIRA, name: "Mira Albrecht", state: "accepted", verified: true },
          { id: JONAS, name: "Jonas", state: "accepted", verified: false },
          { id: LEO, name: "Leo Brandt", state: "outgoing", verified: false },
          { id: NOOR, name: "Noor", state: "incoming", verified: false },
        ]
      : [],
    groups: filled ? [{ id: GROUP, title: "Climbing crew", member: true, members: [{ id: ME, admin: true }, { id: MIRA, admin: false }, { id: JONAS, admin: false }, { id: STRANGER, admin: false }] }] : [],
    history: {
      [MIRA]: [
        msg(MIRA, "Did you get the tickets for Saturday?", 93000),
        msg(ME, "Yes! Two seats, row 7", 92900, { delivered: true }),
        msg(MIRA, "Perfect 🎉", 92800),
        msg(MIRA, "The way there: https://example.org/map", 5400),
        msg(MIRA, "", 5380, { file: { name: "seating-plan.png", size: 482113, mime: "image/png" } }),
        msg(ME, "Got it. Doors open at half past seven, so let us meet at seven in front of the main entrance and grab something to eat first.", 5000),
        msg(ME, "Does that work for you?", 4990),
        msg(MIRA, "Works for me, see you there", 240),
      ],
      [JONAS]: [msg(ME, "Hey Jonas, welcome to Flink", 200000), msg(JONAS, "Thanks! That was quick to set up", 190000)],
      [GROUP]: [msg(JONAS, "Who is in for Thursday?", 7300), msg(STRANGER, "Me!", 7200), msg(MIRA, "Same, I bring the rope", 600)],
    },
    unread: { [JONAS]: 0, [GROUP]: 2, [MIRA]: 1 },
    network: { online: filled, servers: filled ? [{ id: "demo", address: server, online: true, removable: true }] : [], hosting: false, hostPort: null, hostAddresses: [], publicHost: "", helping: "home", members: 3 },
    events: [],
    failNext: null,
    calls: [],
  };
  window.demo = { state: s, ids: { ME, MIRA, JONAS, LEO, NOOR, GROUP }, msg, server };
  const png = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAFklEQVR4nGNkSPnPwMDAwsDAwMDAAAANHgEE5qkVSwAAAABJRU5ErkJggg==";
  const preview = (m) => (!m ? null : s.settings.previews === "1" ? m : { ...m, text: "", file: null, hidden: true });
  const draft = (version, critical, platforms, signers) => ({ version, counter: 1, createdAt: now, critical, changesKeys: false, files: platforms.map((platform) => ({ platform, size: 5, sha256: "ab".repeat(32) })), signers, needed: 5, signedByMe: false });
  const answers = {
    status: () => ({ account: s.account, locked: s.locked, network: s.account && !s.locked, platform: "desktop", password: s.password !== "" }),
    create_account: (r) => {
      s.account = true;
      s.name = r.name;
      s.password = r.passphrase ?? "";
      return answers.profile();
    },
    unlock: (r) => {
      if (r.passphrase !== s.password) throw "wrong_passphrase";
      s.locked = false;
      return answers.profile();
    },
    profile: () => ({ name: s.name, accountId: ME, inviteLink: `flink:invite/${"MFRGGZDFMZTWQ2LK".repeat(24)}` }),
    invite_qr: () => ({ width: 45, modules: Array.from({ length: 45 * 45 }, (_x, i) => ((i * 7919) % 13 < 6 ? 1 : 0)) }),
    recovery_code: () => ({ code: "ABCDE-FGHIJ-KLMNO-PQRST-UVWXY-Z2345-67ABC-DEFGH-IJKLM-NOPQR-STUVW" }),
    preview_invite: (r) => {
      if (!r.link.startsWith("flink:invite/")) throw "bad_invite";
      return { name: "<b>Ada</b> Lang", accountId: id(0x88), servers: [server] };
    },
    add_contact: () => {
      s.contacts.push({ id: id(0x88), name: "<b>Ada</b> Lang", state: "outgoing", verified: false });
      s.network.online = true;
      return { id: id(0x88) };
    },
    contacts: () => s.contacts,
    accept_contact: (r) => ((s.contacts.find((c) => c.id === r.id).state = "accepted"), {}),
    block_contact: (r) => ((s.contacts.find((c) => c.id === r.id).state = "blocked"), {}),
    unblock_contact: (r) => ((s.contacts.find((c) => c.id === r.id).state = "accepted"), {}),
    reset_invite: () => ({}),
    lock: () => ((s.locked = true), {}),
    set_password: (r) => {
      if (r.current !== s.password) throw "wrong_passphrase";
      s.password = r.password;
      return {};
    },
    remove_password: (r) => {
      if (r.current !== s.password) throw "wrong_passphrase";
      s.password = "";
      return {};
    },
    set_duress: (r) => {
      if (r.current !== s.password) throw "wrong_passphrase";
      if (r.code === s.password) throw "code_in_use";
      return {};
    },
    safety_code: () => ({ code: "302817749205518360274419056623018847735092614480592716" + "384950" }),
    mark_verified: (r) => ((s.contacts.find((c) => c.id === r.id).verified = true), {}),
    groups: () => s.groups,
    create_group: (r) => {
      const gid = id(0x91);
      s.groups.push({ id: gid, title: r.title, member: true, members: [{ id: ME, admin: true }, ...r.members.map((m) => ({ id: m, admin: false }))] });
      return { id: gid };
    },
    history: (r) => (s.history[r.id] ?? []).slice(-(r.limit ?? 1e9)),
    chat_list: () => [...s.contacts, ...s.groups].map((c) => ({ id: c.id, last: preview((s.history[c.id] ?? []).at(-1)), unread: s.unread[c.id] ?? 0 })),
    mark_read: (r) => ((s.unread[r.id] = 0), {}),
    send_text: (r) => {
      const m = msg(ME, r.text, 0);
      (s.history[r.id] ??= []).push(m);
      return { id: m.id };
    },
    send_file: (r) => {
      const m = msg(ME, "", 0, { file: { name: r.name, size: atob(r.data).length, mime: r.mime } });
      (s.history[r.id] ??= []).push(m);
      return { id: m.id };
    },
    download_file: (r) => ({ name: s.history[r.chat].find((m) => m.id === r.message).file.name, risky: false, image: true }),
    file_preview: () => ({ mime: "image/png", data: png }),
    events: () => s.events.splice(0),
    get_settings: () => ({ ...s.settings }),
    set_setting: (r) => ((s.settings[r.key] = r.value), {}),
    update_status: () => s.update,
    update_check: () => s.update,
    update_download: () => Object.assign(s.update, { phase: "ready", progress: 100 }),
    update_install: () => ({ restart: true }),
    release_status: () => s.release,
    release_keys_renew: (r) => {
      s.release.keys.renewals.push({ number: s.release.keyNumber ?? r.number, fingerprint: "aaaa bbbb cccc dddd eeee", confirmed: Boolean(r.current), mine: true });
      return { saved: "flink-key.json" };
    },
    release_keys_import: () => {
      const others = [1, 2, 4, 5, 6, 7, 8, 9].map((number) => ({ number, fingerprint: `${number}${number}${number}${number} 0000 1111 2222 3333`, confirmed: number !== 9, mine: false }));
      Object.assign(s.release.keys, { renewals: [...others, ...s.release.keys.renewals].sort((a, b) => a.number - b.number), signers: [1, 2, 4, 5] });
      return s.release;
    },
    release_keys_sign: () => {
      s.release.keys.signers.push(s.release.keyNumber);
      s.release.keys.signedByMe = true;
      return s.release;
    },
    release_keys_send: () => s.release,
    release_keys_publish: () => (Object.assign(s.release.keys, { set: 1, since: now, renewals: [], signers: [], signedByMe: false }), s.release),
    release_keys_discard: () => (Object.assign(s.release.keys, { renewals: [], signers: [] }), s.release),
    release_key_create: () => (Object.assign(s.release, { publicKey: "{}", keyNumber: null }), { saved: "flink-key.json" }),
    release_key_import: () => Object.assign(s.release, { publicKey: "{}", keyNumber: 3 }),
    release_key_forget: () => Object.assign(s.release, { publicKey: null, keyNumber: null }),
    release_file: (r) => ({ received: r.offset + atob(r.data).length }),
    release_draft: (r) => Object.assign(s.release, { draft: draft(r.version, r.critical, r.platforms, []) }),
    release_import: () => Object.assign(s.release, { draft: draft("0.2.0", true, s.release.platforms, [1, 5, 7, 8]) }),
    release_sign: () => {
      s.release.draft.signers.push(s.release.keyNumber);
      s.release.draft.signedByMe = true;
      return s.release;
    },
    release_send: () => s.release,
    release_fetch: () => ({ saved: "Flink-0.2.0" }),
    release_publish: () => Object.assign(s.release, { latest: s.release.draft.version, draft: null }),
    release_discard: () => Object.assign(s.release, { draft: null }),
    network_status: () => structuredClone(s.network),
    add_server: (r) => {
      if (!r.address.startsWith("/")) throw "bad_server";
      s.network.servers.push({ id: "added", address: r.address, online: true, removable: true });
      s.network.online = true;
      return s.network;
    },
    remove_server: (r) => {
      s.network.servers = s.network.servers.filter((x) => x.id !== r.id);
      s.network.online = s.network.hosting || s.network.servers.length > 0;
      return s.network;
    },
    host_start: () => Object.assign(s.network, { online: true, hosting: true, hostPort: 4001, hostAddresses: [server] }),
    host_stop: () => Object.assign(s.network, { online: s.network.servers.length > 0, hosting: false, hostPort: null, hostAddresses: [] }),
    set_public_host: (r) => ((s.network.publicHost = r.host), s.network),
  };
  answers.send_group_text = answers.send_text;
  window.__TAURI_INTERNALS__ = {
    async invoke(_command, { cmd, req }) {
      s.calls.push(cmd);
      await new Promise((done) => setTimeout(done, cmd.startsWith("send_") ? 150 : 2));
      // The call test answers the call commands itself.
      if (cmd.startsWith("call_") && window.callCore) return window.callCore(cmd, req);
      if (!answers[cmd]) throw "not_allowed";
      const answer = answers[cmd](req);
      // The real core stores a message before it tries to deliver it.
      if (s.failNext === cmd) {
        s.failNext = null;
        throw "network_unavailable";
      }
      return structuredClone(answer);
    },
  };
})();
