//! For the nine key holders: prepare an update, collect five signatures, publish it, and
//! replace the keys. Folded away for everyone else.
use std::io::Read;
use std::path::PathBuf;

use data_encoding::BASE64;
use gpui_kit::prelude::*;
use gpui_kit::*;
use serde_json::{Value, json};

use crate::app::{Cx, Dialog, Flink, KeyPass, text};
use crate::chat::day;
use crate::look::{
    Kind, address, button, card, card_title, column, field, hint, icon_label, problem, row, strong, switch,
};
use crate::words::{t, tf};

const MIN_KEY_PASSPHRASE: usize = 12;
const PART: usize = 4 * 1024 * 1024;
/// Key files and drafts are small; anything bigger is a wrong choice.
const MAX_SMALL_FILE: u64 = 8 * 1024 * 1024;

fn platform_name(p: &str) -> &str {
    match p {
        "linux-x86_64" => "Linux (AppImage)",
        "windows-x86_64" => "Windows (exe)",
        "android-aarch64" => "Android (apk)",
        "linux-x86_64-server" => "Server (Linux)",
        other => other,
    }
}

fn list(v: &Value) -> &[Value] {
    v.as_array().map_or(&[], Vec::as_slice)
}

fn numbers(v: &Value) -> String {
    list(v)
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

fn yes(v: &Value) -> bool {
    v.as_bool() == Some(true)
}

impl Flink {
    pub fn release_card(&mut self, window: &mut Window, cx: &mut Cx) -> Div {
        let l = self.look;
        let mut body = card(l).child(self.fold("release", t("release.title"), cx));
        if !self.open.contains("release") {
            return body;
        }
        if self.release.is_null() {
            // Not at every redraw: the answer replaces the null, an error leaves a hint.
            self.release = json!({ "loading": true });
            self.call("release_status", json!({}), window, cx, |app, v, _, _| match v {
                Ok(v) => app.release = v,
                Err(code) => app.fail(&code),
            });
        }
        let s = self.release.clone();
        if yes(&s["loading"]) {
            return body;
        }
        body = body
            .child(hint(l, t("release.intro")))
            .child(card_title(l, "shield", "release.key_title"));
        body = self.key_part(body, &s, cx);
        if !yes(&s["enabled"]) {
            return body.child(div().p_3().rounded_lg().bg(l.bg).child(t("release.no_set")));
        }
        body = if s["draft"].is_null() {
            let body = body.child(card_title(l, "download", "release.new_title"));
            self.new_draft(body, &s, window, cx)
        } else {
            let body = body.child(card_title(l, "download", "release.draft_title"));
            self.draft_part(body, &s, cx)
        };
        if !s["keys"].is_null() {
            body = body.child(card_title(l, "shield", "keys.title"));
            body = self.keys_part(body, &s, cx);
        }
        body
    }

    /// Runs a command whose answer is the new state of this page.
    fn release_act(&mut self, cmd: &str, req: Value, done: Option<String>, window: &mut Window, cx: &mut Cx) {
        self.act(cmd, req, window, cx, move |app, v, _, _| {
            app.release = v;
            if let Some(done) = done {
                app.say(done);
            }
        });
    }

    fn release_ask(
        &mut self,
        key: &str,
        body: String,
        danger: bool,
        cmd: &'static str,
        done: Option<String>,
        window: &mut Window,
        cx: &mut Cx,
    ) {
        self.ask(
            t(key),
            vec![body],
            t(key),
            danger,
            window,
            cx,
            move |app, window, cx| {
                app.release_act(cmd, json!({}), done.clone(), window, cx);
            },
        );
    }

    fn pass_dialog(
        &mut self,
        title: String,
        text: String,
        new: bool,
        cmd: &'static str,
        req: Value,
        window: &mut Window,
        cx: &mut Cx,
    ) {
        self.open_dialog(
            Dialog::KeyPass(KeyPass {
                title,
                text,
                new,
                cmd,
                req,
            }),
            window,
            cx,
        );
    }

    /// Lets the person choose a small file and hands its contents (base64) on.
    fn small_file(
        &self,
        window: &mut Window,
        cx: &mut Cx,
        then: impl FnOnce(&mut Self, String, &mut Window, &mut Cx) + 'static,
    ) {
        self.pick_file(window, cx, |app, path, window, cx| {
            let small = std::fs::metadata(&path).is_ok_and(|m| m.is_file() && m.len() <= MAX_SMALL_FILE);
            match std::fs::read(&path) {
                Ok(bytes) if small => then(app, BASE64.encode(&bytes), window, cx),
                _ => app.fail("bad_update"),
            }
        });
    }

    fn key_part(&mut self, body: Div, s: &Value, cx: &mut Cx) -> Div {
        let l = self.look;
        if let Some(public) = s["publicKey"].as_str() {
            let public = public.to_owned();
            let line = match s["keyNumber"].as_u64() {
                Some(n) => tf("release.key_number", &[("n", &n.to_string())]),
                None => t("release.key_unknown"),
            };
            return body.child(line).child(
                row()
                    .gap_2()
                    .child(
                        icon_label(
                            l,
                            "key-copy",
                            Some("copy"),
                            t("release.key_copy"),
                            Kind::Secondary,
                        )
                        .on_click(cx.listener(move |app, _, _, cx| app.copy(public.clone(), cx))),
                    )
                    .child(
                        button(l, "key-forget", t("release.key_forget"), Kind::Ghost).on_click(cx.listener(
                            |app, _, window, cx| {
                                let text = t("release.key_forget_text");
                                app.release_ask(
                                    "release.key_forget",
                                    text,
                                    true,
                                    "release_key_forget",
                                    None,
                                    window,
                                    cx,
                                );
                            },
                        )),
                    ),
            );
        }
        body.child(hint(l, t("release.key_none"))).child(
            row()
                .gap_2()
                .child(
                    button(l, "key-create", t("release.key_create"), Kind::Primary).on_click(cx.listener(
                        |app, _, window, cx| {
                            let (head, text) = (t("release.key_create"), t("release.key_create_text"));
                            app.pass_dialog(head, text, true, "release_key_create", json!({}), window, cx);
                        },
                    )),
                )
                .child(
                    icon_label(
                        l,
                        "key-import",
                        Some("file"),
                        t("release.key_import"),
                        Kind::Secondary,
                    )
                    .on_click(cx.listener(|app, _, window, cx| {
                        app.small_file(window, cx, |app, data, window, cx| {
                            let (head, text) = (t("release.key_import"), t("release.key_import_text"));
                            app.pass_dialog(
                                head,
                                text,
                                false,
                                "release_key_import",
                                json!({ "data": data }),
                                window,
                                cx,
                            );
                        });
                    })),
                ),
        )
    }

    fn new_draft(&mut self, body: Div, s: &Value, window: &mut Window, cx: &mut Cx) -> Div {
        let l = self.look;
        let version = self.input("version", window, cx);
        let note = s["latest"]
            .as_str()
            .map(|v| tf("release.version_hint", &[("v", v)]));
        let critical = self.open.contains("critical");
        let files = list(&s["platforms"]).iter().filter_map(Value::as_str).map(|p| {
            let chosen = self.release_files.get(p).and_then(|f| f.file_name());
            let shown = chosen.map_or_else(|| t("release.no_file"), |n| n.to_string_lossy().into_owned());
            let p = p.to_owned();
            row()
                .w_full()
                .gap_3()
                .child(
                    column()
                        .flex_1()
                        .min_w_0()
                        .child(strong(platform_name(&p).to_owned()))
                        .child(hint(l, shown).truncate()),
                )
                .child(
                    button(
                        l,
                        SharedString::from(format!("file-{p}")),
                        t("release.choose"),
                        Kind::Secondary,
                    )
                    .on_click(cx.listener(move |app, _, window, cx| {
                        let p = p.clone();
                        app.pick_file(window, cx, |app, path, _, _| {
                            app.release_files.insert(p, path);
                        });
                    })),
                )
        });
        let files: Vec<_> = files.collect();
        let working = self.busy.contains("release_draft");
        body.child(hint(l, t("release.new_text")))
            .child(field(l, t("release.version"), &version, note))
            .children(files)
            .child(
                row()
                    .w_full()
                    .justify_between()
                    .child(strong(t("release.critical")))
                    .child(
                        switch(l, "critical", critical, t("release.critical"))
                            .on_click(cx.listener(|app, _, _, cx| app.toggle("critical", cx))),
                    ),
            )
            .child(
                button(
                    l,
                    "prepare",
                    t(if working {
                        "release.preparing"
                    } else {
                        "release.prepare"
                    }),
                    Kind::Primary,
                )
                .when(working, |b| b.opacity(0.5))
                .on_click(cx.listener(|app, _, window, cx| app.prepare(window, cx))),
            )
            .child(hint(l, t("invite.or")))
            .child(
                icon_label(
                    l,
                    "open-draft",
                    Some("file"),
                    t("release.open_draft"),
                    Kind::Secondary,
                )
                .on_click(cx.listener(|app, _, window, cx| {
                    app.small_file(window, cx, |app, data, window, cx| {
                        app.release_act("release_import", json!({ "data": data }), None, window, cx);
                    });
                })),
            )
    }

    /// Hands the chosen files to the core in parts, then makes the draft.
    fn prepare(&mut self, window: &mut Window, cx: &mut Cx) {
        cx.notify();
        if self.release_files.is_empty() {
            return self.say(t("release.no_files"));
        }
        if !self.busy.insert("release_draft".to_owned()) {
            return;
        }
        let files: Vec<(String, PathBuf)> = self.release_files.clone().into_iter().collect();
        let platforms: Vec<String> = files.iter().map(|(p, _)| p.clone()).collect();
        let version = self.value("version", cx).trim().to_owned();
        let critical = self.open.contains("critical");
        cx.spawn_in(window, async move |this, cx| {
            let mut result = Ok(Value::Null);
            'all: for (platform, path) in files {
                let Ok(mut file) = std::fs::File::open(path) else {
                    result = Err("failed".to_owned());
                    break;
                };
                let mut offset = 0usize;
                loop {
                    let mut part = Vec::new();
                    if file.by_ref().take(PART as u64).read_to_end(&mut part).is_err() {
                        result = Err("failed".to_owned());
                        break 'all;
                    }
                    if part.is_empty() && offset > 0 {
                        break;
                    }
                    let req = json!({ "platform": platform, "offset": offset, "data": BASE64.encode(&part) });
                    let Ok(sent) = this.update_in(cx, |app, _, _| app.core_call("release_file", req)) else {
                        return;
                    };
                    result = sent.await;
                    if result.is_err() {
                        break 'all;
                    }
                    offset += part.len();
                    if part.len() < PART {
                        break;
                    }
                }
            }
            let _ = this.update_in(cx, |app, window, cx| {
                app.busy.remove("release_draft");
                match result {
                    Ok(_) => {
                        let req = json!({ "version": version, "critical": critical, "platforms": platforms });
                        app.release_act("release_draft", req, Some(t("release.prepared")), window, cx);
                    }
                    Err(code) => app.fail(&code),
                }
                cx.notify();
            });
        })
        .detach();
    }

    /// One button per friend: the draft goes to other key holders through a normal chat.
    fn send_to(&self, cmd: &'static str, cx: &mut Cx) -> Div {
        let l = self.look;
        let people = self.contacts.iter().filter(|c| c.state == "accepted").map(|c| {
            let id = c.id.clone();
            icon_label(
                l,
                SharedString::from(format!("{cmd}-{id}")),
                Some("send"),
                c.name.clone(),
                Kind::Secondary,
            )
            .on_click(cx.listener(move |app, _, window, cx| {
                app.release_act(cmd, json!({ "id": id }), Some(t("release.sent")), window, cx);
            }))
        });
        let people: Vec<_> = people.collect();
        column().when(!people.is_empty(), |d| {
            d.gap_2()
                .child(strong(t("release.send_to")).text_sm())
                .child(row().flex_wrap().gap_2().children(people))
        })
    }

    fn signatures(&self, v: &Value) -> (Div, bool) {
        let l = self.look;
        let needed = v["needed"].as_u64().unwrap_or(5);
        let have = list(&v["signers"]).len() as u64;
        let line = if have == 0 {
            t("release.signatures_none")
        } else {
            tf(
                "release.signatures",
                &[
                    ("n", &have.to_string()),
                    ("of", &needed.to_string()),
                    ("keys", &numbers(&v["signers"])),
                ],
            )
        };
        let dots = (0..needed).map(|i| {
            div()
                .size_2()
                .rounded_full()
                .bg(if i < have { l.accent } else { l.active })
        });
        (
            row().gap_3().child(row().gap_1p5().children(dots)).child(line),
            have >= needed,
        )
    }

    fn draft_part(&mut self, mut body: Div, s: &Value, cx: &mut Cx) -> Div {
        let l = self.look;
        let d = &s["draft"];
        let version = text(d, "version");
        body = body.child(
            row()
                .gap_3()
                .child(strong(tf("release.draft", &[("v", &version)])))
                .child(hint(l, day(d["createdAt"].as_i64().unwrap_or(0)))),
        );
        if yes(&d["critical"]) {
            body = body.child(problem(l, t("update.critical")));
        }
        if yes(&d["changesKeys"]) {
            body = body.child(problem(l, t("release.changes_keys")));
        }
        body = body.children(list(&d["files"]).iter().map(|f| {
            let platform = text(f, "platform");
            row()
                .w_full()
                .gap_3()
                .child(
                    column()
                        .flex_1()
                        .min_w_0()
                        .child(strong(platform_name(&platform).to_owned()))
                        .child(address(l, format!("SHA-256 {}", text(f, "sha256")))),
                )
                .child(
                    button(
                        l,
                        SharedString::from(format!("fetch-{platform}")),
                        t("release.fetch"),
                        Kind::Secondary,
                    )
                    .on_click(cx.listener(move |app, _, window, cx| {
                        app.act(
                            "release_fetch",
                            json!({ "platform": platform }),
                            window,
                            cx,
                            |app, v, _, _| {
                                app.say(tf("release.fetched", &[("name", &text(&v, "saved"))]));
                            },
                        );
                    })),
                )
        }));
        let (line, complete) = self.signatures(d);
        body = body.child(line);
        if !complete {
            body = body.child(hint(l, t("release.collect")));
        }
        if !yes(&d["signedByMe"]) && !s["keyNumber"].is_null() {
            let v = version.clone();
            body = body.child(
                button(l, "sign", t("release.sign"), Kind::Primary).on_click(cx.listener(
                    move |app, _, window, cx| {
                        let text = tf("release.sign_text", &[("v", &v)]);
                        app.pass_dialog(
                            t("release.sign"),
                            text,
                            false,
                            "release_sign",
                            json!({}),
                            window,
                            cx,
                        );
                    },
                )),
            );
        }
        body.child(self.send_to("release_send", cx)).child(
            row()
                .gap_2()
                .child(
                    button(l, "discard", t("release.discard"), Kind::Ghost).on_click(cx.listener(
                        |app, _, window, cx| {
                            let text = t("release.discard_text");
                            app.release_ask(
                                "release.discard",
                                text,
                                true,
                                "release_discard",
                                None,
                                window,
                                cx,
                            );
                        },
                    )),
                )
                .when(complete, |r| {
                    r.child(
                        button(l, "publish", t("release.publish"), Kind::Primary).on_click(cx.listener(
                            move |app, _, window, cx| {
                                let vars = [("v", version.as_str())];
                                let done = Some(tf("release.published", &vars));
                                let text = tf("release.publish_text", &vars);
                                app.release_ask(
                                    "release.publish",
                                    text,
                                    false,
                                    "release_publish",
                                    done,
                                    window,
                                    cx,
                                );
                            },
                        )),
                    )
                }),
        )
    }

    fn keys_part(&mut self, mut body: Div, s: &Value, cx: &mut Cx) -> Div {
        let l = self.look;
        let k = &s["keys"];
        let since = k["since"].as_i64().map(day);
        let vars = [("date", since.as_deref().unwrap_or(""))];
        body = body.child(match (yes(&k["old"]), &since) {
            (true, _) => problem(l, tf("keys.old", &vars)),
            (_, Some(_)) => hint(l, tf("keys.since", &vars)),
            _ => hint(l, t("keys.first")),
        });
        let known = !s["keyNumber"].is_null();
        let make = button(l, "renew", t("keys.renew"), Kind::Secondary).on_click(
            cx.listener(move |app, _, window, cx| app.open_dialog(Dialog::Renew { known }, window, cx)),
        );
        let open = icon_label(l, "keys-open", Some("file"), t("keys.open"), Kind::Secondary).on_click(
            cx.listener(|app, _, window, cx| {
                app.small_file(window, cx, |app, data, window, cx| {
                    app.release_act("release_keys_import", json!({ "data": data }), None, window, cx);
                });
            }),
        );
        let new = list(&k["renewals"]);
        if new.is_empty() {
            return body
                .child(hint(l, t("keys.intro")))
                .child(row().gap_2().child(make).child(open));
        }
        let mine = new.iter().any(|r| yes(&r["mine"]));
        body = body
            .child(tf("keys.count", &[("n", &new.len().to_string())]))
            .children(new.iter().map(|r| {
                let key = if yes(&r["mine"]) {
                    "keys.row_mine"
                } else {
                    "keys.row"
                };
                column()
                    .w_full()
                    .child(strong(tf(key, &[("n", &r["number"].to_string())])))
                    .child(address(l, text(r, "fingerprint")))
                    .child(if yes(&r["confirmed"]) {
                        hint(l, t("keys.confirmed"))
                    } else {
                        problem(l, t("keys.unconfirmed"))
                    })
            }));
        let (line, complete) = self.signatures(k);
        body = body.child(line);
        if !complete {
            body = body.child(hint(l, t("keys.collect")));
        }
        let open_ones: Vec<String> = new
            .iter()
            .filter(|r| !yes(&r["confirmed"]))
            .map(|r| r["number"].to_string())
            .collect();
        let missing = 9usize.saturating_sub(new.len());
        let warning = if !open_ones.is_empty() {
            tf("keys.sign_unconfirmed", &[("keys", &open_ones.join(", "))])
        } else if missing > 0 {
            tf("keys.sign_missing", &[("n", &missing.to_string())])
        } else {
            t("keys.sign_text")
        };
        body.child(
            row()
                .flex_wrap()
                .gap_2()
                .when(!mine, |r| r.child(make))
                .when(known && !yes(&k["signedByMe"]), |r| {
                    r.child(
                        button(l, "keys-sign", t("keys.sign"), Kind::Primary).on_click(cx.listener(
                            move |app, _, window, cx| {
                                let (head, text) = (t("keys.sign"), warning.clone());
                                app.pass_dialog(
                                    head,
                                    text,
                                    false,
                                    "release_keys_sign",
                                    json!({}),
                                    window,
                                    cx,
                                );
                            },
                        )),
                    )
                })
                .child(open),
        )
        .child(self.send_to("release_keys_send", cx))
        .child(
            row()
                .gap_2()
                .child(
                    button(l, "keys-discard", t("release.discard"), Kind::Ghost).on_click(cx.listener(
                        |app, _, window, cx| {
                            let text = t("keys.discard_text");
                            app.release_ask(
                                "keys.discard",
                                text,
                                true,
                                "release_keys_discard",
                                None,
                                window,
                                cx,
                            );
                        },
                    )),
                )
                .when(complete, |r| {
                    r.child(
                        button(l, "keys-publish", t("keys.publish"), Kind::Primary).on_click(cx.listener(
                            |app, _, window, cx| {
                                let (text, done) = (t("keys.publish_text"), Some(t("keys.published")));
                                app.release_ask(
                                    "keys.publish",
                                    text,
                                    false,
                                    "release_keys_publish",
                                    done,
                                    window,
                                    cx,
                                );
                            },
                        )),
                    )
                }),
        )
    }

    pub fn key_pass_form(&mut self, k: &KeyPass, window: &mut Window, cx: &mut Cx) -> Div {
        let l = self.look;
        let one = self.input("key-one", window, cx);
        let note = k
            .new
            .then(|| tf("lock.new_hint", &[("n", &MIN_KEY_PASSPHRASE.to_string())]));
        let mut form = column()
            .gap_3()
            .child(field(l, t("release.passphrase"), &one, note));
        if k.new {
            let two = self.input("key-two", window, cx);
            form = form.child(field(l, t("field.passphrase_repeat"), &two, None));
        }
        form.child(self.key_pass_button(k.title.clone(), k.cmd, cx))
    }

    pub fn renew_form(&mut self, known: bool, window: &mut Window, cx: &mut Cx) -> Div {
        let l = self.look;
        let first = self.input(if known { "key-now" } else { "key-place" }, window, cx);
        let (one, two) = (
            self.input("key-one", window, cx),
            self.input("key-two", window, cx),
        );
        let note = tf("lock.new_hint", &[("n", &MIN_KEY_PASSPHRASE.to_string())]);
        column()
            .gap_3()
            .child(t(if known {
                "keys.renew_text"
            } else {
                "keys.renew_lost_text"
            }))
            .child(field(
                l,
                t(if known { "keys.current" } else { "keys.place" }),
                &first,
                None,
            ))
            .child(field(l, t("keys.new_passphrase"), &one, Some(note)))
            .child(field(l, t("field.passphrase_repeat"), &two, None))
            .child(self.key_pass_button(t("keys.renew"), "release_keys_renew", cx))
    }

    fn key_pass_button(&self, label: String, cmd: &str, cx: &mut Cx) -> Stateful<Div> {
        button(self.look, "key-go", label, Kind::Primary)
            .when(self.busy.contains(cmd), |b| b.opacity(0.5))
            .on_click(cx.listener(|app, _, window, cx| app.key_pass_done(window, cx)))
    }

    /// The passphrase dialog stays open when the passphrase was wrong.
    pub fn key_pass_done(&mut self, window: &mut Window, cx: &mut Cx) {
        cx.notify();
        let (cmd, mut req, new) = match &self.dialog {
            Some(Dialog::KeyPass(k)) => (k.cmd, k.req.clone(), k.new),
            Some(Dialog::Renew { known: true }) => (
                "release_keys_renew",
                json!({ "current": self.value("key-now", cx) }),
                true,
            ),
            Some(Dialog::Renew { known: false }) => {
                let place: u8 = self.value("key-place", cx).trim().parse().unwrap_or(0);
                if !(1..=9).contains(&place) {
                    return self.say(t("keys.place"));
                }
                ("release_keys_renew", json!({ "number": place }), true)
            }
            _ => return,
        };
        let pass = if new {
            let Some(p) = self.chosen("key-one", "key-two", MIN_KEY_PASSPHRASE, cx) else {
                return;
            };
            p
        } else {
            self.value("key-one", cx)
        };
        req["passphrase"] = Value::String(pass);
        self.act(cmd, req, window, cx, move |app, v, window, cx| {
            app.close_dialog(window, cx);
            if let Some(saved) = v["saved"].as_str() {
                app.say(tf("release.key_created", &[("name", saved)]));
                app.release = Value::Null;
            } else {
                app.release = v;
                if cmd.ends_with("_sign") {
                    app.say(t("release.signed"));
                }
            }
        });
    }
}
