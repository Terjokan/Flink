//! Settings in named sections: account, appearance, connection, privacy, lock, updates.
use gpui_kit::prelude::*;
use gpui_kit::*;
use serde_json::{Value, json};

use crate::app::{Cx, Flink, Page, Section, parse, text};
use crate::look::{
    Kind, address, avatar, button, card, card_title, column, field, hint, icon_button, icon_label, problem,
    row, state_dot, strong, switch, title,
};
use crate::setup::MIN_CODE;
use crate::words::{t, tf};

const SECTIONS: [(Section, &str, &str); 8] = [
    (Section::Account, "settings.account", "user"),
    (Section::Appearance, "settings.appearance", "palette"),
    (Section::Connection, "settings.connection", "server"),
    (Section::Privacy, "settings.privacy", "shield"),
    (Section::Notify, "settings.notify", "bell"),
    (Section::Calls, "settings.calls", "phone"),
    (Section::Lock, "settings.lock", "lock"),
    (Section::Updates, "settings.updates", "info"),
];

impl Flink {
    pub fn save_setting(&mut self, key: &'static str, value: &str, window: &mut Window, cx: &mut Cx) {
        self.settings.insert(key.to_owned(), value.to_owned());
        self.apply_settings(window, cx);
        if key.starts_with("call_") {
            self.apply_call_settings();
        }
        self.call(
            "set_setting",
            json!({ "key": key, "value": value }),
            window,
            cx,
            |app, v, _, _| match v {
                Ok(_) => app.say(t("settings.saved")),
                Err(code) => app.fail(&code),
            },
        );
        cx.notify();
    }

    fn on_off(&self, key: &'static str, label: &str, note: Option<&str>, cx: &mut Cx) -> Div {
        let on = self.setting(key) == "1";
        row()
            .w_full()
            .gap_6()
            .justify_between()
            .child(
                column()
                    .flex_1()
                    .min_w_0()
                    .child(strong(t(label)))
                    .children(note.map(|n| hint(self.look, t(n)))),
            )
            .child(
                switch(self.look, key, on, t(label)).on_click(cx.listener(move |app, _, window, cx| {
                    app.save_setting(key, if on { "0" } else { "1" }, window, cx);
                })),
            )
    }

    /// A row of buttons of which one is chosen.
    fn pick(&self, key: &'static str, options: &[(&'static str, String)], start: &str, cx: &mut Cx) -> Div {
        let l = self.look;
        let now = match self.setting(key) {
            "" => start,
            v => v,
        };
        row()
            .flex_wrap()
            .gap_1()
            .p_1()
            .rounded_xl()
            .bg(l.field)
            .children(options.iter().map(|(value, label)| {
                let value = *value;
                let kind = if value == now { Kind::Primary } else { Kind::Ghost };
                button(
                    l,
                    SharedString::from(format!("{key}-{value}")),
                    label.clone(),
                    kind,
                )
                .on_click(cx.listener(move |app, _, window, cx| app.save_setting(key, value, window, cx)))
            }))
    }

    pub fn settings_page(&mut self, section: Section, window: &mut Window, cx: &mut Cx) -> impl IntoElement {
        let l = self.look;
        let nav = column()
            .flex_none()
            .w_64()
            .h_full()
            .p_4()
            .gap_px()
            .bg(l.side)
            .child(
                hint(l, t("settings.title"))
                    .font_weight(FontWeight::SEMIBOLD)
                    .p_2(),
            )
            .children(SECTIONS.map(|(s, key, picture)| {
                self.nav_row(key, picture, t(key), s == section)
                    .on_click(cx.listener(move |app, _, window, cx| app.show(Page::Settings(s), window, cx)))
            }));
        let head = SECTIONS
            .iter()
            .find(|(s, _, _)| *s == section)
            .map_or("", |(_, key, _)| key);
        let body = column().w_full().gap_6();
        let body = match section {
            Section::Account => self.account(body, cx),
            Section::Appearance => {
                let theme = ["dark", "light", "system"].map(|v| (v, t(&format!("settings.theme_{v}"))));
                let langs = [("de", "Deutsch".to_owned()), ("en", "English".to_owned())];
                let lang = if crate::words::is_german() { "de" } else { "en" };
                body.child(strong(t("settings.theme")))
                    .child(self.pick("theme", &theme, "dark", cx))
                    .child(strong(t("settings.language")))
                    .child(self.pick("lang", &langs, lang, cx))
                    .child(self.on_off(
                        "big_text",
                        "settings.big_text",
                        Some("settings.big_text_hint"),
                        cx,
                    ))
            }
            Section::Connection => self.connection(body, window, cx),
            Section::Privacy => self.privacy(body, cx),
            Section::Notify => self.notifications(body, cx),
            Section::Calls => self.call_settings(body, window, cx),
            Section::Lock => self.lock_settings(body, window, cx),
            Section::Updates => {
                let updates = self.updates(cx);
                body.child(updates)
                    .child(self.on_off("auto_update", "update.auto", Some("update.auto_hint"), cx))
                    .child(self.release_card(window, cx))
            }
        };
        div().flex().size_full().child(nav).child(
            column()
                .id("settings-body")
                .flex_1()
                .min_w_0()
                .h_full()
                .overflow_y_scroll()
                .child(
                    column()
                        .flex_none()
                        .w_full()
                        .max_w(rems(46.))
                        .p_8()
                        .gap_6()
                        .child(row().justify_between().child(title(t(head))).child(
                            icon_button(l, "settings-close", "close", t("action.close")).on_click(
                                cx.listener(|app, _, window, cx| app.show(Page::Friends, window, cx)),
                            ),
                        ))
                        .child(body),
                ),
        )
    }

    fn account(&mut self, body: Div, cx: &mut Cx) -> Div {
        let l = self.look;
        let code = self.recovery.clone();
        body.child(
            card(l)
                .flex_row()
                .items_center()
                .gap_4()
                .child(avatar(&self.profile.name, &self.profile.account_id, 4.5))
                .child(
                    column()
                        .child(strong(self.profile.name.clone()))
                        .child(hint(l, t("settings.account_hint"))),
                ),
        )
        .child(
            card(l)
                .child(strong(t("settings.recovery")))
                .child(hint(l, t("settings.recovery_hint")))
                .child(match code {
                    Some(code) => {
                        let copied = code.clone();
                        column()
                            .w_full()
                            .items_start()
                            .gap_3()
                            .child(div().w_full().p_3().rounded_lg().bg(l.field).child(code))
                            .child(
                                icon_label(l, "copy-code", Some("copy"), t("action.copy"), Kind::Secondary)
                                    .on_click(cx.listener(move |app, _, _, cx| app.copy(copied.clone(), cx))),
                            )
                            .into_any_element()
                    }
                    None => button(l, "show-code", t("action.show_recovery"), Kind::Secondary)
                        .on_click(cx.listener(|app, _, window, cx| {
                            app.act("recovery_code", json!({}), window, cx, |app, v, _, _| {
                                app.recovery = Some(text(&v, "code"));
                            });
                        }))
                        .into_any_element(),
                }),
        )
    }

    fn network_act(&mut self, cmd: &str, req: Value, window: &mut Window, cx: &mut Cx) {
        self.act(cmd, req, window, cx, |app, v, window, cx| {
            app.network = parse(v);
            app.refresh(window, cx);
        });
    }

    fn connection(&mut self, body: Div, window: &mut Window, cx: &mut Cx) -> Div {
        let l = self.look;
        let n = self.network.clone();
        let note = match (n.online, n.servers.is_empty()) {
            (true, _) => "net.online_text",
            (_, false) => "net.retrying",
            _ => "net.offline_text",
        };
        let state = match n.helping.as_str() {
            "member" => "net.help_member",
            "home" => "net.help_home",
            _ => "net.help_off",
        };
        let help = card(l)
            .child(card_title(l, "users", "net.help_title"))
            .child(
                row()
                    .gap_2()
                    .child(state_dot(l, n.helping == "member"))
                    .child(div().flex_1().min_w_0().text_sm().child(t(state))),
            )
            .child(hint(l, tf("net.help_known", &[("n", &n.members.to_string())])))
            .child(self.on_off("help_network", "net.help_on", Some("net.help_hint"), cx))
            .child(self.on_off("open_router", "net.router_on", Some("net.router_hint"), cx));
        let mut host = card(l)
            .child(card_title(l, "laptop", "net.host_title"))
            .child(hint(l, t("net.host_text")));
        if n.hosting {
            host = host
                .child(
                    button(l, "host-stop", t("net.host_stop"), Kind::Secondary).on_click(cx.listener(
                        |app, _, window, cx| {
                            let body = vec![t("net.host_stop_text")];
                            app.ask(
                                t("net.host_stop_title"),
                                body,
                                t("net.host_stop"),
                                true,
                                window,
                                cx,
                                |app, window, cx| {
                                    app.network_act("host_stop", json!({}), window, cx);
                                },
                            );
                        },
                    )),
                )
                .child(strong(t("net.your_address")));
            if n.host_addresses.is_empty() {
                host = host.child(hint(l, t("net.no_address")));
            }
            host = host.children(n.host_addresses.iter().enumerate().map(|(i, a)| {
                let copied = a.clone();
                row()
                    .w_full()
                    .gap_3()
                    .child(address(l, a.clone()).flex_1())
                    .child(
                        icon_label(
                            l,
                            ("copy-address", i),
                            Some("copy"),
                            t("action.copy"),
                            Kind::Secondary,
                        )
                        .on_click(cx.listener(move |app, _, _, cx| app.copy(copied.clone(), cx))),
                    )
            }));
            host = host.child(self.fold("internet", t("net.internet_title"), cx));
            if self.open.contains("internet") {
                let public = self.input("public", window, cx);
                let port = n.host_port.unwrap_or(4001).to_string();
                host = host
                    .child(div().text_sm().child(tf("net.internet_text", &[("port", &port)])))
                    .child(field(
                        l,
                        t("net.public_label"),
                        &public,
                        Some(t("net.public_hint")),
                    ))
                    .child(
                        button(l, "save-public", t("action.save"), Kind::Primary)
                            .on_click(cx.listener(|app, _, window, cx| app.save_public_host(window, cx))),
                    );
            }
        } else {
            host = host.child(
                button(l, "host-start", t("net.host_start"), Kind::Primary)
                    .when(self.busy.contains("host_start"), |b| b.opacity(0.5))
                    .on_click(cx.listener(|app, _, window, cx| {
                        app.network_act("host_start", json!({}), window, cx);
                    })),
            );
        }
        let servers = n.servers.into_iter().map(|s| {
            let id = s.id.clone();
            row()
                .w_full()
                .gap_3()
                .child(state_dot(l, s.online))
                .child(
                    column()
                        .flex_1()
                        .min_w_0()
                        .child(div().text_sm().child(t(if s.online {
                            "net.server_up"
                        } else {
                            "net.server_down"
                        })))
                        .child(address(l, s.address)),
                )
                .when(s.removable, |d| {
                    d.child(
                        button(
                            l,
                            SharedString::from(format!("remove-{id}")),
                            t("action.remove"),
                            Kind::Ghost,
                        )
                        .on_click(cx.listener(move |app, _, window, cx| {
                            app.network_act("remove_server", json!({ "id": id }), window, cx);
                        })),
                    )
                })
        });
        let servers: Vec<_> = servers.collect();
        body.child(
            column()
                .child(
                    row()
                        .gap_2()
                        .child(state_dot(l, n.online))
                        .child(strong(t(if n.online { "net.online" } else { "net.offline" }))),
                )
                .child(hint(l, t(note))),
        )
        .child(help)
        .child(host)
        .child(
            card(l)
                .child(card_title(l, "server", "net.servers_title"))
                .child(hint(l, t("net.servers_text")))
                .children(servers)
                .child(self.server_form(window, cx)),
        )
    }

    pub fn save_public_host(&mut self, window: &mut Window, cx: &mut Cx) {
        let host = self.value("public", cx);
        self.act(
            "set_public_host",
            json!({ "host": host }),
            window,
            cx,
            |app, v, window, cx| {
                app.network = parse(v);
                app.say(t("settings.saved"));
                app.refresh(window, cx);
            },
        );
    }

    fn privacy(&mut self, body: Div, cx: &mut Cx) -> Div {
        let l = self.look;
        let blocked: Vec<_> = self
            .contacts
            .iter()
            .filter(|c| c.state == "blocked")
            .cloned()
            .collect();
        let keep = [
            ("0", t("settings.keep_forever")),
            ("30", tf("settings.keep_days", &[("n", "30")])),
            ("365", tf("settings.keep_days", &[("n", "365")])),
        ];
        body.child(
            card(l)
                .gap_5()
                .child(strong(t("privacy.who")))
                .child(self.on_off("requests", "privacy.requests", Some("privacy.requests_hint"), cx))
                .child(self.on_off(
                    "anonymous",
                    "settings.anonymous",
                    Some("settings.anonymous_hint"),
                    cx,
                ))
                .child(self.on_off(
                    "hide_my_ip",
                    "settings.hide_my_ip",
                    Some("settings.hide_my_ip_hint"),
                    cx,
                ))
                .child(
                    row()
                        .w_full()
                        .gap_6()
                        .child(
                            column()
                                .flex_1()
                                .min_w_0()
                                .child(strong(t("privacy.reset")))
                                .child(hint(l, t("privacy.reset_hint"))),
                        )
                        .child(
                            button(l, "reset", t("privacy.reset_button"), Kind::Secondary).on_click(
                                cx.listener(|app, _, window, cx| {
                                    let body = vec![t("privacy.reset_hint")];
                                    let yes = t("privacy.reset_button");
                                    app.ask(
                                        t("privacy.reset"),
                                        body,
                                        yes,
                                        false,
                                        window,
                                        cx,
                                        |app, window, cx| {
                                            app.act(
                                                "reset_invite",
                                                json!({}),
                                                window,
                                                cx,
                                                |app, _, window, cx| {
                                                    app.say(t("privacy.reset_done"));
                                                    app.refresh(window, cx);
                                                },
                                            );
                                        },
                                    );
                                }),
                            ),
                        ),
                )
                .child(strong(t("privacy.blocked")))
                .when(blocked.is_empty(), |d| {
                    d.child(hint(l, t("privacy.blocked_none")))
                })
                .children(blocked.into_iter().map(|c| {
                    row()
                        .w_full()
                        .gap_3()
                        .child(avatar(&c.name, &c.id, 1.9))
                        .child(strong(c.name.clone()).flex_1().min_w_0().truncate())
                        .child(
                            button(
                                l,
                                SharedString::from(format!("unblock-{}", c.id)),
                                t("privacy.unblock"),
                                Kind::Secondary,
                            )
                            .on_click(cx.listener(move |app, _, window, cx| {
                                let name = c.name.clone();
                                let req = json!({ "id": c.id });
                                app.act("unblock_contact", req, window, cx, move |app, _, window, cx| {
                                    app.say(tf("privacy.unblocked", &[("name", &name)]));
                                    app.refresh(window, cx);
                                });
                            })),
                        )
                })),
        )
        .child(self.on_off("previews", "privacy.previews", Some("privacy.previews_hint"), cx))
        .child(self.on_off("hide_messages", "privacy.hide", Some("privacy.hide_hint"), cx))
        .when(cfg!(windows), |d| {
            d.child(self.on_off(
                "block_capture",
                "privacy.capture",
                Some("privacy.capture_hint"),
                cx,
            ))
        })
        .child(
            column()
                .items_start()
                .gap_2()
                .child(strong(t("settings.retention")))
                .child(self.pick("retention_days", &keep, "0", cx))
                .child(hint(l, t("settings.retention_hint"))),
        )
    }

    fn call_settings(&mut self, body: Div, window: &mut Window, cx: &mut Cx) -> Div {
        let l = self.look;
        if self.devices.is_none() {
            self.devices = Some(Default::default());
            // Some drivers take their time.
            let found = cx.background_executor().spawn(async {
                [
                    flink_calls::microphones(),
                    flink_calls::speakers(),
                    flink_calls::cameras(),
                ]
            });
            cx.spawn_in(window, async move |this, cx| {
                let found = found.await;
                let _ = this.update(cx, |app, cx| {
                    app.devices = Some(found);
                    cx.notify();
                });
            })
            .detach();
        }
        let noise = ["strong", "light", "off"].map(|v| (v, t(&format!("calls.noise_{v}"))));
        let mut body = body
            .child(strong(t("calls.noise")))
            .child(self.pick("call_noise", &noise, "strong", cx))
            .child(hint(l, t("calls.noise_hint")));
        let devices = self.devices.clone().unwrap_or_default();
        for ((key, label, picture), names) in [
            ("call_mic", "calls.microphone", "mic"),
            ("call_speaker", "calls.speaker", "headphones"),
            ("call_camera", "calls.camera", "video"),
        ]
        .into_iter()
        .zip(devices)
        {
            let chosen = self.setting(key).to_owned();
            let all = std::iter::once((String::new(), t("calls.system")))
                .chain(names.into_iter().map(|n| (flink_calls::device_id(&n), n)));
            body = body.child(
                card(l)
                    .w_full()
                    .child(card_title(l, picture, label))
                    .children(all.map(|(id, name)| {
                        let on = id == chosen;
                        row()
                            .id(SharedString::from(format!("{key}-{id}")))
                            .role(Role::RadioButton)
                            .aria_label(name.clone())
                            .tab_index(0)
                            .focus_visible(|s| s.border_color(l.accent_text))
                            .border_2()
                            .border_color(transparent_black())
                            .w_full()
                            .gap_3()
                            .px_2()
                            .py_1()
                            .rounded_lg()
                            .cursor_pointer()
                            .hover(|s| s.bg(l.hover))
                            .child(state_dot(l, on))
                            .child(div().flex_1().min_w_0().child(name))
                            .on_click(
                                cx.listener(move |app, _, window, cx| app.save_setting(key, &id, window, cx)),
                            )
                    })),
            );
        }
        body.child(
            button(l, "devices-again", t("calls.refresh"), Kind::Secondary).on_click(cx.listener(
                |app, _, _, cx| {
                    app.devices = None;
                    cx.notify();
                },
            )),
        )
    }

    fn notifications(&mut self, body: Div, cx: &mut Cx) -> Div {
        let l = self.look;
        body.child(self.on_off("notify", "notify.on", Some("notify.on_hint"), cx))
            .child(self.on_off(
                "background",
                "notify.background",
                Some("notify.background_hint"),
                cx,
            ))
            .children(self.autostart.map(|on| {
                row()
                    .w_full()
                    .gap_6()
                    .justify_between()
                    .child(
                        column()
                            .flex_1()
                            .min_w_0()
                            .child(strong(t("notify.autostart")))
                            .child(hint(l, t("notify.autostart_hint"))),
                    )
                    .child(
                        switch(l, "autostart", on, t("notify.autostart")).on_click(cx.listener(
                            move |app, _, window, cx| {
                                app.act("autostart", json!({ "on": !on }), window, cx, |app, v, _, _| {
                                    app.autostart = Some(v["on"] == true);
                                    app.say(t("settings.saved"));
                                });
                            },
                        )),
                    )
            }))
    }

    /// Runs a password command, then empties the fields.
    fn lock_act(
        &mut self,
        cmd: &'static str,
        req: Value,
        done: &'static str,
        window: &mut Window,
        cx: &mut Cx,
    ) {
        self.act(cmd, req, window, cx, move |app, _, window, cx| {
            match cmd {
                "set_password" => app.status.password = true,
                "remove_password" => app.status.password = false,
                _ => {}
            }
            app.show(Page::Settings(Section::Lock), window, cx);
            app.say(t(done));
        });
    }

    pub fn save_password(&mut self, window: &mut Window, cx: &mut Cx) {
        cx.notify();
        let Some(password) = self.chosen("next", "again", MIN_CODE, cx) else {
            return;
        };
        let req = json!({ "current": self.value("now", cx), "password": password });
        self.lock_act("set_password", req, "lock.saved", window, cx);
    }

    pub fn remove_password(&mut self, window: &mut Window, cx: &mut Cx) {
        let req = json!({ "current": self.value("last", cx) });
        self.lock_act("remove_password", req, "lock.removed", window, cx);
    }

    pub fn save_emergency(&mut self, window: &mut Window, cx: &mut Cx) {
        cx.notify();
        let Some(code) = self.chosen("code", "code2", MIN_CODE, cx) else {
            return;
        };
        let req = json!({ "current": self.value("own", cx), "code": code });
        let body = vec![t("lock.emergency_sure")];
        let yes = t("lock.emergency_set");
        self.ask(
            t("lock.emergency_title"),
            body,
            yes,
            true,
            window,
            cx,
            move |app, window, cx| {
                app.lock_act("set_duress", req.clone(), "lock.emergency_saved", window, cx);
            },
        );
    }

    fn lock_settings(&mut self, body: Div, window: &mut Window, cx: &mut Cx) -> Div {
        let l = self.look;
        let least = tf("lock.new_hint", &[("n", &MIN_CODE.to_string())]);
        let has = self.status.password;
        let mut fields: Vec<AnyElement> = Vec::new();
        if !has || self.open.contains("change") {
            if has {
                let now = self.input("now", window, cx);
                fields.push(field(l, t("lock.current"), &now, None).into_any_element());
            }
            let (next, again) = (self.input("next", window, cx), self.input("again", window, cx));
            fields.push(field(l, t("lock.new"), &next, Some(least.clone())).into_any_element());
            fields.push(field(l, t("lock.repeat"), &again, None).into_any_element());
            fields.push(
                button(
                    l,
                    "save-lock",
                    t(if has { "lock.change" } else { "lock.set" }),
                    Kind::Primary,
                )
                .on_click(cx.listener(|app, _, window, cx| app.save_password(window, cx)))
                .into_any_element(),
            );
        }
        let first = card(l).child(card_title(l, "lock", "lock.title"));
        if !has {
            return body.child(first.child(hint(l, t("lock.off_text"))).children(fields));
        }
        let minutes = |n: &'static str| (n, tf("lock.minutes", &[("n", n)]));
        let auto = [
            ("0", t("lock.never")),
            minutes("1"),
            minutes("5"),
            minutes("15"),
            minutes("60"),
        ];
        let mut first = first
            .child(hint(l, t("lock.on_text")))
            .child(
                icon_label(l, "lock-here", Some("lock"), t("lock.now"), Kind::Primary)
                    .on_click(cx.listener(|app, _, window, cx| app.lock(window, cx))),
            )
            .child(strong(t("lock.auto")))
            .child(self.pick("auto_lock", &auto, "0", cx))
            .child(hint(l, t("lock.auto_hint")))
            .child(self.fold("change", t("lock.change"), cx))
            .children(fields)
            .child(self.fold("remove", t("lock.remove"), cx));
        if self.open.contains("remove") {
            let last = self.input("last", window, cx);
            first = first
                .child(hint(l, t("lock.remove_hint")))
                .child(field(l, t("lock.current"), &last, None))
                .child(
                    button(l, "remove-lock", t("lock.remove"), Kind::Danger)
                        .on_click(cx.listener(|app, _, window, cx| app.remove_password(window, cx))),
                );
        }
        let mut second = card(l)
            .child(card_title(l, "shield", "lock.emergency_title"))
            .child(t("lock.emergency_text"))
            .child(hint(l, t("lock.emergency_limits")))
            .child(self.fold("emergency", t("lock.emergency_open"), cx));
        if self.open.contains("emergency") {
            let own = self.input("own", window, cx);
            let (code, code2) = (self.input("code", window, cx), self.input("code2", window, cx));
            second = second
                .child(field(l, t("lock.current"), &own, None))
                .child(field(l, t("lock.emergency_code"), &code, Some(least)))
                .child(field(l, t("lock.emergency_repeat"), &code2, None))
                .child(
                    row()
                        .gap_2()
                        .child(
                            button(l, "emergency-set", t("lock.emergency_set"), Kind::Primary)
                                .on_click(cx.listener(|app, _, window, cx| app.save_emergency(window, cx))),
                        )
                        .child(
                            button(l, "emergency-clear", t("lock.emergency_clear"), Kind::Ghost).on_click(
                                cx.listener(|app, _, window, cx| {
                                    let req = json!({ "current": app.value("own", cx), "code": "" });
                                    app.lock_act("set_duress", req, "lock.emergency_cleared", window, cx);
                                }),
                            ),
                        ),
                );
        }
        body.child(first).child(second)
    }

    fn updates(&mut self, cx: &mut Cx) -> Div {
        let l = self.look;
        let u = self.update.clone();
        let v = u.latest.clone().unwrap_or_default();
        let line = |key: &str| tf(key, &[("v", &v)]);
        let mut box_ = card(l).child(strong(tf("update.version", &[("v", &u.version)])));
        if u.enabled && u.critical {
            box_ = box_.child(problem(l, t("update.critical")));
        }
        let act = |id: &'static str, label: &str, kind: Kind, cmd: &'static str, cx: &mut Cx| {
            button(l, id, t(label), kind).on_click(cx.listener(move |app, _, window, cx| {
                app.act(cmd, json!({}), window, cx, move |app, v, _, _| {
                    if cmd == "update_install" {
                        app.say(if v["restart"].as_bool() == Some(true) {
                            t("update.restarting")
                        } else {
                            tf("update.saved", &[("name", &text(&v, "saved"))])
                        });
                    } else {
                        app.update = parse(v);
                        if cmd == "update_check" {
                            app.say(t("update.checked"));
                        }
                    }
                });
            }))
        };
        box_ = if u.enabled {
            match u.phase.as_str() {
                "ready" => box_.child(line("update.ready")).child(act(
                    "install",
                    "update.install",
                    Kind::Primary,
                    "update_install",
                    cx,
                )),
                "loading" => box_.child(line("update.loading")).child(
                    div().w_full().h_2().rounded_full().bg(l.field).child(
                        div()
                            .h_full()
                            .rounded_full()
                            .bg(l.accent)
                            .w(relative(u.progress / 100.)),
                    ),
                ),
                "available" => box_.child(line("update.available")).child(act(
                    "load",
                    "action.download",
                    Kind::Primary,
                    "update_download",
                    cx,
                )),
                "failed" => box_.child(line("update.failed")).child(act(
                    "load",
                    "update.again",
                    Kind::Primary,
                    "update_download",
                    cx,
                )),
                _ => box_
                    .child(line(match (u.stale, &u.latest) {
                        (true, _) => "update.stale",
                        (_, Some(_)) => "update.current",
                        _ => "update.none",
                    }))
                    .child(act("check", "update.check", Kind::Secondary, "update_check", cx)),
            }
        } else {
            box_.child(hint(l, t("update.off")))
        };
        if let Some(sha) = u.sha256 {
            box_ = box_.child(self.fold("proof", t("update.proof"), cx));
            if self.open.contains("proof") {
                let who: Vec<String> = u.signers.iter().map(ToString::to_string).collect();
                box_ = box_
                    .child(tf("update.signers", &[("n", &who.join(", "))]))
                    .child(address(l, format!("SHA-256 {sha}")));
            }
        }
        box_
    }
}
