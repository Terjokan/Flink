//! Small tasks above the current screen: invite, add a friend, new group, safety code, questions.
use gpui_kit::component::input::Input;
use gpui_kit::prelude::*;
use gpui_kit::*;
use serde_json::{Value, json};

use crate::app::{Cx, Dialog, Flink, Page, Preview, Section, parse, text};
use crate::look::{
    Kind, address, avatar, button, column, field, hint, icon_button, icon_label, problem, row, strong,
};
use crate::words::{t, tf};

impl Flink {
    pub fn dialog_view(&mut self, dialog: Dialog, window: &mut Window, cx: &mut Cx) -> impl IntoElement {
        let l = self.look;
        let mut body = column().w_full().gap_4();
        let head = match dialog {
            Dialog::Invite => {
                if !self.network.online {
                    body = body.child(
                        row()
                            .gap_3()
                            .p_3()
                            .rounded_lg()
                            .bg(l.bg)
                            .child(div().flex_1().min_w_0().child(t("invite.offline")))
                            .child(button(l, "set-up", t("net.set_up"), Kind::Secondary).on_click(
                                cx.listener(|app, _, window, cx| {
                                    app.show(Page::Settings(Section::Connection), window, cx);
                                }),
                            )),
                    );
                }
                body = body
                    .child(t("invite.intro"))
                    .child(self.invite_box(cx))
                    .child(row().justify_center().child(hint(l, t("invite.or"))))
                    .child(
                        icon_label(l, "have-link", Some("mail"), t("add.have_link"), Kind::Secondary)
                            .on_click(
                                cx.listener(|app, _, window, cx| app.open_dialog(Dialog::Add, window, cx)),
                            ),
                    );
                t("invite.title")
            }
            Dialog::Add => {
                body = body.child(self.add_form(window, cx));
                t("add.title")
            }
            Dialog::Group(chosen) => {
                let people: Vec<_> = self
                    .contacts
                    .iter()
                    .filter(|c| c.state == "accepted")
                    .cloned()
                    .collect();
                if people.is_empty() {
                    body = body.child(t("group.no_contacts")).child(
                        icon_label(l, "invite", Some("user-plus"), t("action.invite"), Kind::Primary)
                            .on_click(
                                cx.listener(|app, _, window, cx| app.open_dialog(Dialog::Invite, window, cx)),
                            ),
                    );
                } else {
                    let name = self.input("group", window, cx);
                    let rows = people.into_iter().map(|c| {
                        let on = chosen.contains(&c.id);
                        let id = c.id.clone();
                        row()
                            .id(SharedString::from(format!("pick-{}", c.id)))
                            .role(Role::CheckBox)
                            .aria_label(c.name.clone())
                            .tab_index(0)
                            .focus_visible(|s| s.border_color(l.accent_text))
                            .border_2()
                            .border_color(transparent_black())
                            .gap_3()
                            .p_1p5()
                            .rounded_lg()
                            .cursor_pointer()
                            .when(on, |d| d.bg(l.active))
                            .hover(|s| s.bg(l.hover))
                            .child(avatar(&c.name, &c.id, 1.9))
                            .child(div().flex_1().min_w_0().truncate().child(c.name))
                            .when(on, |d| d.child(crate::look::icon("shield-check", l.good)))
                            .on_click(cx.listener(move |app, _, _, cx| {
                                if let Some(Dialog::Group(chosen)) = &mut app.dialog
                                    && !chosen.remove(&id)
                                {
                                    chosen.insert(id.clone());
                                }
                                cx.notify();
                            }))
                    });
                    body = body
                        .child(field(l, t("group.name"), &name, None))
                        .child(strong(t("group.members")).text_sm())
                        .child(column().children(rows))
                        .child(
                            button(l, "create-group", t("action.create_group"), Kind::Primary)
                                .on_click(cx.listener(|app, _, window, cx| app.create_group(window, cx))),
                        );
                }
                t("group.title")
            }
            Dialog::Safety { id, name, code } => {
                let vars = [("name", name.as_str())];
                let digits: Vec<char> = code.chars().filter(char::is_ascii_digit).collect();
                let groups = digits.chunks(5).map(|c| c.iter().collect::<String>());
                let friend = name.clone();
                body = body
                    .child(tf("safety.intro", &vars))
                    .child(
                        row()
                            .flex_wrap()
                            .justify_center()
                            .gap_x_5()
                            .gap_y_2()
                            .p_4()
                            .rounded_lg()
                            .bg(l.field)
                            .text_xl()
                            .children(groups.map(|g| div().w(rems(4.)).child(g))),
                    )
                    .child(hint(l, tf("safety.mismatch", &vars)))
                    .child(
                        row().justify_end().child(
                            icon_label(
                                l,
                                "match",
                                Some("shield-check"),
                                t("action.codes_match"),
                                Kind::Primary,
                            )
                            .on_click(cx.listener(move |app, _, window, cx| {
                                let friend = friend.clone();
                                app.act(
                                    "mark_verified",
                                    json!({ "id": id }),
                                    window,
                                    cx,
                                    move |app, _, window, cx| {
                                        app.close_dialog(window, cx);
                                        app.say(tf("safety.verified", &[("name", &friend)]));
                                        app.refresh(window, cx);
                                    },
                                );
                            })),
                        ),
                    );
                tf("safety.title", &vars)
            }
            Dialog::Ask(ask) => {
                let run = ask.run.clone();
                let kind = if ask.danger { Kind::Danger } else { Kind::Primary };
                body = body.children(ask.body).child(
                    row()
                        .justify_end()
                        .gap_2()
                        .child(
                            button(l, "cancel", t("action.cancel"), Kind::Secondary)
                                .on_click(cx.listener(|app, _, window, cx| app.close_dialog(window, cx))),
                        )
                        .child(button(l, "yes", ask.yes, kind).on_click(cx.listener(
                            move |app, _, window, cx| {
                                app.close_dialog(window, cx);
                                run(app, window, cx);
                            },
                        ))),
                );
                ask.title
            }
            Dialog::KeyPass(k) => {
                body = body
                    .child(k.text.clone())
                    .child(self.key_pass_form(&k, window, cx));
                k.title
            }
            Dialog::Renew { known } => {
                body = body.child(self.renew_form(known, window, cx));
                t("keys.renew")
            }
        };
        row()
            .id("behind")
            .absolute()
            .inset_0()
            .occlude()
            .justify_center()
            .p_6()
            .bg(black().opacity(0.6))
            .on_click(cx.listener(|app, _, window, cx| app.close_dialog(window, cx)))
            .child(
                column()
                    .id("dialog")
                    .role(Role::Dialog)
                    .aria_label(head.clone())
                    .occlude()
                    .on_click(|_, _, cx| cx.stop_propagation())
                    .w_full()
                    .max_w(rems(30.))
                    .max_h_full()
                    .overflow_y_scroll()
                    .gap_4()
                    .p_5()
                    .rounded_2xl()
                    .shadow_lg()
                    .bg(l.raised)
                    .child(
                        row()
                            .flex_none()
                            .justify_between()
                            .child(strong(head).text_lg())
                            .child(
                                icon_button(l, "dialog-close", "close", t("action.close"))
                                    .on_click(cx.listener(|app, _, window, cx| app.close_dialog(window, cx))),
                            ),
                    )
                    .child(body.flex_none()),
            )
    }

    /// The own invite: a link to copy, the QR code on request.
    pub fn invite_box(&mut self, cx: &mut Cx) -> impl IntoElement {
        let l = self.look;
        let link = self.profile.invite_link.clone();
        let short: String = link.chars().take(60).collect();
        let fold = self
            .fold("qr", t("invite.show_qr"), cx)
            .on_click(cx.listener(|app, _, window, cx| {
                if app.qr.is_none() {
                    app.call("invite_qr", json!({}), window, cx, |app, v, _, _| match v {
                        Ok(v) => {
                            let dark: Vec<u8> = parse(v["modules"].clone());
                            let width = v["width"].as_u64().and_then(|w| usize::try_from(w).ok());
                            app.qr =
                                Some((width.unwrap_or(1).max(1), dark.iter().map(|d| *d != 0).collect()));
                        }
                        Err(code) => app.fail(&code),
                    });
                }
            }));
        let qr = self.qr.clone().filter(|_| self.open.contains("qr"));
        column()
            .gap_3()
            .child(strong(t("invite.link_label")).text_sm())
            .child(
                div()
                    .p_3()
                    .rounded_lg()
                    .bg(l.field)
                    .child(address(l, format!("{short}…"))),
            )
            .child(
                icon_label(l, "copy-link", Some("copy"), t("action.copy_link"), Kind::Primary)
                    .on_click(cx.listener(move |app, _, _, cx| app.copy(link.clone(), cx))),
            )
            .when(
                self.network.hosting
                    && self.network.public_host.is_empty()
                    && self.network.helping != "member",
                |d| d.child(hint(l, t("invite.home_only"))),
            )
            .child(fold)
            .children(qr.map(|(width, dark)| {
                #[allow(clippy::cast_precision_loss)]
                let side = px((260. / width as f32).floor().max(2.));
                row().justify_center().child(
                    column()
                        .id("qr-code")
                        .role(Role::Image)
                        .aria_label(t("invite.qr_label"))
                        .p_4()
                        .bg(white())
                        .children(dark.chunks(width).map(|line| {
                            row().children(
                                line.iter()
                                    .map(|on| div().size(side).bg(if *on { black() } else { white() })),
                            )
                        })),
                )
            }))
    }

    /// Paste an invite, see whose it is, send the request.
    pub fn add_form(&mut self, window: &mut Window, cx: &mut Cx) -> Div {
        let l = self.look;
        let link = self.input("link", window, cx);
        let own = matches!(&self.preview, Some(Ok(p)) if p.id == self.profile.account_id);
        let ready = matches!(self.preview, Some(Ok(_))) && !own && !self.busy.contains("add_contact");
        let mut form =
            column()
                .w_full()
                .gap_3()
                .child(field(l, t("add.link_label"), &link, Some(t("add.hint"))));
        match &self.preview {
            Some(Ok(p)) => {
                form = form.child(
                    row()
                        .gap_3()
                        .p_3()
                        .rounded_lg()
                        .bg(l.field)
                        .child(avatar(&p.name, &p.id, 2.5))
                        .child(
                            column()
                                .min_w_0()
                                .child(strong(p.name.clone()))
                                .child(hint(l, t(if own { "add.own" } else { "add.preview" }))),
                        ),
                );
                // The invite can name servers: say so before connecting to them.
                if !own && !p.servers.is_empty() {
                    let servers = p.servers.clone();
                    form = form.child(self.fold("servers", t("add.servers"), cx));
                    if self.open.contains("servers") {
                        form = form
                            .child(hint(l, t("add.servers_hint")))
                            .children(servers.into_iter().map(|s| address(l, s)));
                    }
                }
            }
            Some(Err(())) => form = form.child(problem(l, t("error.bad_invite"))),
            None => {}
        }
        form.child(
            button(l, "send-request", t("action.send_request"), Kind::Primary)
                .when(!ready, |b| b.opacity(0.5))
                .on_click(cx.listener(|app, _, window, cx| app.add_friend(window, cx))),
        )
    }

    pub fn check_link(&mut self, window: &mut Window, cx: &mut Cx) {
        let link = self.value("link", cx);
        self.preview = None;
        cx.notify();
        if link.trim().is_empty() {
            return;
        }
        self.call(
            "preview_invite",
            json!({ "link": link }),
            window,
            cx,
            move |app, v, _, cx| {
                // Only the answer to what is in the field now counts.
                if app.value("link", cx) == link {
                    app.preview = Some(v.map_err(|_| ()).map(|v| Preview {
                        name: text(&v, "name"),
                        id: text(&v, "accountId"),
                        servers: parse(v["servers"].clone()),
                    }));
                }
            },
        );
    }

    pub fn add_friend(&mut self, window: &mut Window, cx: &mut Cx) {
        if !matches!(&self.preview, Some(Ok(p)) if p.id != self.profile.account_id) {
            return;
        }
        self.say(t("add.sending"));
        let req = json!({ "link": self.value("link", cx) });
        self.act("add_contact", req, window, cx, |app, _, window, cx| {
            app.say(t("add.sent"));
            app.show(Page::Friends, window, cx);
        });
    }

    pub fn create_group(&mut self, window: &mut Window, cx: &mut Cx) {
        let Some(Dialog::Group(chosen)) = &self.dialog else {
            return;
        };
        let members: Vec<String> = chosen.iter().cloned().collect();
        let name = self.value("group", cx).trim().to_owned();
        cx.notify();
        if name.is_empty() || members.is_empty() {
            return self.say(t("group.missing"));
        }
        let req = json!({ "title": name, "members": members });
        self.act("create_group", req, window, cx, move |app, v, window, cx| {
            app.show(
                Page::Chat {
                    id: text(&v, "id"),
                    name,
                    group: true,
                },
                window,
                cx,
            );
        });
    }

    pub fn safety(&mut self, id: String, name: String, window: &mut Window, cx: &mut Cx) {
        self.act(
            "safety_code",
            json!({ "id": id }),
            window,
            cx,
            move |app, v, window, cx| {
                let code = text(&v, "code");
                app.open_dialog(Dialog::Safety { id, name, code }, window, cx);
            },
        );
    }

    pub fn block(&mut self, id: String, name: &str, window: &mut Window, cx: &mut Cx) {
        let vars = [("name", name)];
        let (head, body) = (tf("block.title", &vars), tf("block.text", &vars));
        self.ask(
            head,
            vec![body],
            t("action.block"),
            true,
            window,
            cx,
            move |app, window, cx| {
                app.act(
                    "block_contact",
                    json!({ "id": id }),
                    window,
                    cx,
                    |app, _, window, cx| {
                        app.show(Page::Friends, window, cx);
                    },
                );
            },
        );
    }

    pub fn server_form(&mut self, window: &mut Window, cx: &mut Cx) -> Div {
        let l = self.look;
        let state = self.input("server", window, cx);
        column()
            .w_full()
            .gap_3()
            .child(strong(t("net.address_label")).text_sm())
            .child(Input::new(&state).aria_label(t("net.address_label")))
            .child(hint(l, t("net.address_hint")))
            .child(
                button(l, "join", t("net.join"), Kind::Primary)
                    .when(self.busy.contains("add_server"), |b| b.opacity(0.5))
                    .on_click(cx.listener(|app, _, window, cx| app.add_server(window, cx))),
            )
    }

    pub fn add_server(&mut self, window: &mut Window, cx: &mut Cx) {
        let address = self.value("server", cx);
        if address.trim().is_empty() {
            return;
        }
        self.say(t("net.joining"));
        self.act(
            "add_server",
            json!({ "address": address }),
            window,
            cx,
            |app, v: Value, window, cx| {
                app.network = parse(v);
                app.say(t("net.joined"));
                app.input("server", window, cx)
                    .update(cx, |i, cx| i.set_value("", window, cx));
                if matches!(app.page, Page::Connect(_)) {
                    app.show(Page::Share, window, cx);
                }
            },
        );
    }
}
