//! The first start in three steps, and the password screen.
use gpui_kit::prelude::*;
use gpui_kit::*;
use serde_json::json;

use crate::app::{Cx, Flink, Page, Way};
use crate::look::{Kind, button, column, field, hint, icon, row, strong, title};
use crate::words::{t, tf};

pub const MIN_CODE: usize = 8;

impl Flink {
    /// Two fields for a new secret; `None` (with a notice) when they cannot be used.
    pub fn chosen(&mut self, a: &str, b: &str, least: usize, cx: &App) -> Option<String> {
        let (one, two) = (self.value(a, cx), self.value(b, cx));
        if one.chars().count() < least {
            self.say(tf("setup.passphrase_short", &[("n", &least.to_string())]));
        } else if one != two {
            self.say(t("setup.passphrase_mismatch"));
        } else {
            return Some(one);
        }
        None
    }

    pub fn create_account(&mut self, window: &mut Window, cx: &mut Cx) {
        let name = self.value("name", cx).trim().to_owned();
        cx.notify();
        if name.is_empty() {
            return self.say(t("setup.name_missing"));
        }
        let mut pass = String::new();
        if !self.value("pass", cx).is_empty() || !self.value("pass2", cx).is_empty() {
            let Some(p) = self.chosen("pass", "pass2", MIN_CODE, cx) else {
                return;
            };
            pass = p;
        }
        let password = !pass.is_empty();
        let req = json!({ "name": name, "passphrase": pass, "recovery": self.value("recovery", cx).trim() });
        self.say(t("setup.creating"));
        if !self.busy.insert("create_account".to_owned()) {
            return;
        }
        self.call(
            "create_account",
            req,
            window,
            cx,
            move |app, answer, window, cx| {
                app.busy.remove("create_account");
                match answer {
                    Ok(_) => {
                        app.status.account = true;
                        app.status.locked = false;
                        app.status.password = password;
                        app.say("");
                        app.show(Page::Connect(None), window, cx);
                    }
                    Err(code) => {
                        app.fail(&code);
                        if code == "passphrase_needed" {
                            app.open.insert("pass");
                        }
                    }
                }
            },
        );
    }

    pub fn unlock(&mut self, window: &mut Window, cx: &mut Cx) {
        let req = json!({ "passphrase": self.value("unlock", cx) });
        self.say(t("unlock.working"));
        self.act("unlock", req, window, cx, |app, _, window, cx| {
            app.say("");
            app.enter(window, cx);
        });
        let field = self.input("unlock", window, cx);
        field.update(cx, |i, cx| i.set_value("", window, cx));
    }

    pub fn setup_page(&mut self, window: &mut Window, cx: &mut Cx) -> impl IntoElement {
        let l = self.look;
        let (step, head, intro) = match self.page {
            Page::Name => (1, "setup.name_title", "setup.name_intro"),
            Page::Connect(_) => (2, "setup.connect_title", "setup.connect_intro"),
            Page::Share => (3, "invite.title", "invite.intro"),
            _ => (0, "unlock.title", "unlock.intro"),
        };
        let mut body = column().w_full().gap_4();
        match self.page.clone() {
            Page::Name => {
                let name = self.input("name", window, cx);
                let working = self.busy.contains("create_account");
                body = body
                    .child(field(l, t("field.name"), &name, Some(t("setup.name_hint"))))
                    .child(
                        button(l, "create", t("setup.create"), Kind::Primary)
                            .when(working, |b| b.opacity(0.5))
                            .on_click(cx.listener(|app, _, window, cx| app.create_account(window, cx))),
                    )
                    .child(self.fold("pass", t("setup.passphrase_optional"), cx));
                if self.open.contains("pass") {
                    let (a, b) = (self.input("pass", window, cx), self.input("pass2", window, cx));
                    body = body
                        .child(field(
                            l,
                            t("field.passphrase"),
                            &a,
                            Some(t("setup.passphrase_desktop")),
                        ))
                        .child(field(l, t("field.passphrase_repeat"), &b, None));
                }
                body = body.child(self.fold("recovery", t("setup.restore"), cx));
                if self.open.contains("recovery") {
                    let code = self.input("recovery", window, cx);
                    body = body.child(field(
                        l,
                        t("setup.restore_label"),
                        &code,
                        Some(t("setup.restore_hint")),
                    ));
                }
            }
            Page::Connect(None) => {
                for (id, way, picture) in [
                    ("invite", Way::Invite, "mail"),
                    ("host", Way::Host, "laptop"),
                    ("server", Way::Server, "server"),
                ] {
                    body = body.child(
                        self.choice(
                            id,
                            picture,
                            t(&format!("setup.{id}_title")),
                            t(&format!("setup.{id}_text")),
                        )
                        .on_click(cx.listener(move |app, _, window, cx| {
                            app.show(Page::Connect(Some(way)), window, cx);
                        })),
                    );
                }
                body = body.child(self.skip("setup.skip", cx));
            }
            Page::Connect(Some(way)) => {
                body = match way {
                    Way::Invite => body.child(self.add_form(window, cx)),
                    Way::Server => body.child(self.server_form(window, cx)),
                    Way::Host => body.child(hint(l, t("net.host_text"))).child(
                        button(l, "host", t("net.host_start"), Kind::Primary).on_click(cx.listener(
                            |app, _, window, cx| {
                                app.act("host_start", json!({}), window, cx, |app, _, window, cx| {
                                    app.show(Page::Share, window, cx);
                                });
                            },
                        )),
                    ),
                };
                body = body
                    .child(button(l, "other", t("setup.other"), Kind::Ghost).on_click(
                        cx.listener(|app, _, window, cx| app.show(Page::Connect(None), window, cx)),
                    ))
                    .child(self.skip("setup.skip", cx));
            }
            Page::Share => body = body.child(self.invite_box(cx)).child(self.skip("setup.open", cx)),
            _ => {
                let pass = self.input("unlock", window, cx);
                let working = self.busy.contains("unlock");
                body = body.child(field(l, t("field.passphrase"), &pass, None)).child(
                    button(l, "unlock", t("action.unlock"), Kind::Primary)
                        .when(working, |b| b.opacity(0.5))
                        .on_click(cx.listener(|app, _, window, cx| app.unlock(window, cx))),
                );
            }
        }
        let steps = (step > 0).then(|| {
            row()
                .gap_3()
                .child(row().gap_1p5().children((0..3).map(|i| {
                    div()
                        .size_2()
                        .rounded_full()
                        .bg(if i < step { l.accent } else { l.active })
                })))
                .child(hint(
                    l,
                    tf("setup.step", &[("n", &step.to_string()), ("of", "3")]),
                ))
        });
        column()
            .id("setup")
            .size_full()
            .overflow_y_scroll()
            .bg(l.rail)
            .child(
                column()
                    .flex_none()
                    .min_h_full()
                    .items_center()
                    .justify_center()
                    .p_6()
                    .child(
                        column()
                            .w_full()
                            .max_w(rems(30.))
                            .gap_4()
                            .p_8()
                            .rounded_2xl()
                            .bg(l.bg)
                            .child(
                                row()
                                    .gap_2()
                                    .child(icon("flink", l.accent))
                                    .child(strong("Flink")),
                            )
                            .children(steps)
                            .child(title(t(head)))
                            .child(div().text_color(l.muted).child(t(intro)))
                            .child(body),
                    ),
            )
    }

    fn skip(&self, key: &str, cx: &mut Cx) -> impl IntoElement {
        button(self.look, "skip", t(key), Kind::Ghost)
            .on_click(cx.listener(|app, _, window, cx| app.show(Page::Friends, window, cx)))
    }

    /// A line that shows or hides what follows it.
    pub fn fold(&self, key: &'static str, label: String, cx: &mut Cx) -> Stateful<Div> {
        let l = self.look;
        let open = self.open.contains(key);
        let arrow = icon("chevron", l.accent_text).size_4();
        row()
            .id(key)
            .role(Role::Button)
            .aria_label(label.clone())
            .aria_expanded(open)
            .tab_index(0)
            .focus_visible(|s| s.border_color(l.accent_text))
            .border_2()
            .border_color(transparent_black())
            .rounded_md()
            .gap_1()
            .py_1()
            .cursor_pointer()
            .text_sm()
            .text_color(l.accent_text)
            .child(if open {
                arrow.with_transformation(Transformation::rotate(percentage(0.25)))
            } else {
                arrow
            })
            .child(label)
            .on_click(cx.listener(move |app, _, _, cx| app.toggle(key, cx)))
    }

    /// A big button with a picture, a title and one line of explanation.
    pub fn choice(&self, id: &'static str, picture: &str, head: String, text: String) -> Stateful<Div> {
        let l = self.look;
        row()
            .id(id)
            .role(Role::Button)
            .aria_label(head.clone())
            .tab_index(0)
            .focus_visible(|s| s.border_color(l.accent_text))
            .border_2()
            .border_color(transparent_black())
            .gap_4()
            .p_4()
            .rounded_xl()
            .cursor_pointer()
            .bg(l.raised)
            .hover(|s| s.bg(l.hover))
            .child(icon(picture, l.accent_text).size_6())
            .child(
                column()
                    .min_w_0()
                    .flex_1()
                    .child(strong(head))
                    .child(hint(l, text)),
            )
    }
}
