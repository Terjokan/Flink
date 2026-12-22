//! The three columns: groups, conversations, and the friends page or the open chat.
//! Links open only after a question that shows the whole address; files are fetched on request.
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use data_encoding::BASE64;
use gpui_kit::base::SelectableText;
use gpui_kit::component::input::{Input, Textarea};
use gpui_kit::prelude::*;
use gpui_kit::*;
use jiff::{Timestamp, ZonedDateTime, tz::TimeZone};
use serde_json::{Value, json};

use crate::app::{Cx, Dialog, Flink, Page, Section, text};
use crate::data::{Contact, Message};
use crate::look::{
    Kind, avatar, badge, button, card, column, hint, icon, icon_button, icon_label, problem, row, state_dot,
    strong, title,
};
use crate::words::{clean, is_german, t, tf};

const MAX_SEND: u64 = 100 * 1024 * 1024;
const MAX_TEXT: usize = 4000;
/// Messages by one person within this time stand under one name.
const TOGETHER: i64 = 5 * 60;
const EMOJI: &str = "😀 😁 😂 🤣 😊 😍 😘 😎 🤔 😅 😉 🙃 😴 😢 😭 😡 🥳 🤯 😱 🙈 👍 👎 👋 🙏 👏 💪 🤝 ✌️ 💜 💔 🔥 ✨ 🎉 🎂 ☕ 🍕 🚀 ✅ ❌ ❓";

fn local(at: i64) -> ZonedDateTime {
    Timestamp::from_second(at)
        .unwrap_or_default()
        .to_zoned_datetime(TimeZone::system())
}

pub fn clock(at: i64) -> String {
    local(at).strftime("%H:%M").to_string()
}

pub fn day(at: i64) -> String {
    let format = if is_german() { "%d.%m.%Y" } else { "%B %-d, %Y" };
    local(at).strftime(format).to_string()
}

#[allow(clippy::cast_precision_loss)]
fn file_size(n: u64) -> String {
    let mut v = n as f64;
    for unit in ["B", "KB", "MB"] {
        if v < 1024. {
            return if unit == "B" {
                format!("{n} B")
            } else {
                format!("{v:.1} {unit}")
            };
        }
        v /= 1024.;
    }
    format!("{v:.1} GB")
}

/// Where web addresses stand in a text.
fn links(s: &str) -> Vec<Range<usize>> {
    let lower = s.to_ascii_lowercase();
    let mut found = Vec::new();
    let mut at = 0;
    while let Some(next) = ["https://", "http://"]
        .iter()
        .filter_map(|p| lower[at..].find(p))
        .min()
    {
        let start = at + next;
        let end = s[start..]
            .find(|c: char| c.is_whitespace() || "<>\"'`".contains(c))
            .map_or(s.len(), |n| start + n);
        found.push(start..end);
        at = end;
    }
    found
}

struct Entry {
    id: String,
    name: String,
    group: bool,
    waiting: bool,
    last: i64,
    unread: u32,
    preview: String,
}

impl Flink {
    fn entry(&self, id: &str, name: &str, group: bool, waiting: bool) -> Entry {
        let chat = self.chats.get(id);
        let last = chat.and_then(|c| c.last.as_ref());
        let unread = chat.map_or(0, |c| c.unread);
        let covered = self.setting("hide_messages") == "1";
        let preview = match last {
            _ if waiting => t("list.waiting"),
            None => t(if group { "list.group_empty" } else { "list.empty" }),
            // Previews are off: the text stays encrypted until the chat is opened.
            Some(m) if unread > 0 && (m.hidden || covered) => t("list.new"),
            Some(m) if m.hidden || covered => {
                let today = day(Timestamp::now().as_second());
                let date = day(m.sent_at);
                if date == today { clock(m.sent_at) } else { date }
            }
            Some(m) => {
                let what = match &m.file {
                    Some(f) => tf("list.file", &[("name", &clean(&f.name))]),
                    None => clean(&m.text).replace('\n', " "),
                };
                if m.outgoing {
                    tf("list.you", &[("text", &what)])
                } else if group {
                    format!("{}: {what}", self.name_of(&m.sender))
                } else {
                    what
                }
            }
        };
        Entry {
            id: id.to_owned(),
            name: name.to_owned(),
            group,
            waiting,
            last: last.map_or(0, |m| m.sent_at),
            unread,
            preview,
        }
    }

    fn entries(&self, group: bool, cx: &App) -> Vec<Entry> {
        let wanted = self.value("filter", cx).trim().to_lowercase();
        let mut all: Vec<Entry> = if group {
            self.groups
                .iter()
                .filter(|g| g.member)
                .map(|g| self.entry(&g.id, &g.title, true, false))
                .collect()
        } else {
            self.contacts
                .iter()
                .filter(|c| c.state == "accepted" || c.state == "outgoing")
                .map(|c| self.entry(&c.id, &c.name, false, c.state == "outgoing"))
                .collect()
        };
        all.retain(|e| e.name.to_lowercase().contains(&wanted));
        all.sort_by(|a, b| b.last.cmp(&a.last).then_with(|| a.name.cmp(&b.name)));
        all
    }

    pub fn open_first_match(&mut self, window: &mut Window, cx: &mut Cx) {
        let first = self
            .entries(false, cx)
            .into_iter()
            .chain(self.entries(true, cx))
            .next();
        if let Some(e) = first {
            self.input("filter", window, cx)
                .update(cx, |i, cx| i.set_value("", window, cx));
            self.show(
                Page::Chat {
                    id: e.id,
                    name: e.name,
                    group: e.group,
                },
                window,
                cx,
            );
        }
    }

    fn open_chat(&self) -> &str {
        if let Page::Chat { id, .. } = &self.page {
            id
        } else {
            ""
        }
    }

    pub fn shell(&mut self, window: &mut Window, cx: &mut Cx) -> impl IntoElement {
        let main = match self.page.clone() {
            Page::Chat { id, name, group } => self.chat(&id, &name, group, window, cx).into_any_element(),
            _ => self.friends(cx).into_any_element(),
        };
        div()
            .flex()
            .size_full()
            .child(self.rail(cx))
            .child(self.sidebar(window, cx))
            .child(column().flex_1().min_w_0().h_full().child(main))
    }

    fn rail(&self, cx: &mut Cx) -> impl IntoElement {
        let l = self.look;
        let open = self.open_chat().to_owned();
        let mut groups = self.entries(true, cx);
        groups.sort_by(|a, b| a.name.cmp(&b.name));
        let in_group = groups.iter().any(|g| g.id == open);
        let round = |id: SharedString, label: String, active: bool| {
            row()
                .id(id)
                .role(Role::Button)
                .aria_label(label.clone())
                .tab_index(0)
                .focus_visible(|s| s.border_color(l.accent_text))
                .border_2()
                .border_color(transparent_black())
                .justify_center()
                .size_12()
                .flex_none()
                .cursor_pointer()
                .rounded_2xl()
                .bg(if active { l.accent_strong } else { l.bg })
                .hover(|s| s.bg(l.accent_strong))
                .tooltip(move |_, cx| {
                    let label = label.clone().into();
                    cx.new(|_| crate::look::Tip { l, label }).into()
                })
        };
        column()
            .id("rail")
            .flex_none()
            .w_20()
            .h_full()
            .items_center()
            .gap_2()
            .py_3()
            .overflow_y_scroll()
            .bg(l.rail)
            .child(
                round("home".into(), t("friends.title"), !in_group)
                    .child(icon("flink", if in_group { l.fg } else { white() }).size_8())
                    .on_click(cx.listener(|app, _, window, cx| app.show(Page::Friends, window, cx))),
            )
            .child(div().flex_none().w_8().h_0p5().bg(l.line))
            .children(groups.into_iter().map(|g| {
                let (id, name) = (g.id.clone(), g.name.clone());
                round(format!("rail-{id}").into(), name.clone(), id == open)
                    .relative()
                    .child(avatar(&g.name, &g.id, 2.4))
                    .children(badge(l, g.unread).map(|b| b.absolute().bottom_0().right_0()))
                    .on_click(cx.listener(move |app, _, window, cx| {
                        app.show(
                            Page::Chat {
                                id: id.clone(),
                                name: name.clone(),
                                group: true,
                            },
                            window,
                            cx,
                        );
                    }))
            }))
            .child(
                round("rail-add".into(), t("action.new_group"), false)
                    .child(icon("plus", l.good))
                    .on_click(cx.listener(|app, _, window, cx| {
                        app.open_dialog(Dialog::Group(Default::default()), window, cx);
                    })),
            )
    }

    fn list_row(&self, id: impl Into<ElementId>, label: String, active: bool) -> Stateful<Div> {
        let l = self.look;
        row()
            .id(id)
            .role(Role::Button)
            .aria_label(label)
            .tab_index(0)
            .focus_visible(|s| s.border_color(l.accent_text))
            .border_2()
            .border_color(transparent_black())
            .w_full()
            .flex_none()
            .gap_3()
            .px_2()
            .py_1()
            .rounded_lg()
            .cursor_pointer()
            .text_color(if active { l.fg } else { l.muted })
            .when(active, |d| d.bg(l.active))
            .hover(|s| s.bg(l.hover).text_color(l.fg))
    }

    pub fn nav_row(&self, id: &'static str, picture: &str, label: String, active: bool) -> Stateful<Div> {
        let color = if active { self.look.fg } else { self.look.muted };
        self.list_row(id, label.clone(), active)
            .min_h_10()
            .child(icon(picture, color))
            .child(div().flex_1().min_w_0().child(label))
    }

    fn sidebar(&mut self, window: &mut Window, cx: &mut Cx) -> impl IntoElement {
        let l = self.look;
        let filter = self.input("filter", window, cx);
        let searching = !filter.read(cx).value().trim().is_empty();
        let requests = self.contacts.iter().filter(|c| c.state == "incoming").count();
        let open = self.open_chat().to_owned();
        let mut list = column()
            .id("chats")
            .flex_1()
            .min_h_0()
            .overflow_y_scroll()
            .p_2()
            .gap_px();
        if !searching {
            list = list
                .child(
                    self.nav_row("friends", "users", t("friends.title"), self.page == Page::Friends)
                        .children(badge(l, u32::try_from(requests).unwrap_or(u32::MAX)))
                        .on_click(cx.listener(|app, _, window, cx| app.show(Page::Friends, window, cx))),
                )
                .child(
                    self.nav_row("invite", "user-plus", t("action.invite"), false)
                        .on_click(
                            cx.listener(|app, _, window, cx| app.open_dialog(Dialog::Invite, window, cx)),
                        ),
                );
        }
        for (group, head, add) in [
            (false, "list.people", "action.invite"),
            (true, "list.groups", "action.new_group"),
        ] {
            list = list.child(
                row()
                    .flex_none()
                    .justify_between()
                    .pt_3()
                    .pl_2()
                    .child(hint(l, t(head)).font_weight(FontWeight::SEMIBOLD))
                    .child(
                        icon_button(l, head, "plus", t(add))
                            .size_7()
                            .on_click(cx.listener(move |app, _, window, cx| {
                                let what = if group {
                                    Dialog::Group(Default::default())
                                } else {
                                    Dialog::Invite
                                };
                                app.open_dialog(what, window, cx);
                            })),
                    ),
            );
            list = list.children(self.entries(group, cx).into_iter().map(|e| {
                let page = Page::Chat {
                    id: e.id.clone(),
                    name: e.name.clone(),
                    group,
                };
                let strong_name = e.unread > 0 || e.id == open;
                self.list_row(SharedString::from(e.id.clone()), e.name.clone(), e.id == open)
                    .child(avatar(&e.name, &e.id, 2.3).when(e.waiting, |a| a.opacity(0.5)))
                    .child(
                        column()
                            .flex_1()
                            .min_w_0()
                            .child(
                                strong(e.name)
                                    .truncate()
                                    .when(strong_name, |d| d.text_color(l.fg)),
                            )
                            .child(
                                hint(l, e.preview)
                                    .truncate()
                                    .when(e.unread > 0, |d| d.text_color(l.fg)),
                            ),
                    )
                    .children(badge(l, e.unread))
                    .on_click(cx.listener(move |app, _, window, cx| app.show(page.clone(), window, cx)))
            }));
        }
        let online = self.network.online;
        let ready = (self.update.phase == "ready").then(|| self.update.latest.clone().unwrap_or_default());
        column()
            .flex_none()
            .w_72()
            .h_full()
            .bg(l.side)
            .child(
                div()
                    .p_2p5()
                    .border_b_1()
                    .border_color(l.rail)
                    .child(Input::new(&filter).aria_label(t("list.filter"))),
            )
            .child(list)
            .children(ready.map(|v| {
                div().p_2().child(
                    icon_label(
                        l,
                        "update-bar",
                        Some("download"),
                        tf("update.bar", &[("v", &v)]),
                        Kind::Primary,
                    )
                    .on_click(cx.listener(|app, _, window, cx| {
                        app.show(Page::Settings(Section::Updates), window, cx);
                    })),
                )
            }))
            .children(self.call_bar(cx))
            .child(
                row()
                    .flex_none()
                    .gap_1()
                    .p_2()
                    .bg(l.rail)
                    .child(
                        self.list_row("account", self.profile.name.clone(), false)
                            .flex_1()
                            .min_w_0()
                            .child(avatar(&self.profile.name, &self.profile.account_id, 2.3))
                            .child(
                                column()
                                    .min_w_0()
                                    .flex_1()
                                    .child(strong(self.profile.name.clone()).truncate().text_color(l.fg))
                                    .child(row().gap_1p5().child(state_dot(l, online)).child(hint(
                                        l,
                                        t(if online { "net.online" } else { "net.offline" }),
                                    ))),
                            )
                            .on_click(cx.listener(|app, _, window, cx| {
                                app.show(Page::Settings(Section::Connection), window, cx);
                            })),
                    )
                    .when(self.status.password, |d| {
                        d.child(
                            icon_button(l, "lock-now", "lock", t("lock.now"))
                                .on_click(cx.listener(|app, _, window, cx| app.lock(window, cx))),
                        )
                    })
                    .child(
                        icon_button(l, "settings", "gear", t("action.settings")).on_click(cx.listener(
                            |app, _, window, cx| app.show(Page::Settings(Section::Account), window, cx),
                        )),
                    ),
            )
    }

    fn header(&self) -> Div {
        row()
            .flex_none()
            .min_h(rems(3.5))
            .gap_3()
            .px_4()
            .py_1()
            .border_b_1()
            .border_color(self.look.rail)
    }

    fn friends(&mut self, cx: &mut Cx) -> impl IntoElement {
        let l = self.look;
        let requests: Vec<Contact> = self
            .contacts
            .iter()
            .filter(|c| c.state == "incoming")
            .cloned()
            .collect();
        let mut friends: Vec<Contact> = self
            .contacts
            .iter()
            .filter(|c| c.state == "accepted" || c.state == "outgoing")
            .cloned()
            .collect();
        friends.sort_by(|a, b| a.name.cmp(&b.name));
        let head = self
            .header()
            .child(icon("users", l.fg))
            .child(strong(t("friends.title")).flex_1())
            .child(
                icon_label(l, "have-link", Some("mail"), t("add.have_link"), Kind::Secondary)
                    .on_click(cx.listener(|app, _, window, cx| app.open_dialog(Dialog::Add, window, cx))),
            )
            .child(
                icon_label(
                    l,
                    "invite-top",
                    Some("user-plus"),
                    t("action.invite"),
                    Kind::Primary,
                )
                .on_click(cx.listener(|app, _, window, cx| app.open_dialog(Dialog::Invite, window, cx))),
            );
        let line = |c: &Contact, sub: String| {
            row()
                .w_full()
                .gap_3()
                .p_2()
                .border_t_1()
                .border_color(l.line)
                .hover(|s| s.bg(l.raised))
                .child(avatar(&c.name, &c.id, 2.5))
                .child(
                    column()
                        .flex_1()
                        .min_w_0()
                        .child(strong(c.name.clone()).truncate())
                        .child(hint(l, sub)),
                )
        };
        let mut body = column()
            .id("friends-page")
            .flex_1()
            .min_h_0()
            .overflow_y_scroll()
            .p_5()
            .gap_6();
        if !self.network.online {
            let text = if self.network.servers.is_empty() {
                "net.offline_text"
            } else {
                "net.retrying"
            };
            body = body.child(
                card(l)
                    .flex_none()
                    .flex_row()
                    .items_center()
                    .child(
                        column()
                            .flex_1()
                            .min_w_0()
                            .child(strong(t("net.offline")))
                            .child(hint(l, t(text))),
                    )
                    .child(
                        button(l, "net-set-up", t("net.set_up"), Kind::Primary).on_click(cx.listener(
                            |app, _, window, cx| app.show(Page::Settings(Section::Connection), window, cx),
                        )),
                    ),
            );
        }
        let count = |key: &str, n: usize| hint(l, tf(key, &[("n", &n.to_string())])).pb_2();
        if !requests.is_empty() {
            body =
                body.child(
                    column()
                        .flex_none()
                        .child(count("friends.requests", requests.len()))
                        .children(requests.iter().map(|c| {
                            let (yes, no) = (c.clone(), c.clone());
                            line(c, t("friends.wants"))
                                .child(
                                    button(
                                        l,
                                        SharedString::from(format!("yes-{}", c.id)),
                                        t("action.accept"),
                                        Kind::Primary,
                                    )
                                    .on_click(cx.listener(
                                        move |app, _, window, cx| app.accept(yes.clone(), window, cx),
                                    )),
                                )
                                .child(
                                    button(
                                        l,
                                        SharedString::from(format!("no-{}", c.id)),
                                        t("action.block"),
                                        Kind::Secondary,
                                    )
                                    .on_click(cx.listener(
                                        move |app, _, window, cx| {
                                            app.block(no.id.clone(), &no.name, window, cx);
                                        },
                                    )),
                                )
                        })),
                );
        }
        if !friends.is_empty() {
            body = body.child(
                column()
                    .flex_none()
                    .child(count("friends.all", friends.len()))
                    .children(friends.iter().map(|c| {
                        let sub = match (c.state.as_str(), c.verified) {
                            ("outgoing", _) => "list.waiting",
                            (_, true) => "friends.verified",
                            _ => "friends.unverified",
                        };
                        let page = Page::Chat {
                            id: c.id.clone(),
                            name: c.name.clone(),
                            group: false,
                        };
                        line(c, t(sub)).child(
                            button(
                                l,
                                SharedString::from(format!("open-{}", c.id)),
                                t("action.message"),
                                Kind::Secondary,
                            )
                            .on_click(
                                cx.listener(move |app, _, window, cx| app.show(page.clone(), window, cx)),
                            ),
                        )
                    })),
            );
        } else if requests.is_empty() {
            body = body.child(
                column().flex_1().justify_center().items_center().child(
                    column()
                        .w_full()
                        .max_w(rems(28.))
                        .gap_3()
                        .child(title(t("friends.empty_title")).text_center())
                        .child(hint(l, t("friends.empty_text")).text_center())
                        .child(
                            self.choice(
                                "first-invite",
                                "user-plus",
                                t("action.invite"),
                                t("friends.invite_text"),
                            )
                            .on_click(cx.listener(|app, _, window, cx| {
                                app.open_dialog(Dialog::Invite, window, cx);
                            })),
                        )
                        .child(
                            self.choice("first-link", "mail", t("add.have_link"), t("friends.link_text"))
                                .on_click(
                                    cx.listener(|app, _, window, cx| {
                                        app.open_dialog(Dialog::Add, window, cx)
                                    }),
                                ),
                        ),
                ),
            );
        }
        column().size_full().child(head).child(body)
    }

    fn accept(&mut self, c: Contact, window: &mut Window, cx: &mut Cx) {
        self.act(
            "accept_contact",
            json!({ "id": c.id }),
            window,
            cx,
            move |app, _, window, cx| {
                app.say(tf("friends.accepted", &[("name", &c.name)]));
                if let Some(known) = app.contacts.iter_mut().find(|k| k.id == c.id) {
                    "accepted".clone_into(&mut known.state);
                }
                app.show(
                    Page::Chat {
                        id: c.id,
                        name: c.name,
                        group: false,
                    },
                    window,
                    cx,
                );
            },
        );
    }

    fn chat(
        &mut self,
        id: &str,
        name: &str,
        group: bool,
        window: &mut Window,
        cx: &mut Cx,
    ) -> impl IntoElement {
        let l = self.look;
        let contact = self.contacts.iter().find(|c| c.id == id && !group).cloned();
        let members = self
            .groups
            .iter()
            .find(|g| g.id == id)
            .map_or(0, |g| g.members.len());
        let waiting = contact.as_ref().is_some_and(|c| c.state == "outgoing");
        let sub = match (group, waiting) {
            (true, _) => tf("group.count", &[("n", &members.to_string())]),
            (_, true) => t("list.waiting"),
            _ => t("chat.encrypted"),
        };
        let head = self
            .header()
            .child(avatar(name, id, 1.9))
            .child(
                column()
                    .flex_1()
                    .min_w_0()
                    .child(strong(name.to_owned()).truncate())
                    .child(hint(l, sub)),
            )
            .when(!group && !waiting, |d| d.child(self.call_buttons(id, cx)))
            .child(
                icon_button(
                    l,
                    "details",
                    if group { "users" } else { "info" },
                    t("chat.details"),
                )
                .on_click(cx.listener(|app, _, _, cx| {
                    app.details = !app.details;
                    cx.notify();
                })),
            );
        let messages = list(self.list.clone(), cx.processor(Self::message))
            .flex_1()
            .min_h_0()
            .w_full();
        let foot = if waiting {
            div()
                .p_4()
                .child(card(l).child(tf("chat.waiting", &[("name", name)])))
                .into_any_element()
        } else {
            self.composer(id, name, group, window, cx).into_any_element()
        };
        let mut main = column()
            .id("chat-main")
            .flex_1()
            .min_w_0()
            .h_full()
            .child(messages)
            .child(foot);
        if !group && !waiting {
            main = main
                .drag_over::<ExternalPaths>(move |s, _, _, _| s.bg(l.raised))
                .on_drop(cx.listener(|app, files: &ExternalPaths, window, cx| {
                    if let Some(path) = files.paths().first() {
                        app.offer_file(path.clone(), window, cx);
                    }
                }));
        }
        let call = self.call_in_chat(id, cx);
        let panel = self.details.then(|| self.panel(id, name, contact, cx));
        column()
            .size_full()
            .child(head)
            .children(call)
            .child(div().flex().flex_1().min_h_0().child(main).children(panel))
    }

    fn panel(&self, id: &str, name: &str, contact: Option<Contact>, cx: &mut Cx) -> impl IntoElement {
        let l = self.look;
        let mut panel = column()
            .id("panel")
            .flex_none()
            .w_64()
            .h_full()
            .overflow_y_scroll()
            .p_4()
            .gap_4()
            .bg(l.side);
        let Some(c) = contact else {
            let Some(g) = self.groups.iter().find(|g| g.id == id) else {
                return panel;
            };
            let mut people: Vec<_> = g.members.iter().map(|m| (m, self.name_of(&m.id))).collect();
            people.sort_by(|a, b| b.0.admin.cmp(&a.0.admin).then_with(|| a.1.cmp(&b.1)));
            return panel
                .child(strong(tf("group.count", &[("n", &people.len().to_string())])))
                .children(people.into_iter().map(|(m, name)| {
                    let own = m.id == self.profile.account_id;
                    let shown = if own {
                        tf("group.you", &[("name", &name)])
                    } else {
                        name.clone()
                    };
                    row()
                        .gap_2()
                        .child(avatar(&name, &m.id, 1.9))
                        .child(div().flex_1().min_w_0().truncate().child(shown))
                        .when(m.admin, |d| d.child(hint(l, t("group.admin"))))
                }));
        };
        let vars = [("name", name)];
        let (own_id, own_name) = (c.id.clone(), c.name.clone());
        panel = panel
            .child(
                column()
                    .items_center()
                    .gap_2()
                    .child(avatar(name, id, 4.5))
                    .child(strong(name.to_owned()).text_center()),
            )
            .child(
                card(l)
                    .child(crate::look::card_title(
                        l,
                        if c.verified { "shield-check" } else { "shield" },
                        if c.verified {
                            "friends.verified"
                        } else {
                            "friends.unverified"
                        },
                    ))
                    .child(hint(
                        l,
                        tf(
                            if c.verified {
                                "chat.verified_text"
                            } else {
                                "chat.unverified"
                            },
                            &vars,
                        ),
                    ))
                    .when(c.state == "accepted", |d| {
                        let key = if c.verified {
                            "action.show_safety_code"
                        } else {
                            "action.safety_code"
                        };
                        d.child(
                            button(l, "safety", t(key), Kind::Secondary)
                                .w_full()
                                .px_2()
                                .text_xs()
                                .text_center()
                                .on_click(cx.listener(move |app, _, window, cx| {
                                    app.safety(own_id.clone(), own_name.clone(), window, cx);
                                })),
                        )
                    }),
            );
        panel.child(
            button(l, "block", t("action.block"), Kind::Ghost).on_click(
                cx.listener(move |app, _, window, cx| app.block(c.id.clone(), &c.name, window, cx)),
            ),
        )
    }

    /// One line of the message list. Line 0 is the start of the chat or the way to older ones.
    fn message(&mut self, at: usize, _: &mut Window, cx: &mut Cx) -> AnyElement {
        let l = self.look;
        let Page::Chat { id, name, group } = self.page.clone() else {
            return div().into_any_element();
        };
        if at == 0 {
            if self.messages.len() >= self.limit {
                return row()
                    .justify_center()
                    .p_3()
                    .child(
                        button(l, "older", t("chat.older"), Kind::Secondary).on_click(cx.listener(
                            |app, _, window, cx| {
                                app.limit += crate::app::PAGE * 2;
                                app.refresh(window, cx);
                            },
                        )),
                    )
                    .into_any_element();
            }
            let key = if group { "chat.start_group" } else { "chat.start" };
            return column()
                .gap_2()
                .p_4()
                .child(avatar(&name, &id, 4.5))
                .child(title(name.clone()))
                .child(hint(l, tf(key, &[("name", &name)])))
                .into_any_element();
        }
        let me = self.profile.account_id.clone();
        let author = |m: &Message| {
            if m.outgoing {
                me.clone()
            } else if group {
                m.sender.clone()
            } else {
                id.clone()
            }
        };
        let Some(m) = self.messages.get(at - 1).cloned() else {
            // Being sent right now.
            let Some(text) = self.sending.get(at - 1 - self.messages.len()).cloned() else {
                return div().into_any_element();
            };
            return row()
                .items_start()
                .gap_4()
                .px_4()
                .pt_3()
                .opacity(0.6)
                .child(avatar(&self.profile.name, &me, 2.5))
                .child(
                    column()
                        .flex_1()
                        .min_w_0()
                        .child(strong(self.profile.name.clone()).text_color(l.accent_text))
                        .child(clean(&text))
                        .child(hint(l, t("chat.sending"))),
                )
                .into_any_element();
        };
        let who = author(&m);
        let before = (at >= 2).then(|| &self.messages[at - 2]);
        let new_day = before.is_none_or(|b| day(b.sent_at) != day(m.sent_at));
        let joined = !new_day && before.is_some_and(|b| author(b) == who && m.sent_at - b.sent_at < TOGETHER);
        let shown = self.name_of(&who);
        let mut body = column().flex_1().min_w_0().gap_0p5();
        if !joined {
            body = body.child(
                row()
                    .gap_2()
                    .child(strong(shown.clone()).when(m.outgoing, |d| d.text_color(l.accent_text)))
                    .child(div().text_xs().text_color(l.muted).child(clock(m.sent_at))),
            );
        }
        if !m.text.is_empty() {
            body = body.child(self.covered(&m, self.message_text(&m, cx), cx));
        }
        if m.file.is_some() {
            let file = self.file(&id, &m, cx);
            let picture = self.got.get(&m.id).is_some_and(|g| g.picture.is_some());
            body = body.child(if picture { self.covered(&m, file, cx) } else { file });
        }
        body = body.children(if m.failed {
            Some(problem(l, t("chat.not_delivered")))
        } else if m.waiting {
            Some(hint(l, t("chat.queued")).text_xs())
        } else if m.outgoing {
            Some(hint(l, self.arrival(&m, &id, group)).text_xs())
        } else {
            None
        });
        let copied = m.text.clone();
        let name = SharedString::from(format!("m-{}", m.id));
        let line = row()
            .id(name.clone())
            .group(name.clone())
            .relative()
            .items_start()
            .gap_4()
            .px_4()
            .py_0p5()
            .when(!joined, |d| d.mt_3())
            .hover(|s| s.bg(l.raised))
            .child(if joined {
                div()
                    .flex_none()
                    .w(rems(2.5))
                    .text_right()
                    .text_xs()
                    .text_color(transparent_black())
                    .group_hover(name.clone(), |s| s.text_color(l.muted))
                    .child(clock(m.sent_at))
            } else {
                avatar(&shown, &who, 2.5)
            })
            .child(body)
            .when(!copied.is_empty(), |d| {
                d.child(
                    div()
                        .absolute()
                        .top_0()
                        .right_3()
                        .invisible()
                        .group_hover(name, Styled::visible)
                        .child(
                            icon_button(
                                l,
                                SharedString::from(format!("copy-{}", m.id)),
                                "copy",
                                t("action.copy"),
                            )
                            .size_7()
                            .bg(l.side)
                            .on_click(cx.listener(move |app, _, _, cx| app.copy(copied.clone(), cx))),
                        ),
                )
            });
        column()
            .w_full()
            .when(new_day, |d| {
                let rule = || div().flex_1().h_px().bg(l.line);
                d.child(
                    row()
                        .gap_3()
                        .px_4()
                        .pt_4()
                        .child(rule())
                        .child(hint(l, day(m.sent_at)).text_xs())
                        .child(rule()),
                )
            })
            .child(line)
            .into_any_element()
    }

    /// With hidden messages a text keeps its place but shows only while pointed at.
    fn covered(&self, m: &Message, content: AnyElement, cx: &mut Cx) -> AnyElement {
        if self.setting("hide_messages") != "1" {
            return content;
        }
        let l = self.look;
        let shown = self.uncovered.as_ref() == Some(&m.id);
        let id = m.id.clone();
        row()
            .child(
                div()
                    .id(SharedString::from(format!("c-{id}")))
                    .rounded_md()
                    .when(!shown, |d| d.bg(l.field))
                    .on_hover(cx.listener(move |app, over: &bool, _, cx| {
                        if *over {
                            app.uncovered = Some(id.clone());
                        } else if app.uncovered.as_ref() == Some(&id) {
                            app.uncovered = None;
                        }
                        cx.notify();
                    }))
                    .child(div().when(!shown, |d| d.opacity(0.)).child(content)),
            )
            .into_any_element()
    }

    fn message_text(&self, m: &Message, cx: &mut Cx) -> AnyElement {
        let l = self.look;
        let shown = clean(&m.text);
        let found = links(&shown);
        let id = SharedString::from(format!("t-{}", m.id));
        if found.is_empty() {
            return SelectableText::new(id, shown)
                .in_paint_order()
                .selection_color(l.accent.opacity(0.4))
                .into_any_element();
        }
        let style = HighlightStyle {
            color: Some(l.accent_text),
            underline: Some(UnderlineStyle {
                thickness: px(1.),
                ..Default::default()
            }),
            ..Default::default()
        };
        let targets: Vec<String> = found.iter().map(|r| shown[r.clone()].to_owned()).collect();
        let styled = StyledText::new(shown).with_highlights(found.iter().map(|r| (r.clone(), style)));
        let app = cx.entity().downgrade();
        InteractiveText::new(id, styled)
            .on_click(found, move |n, window, cx| {
                let _ = app.update(cx, |app, cx| app.open_link(&targets[n], window, cx));
            })
            .into_any_element()
    }

    /// Shows the full address, also with international characters decoded, before opening it.
    fn open_link(&mut self, raw: &str, window: &mut Window, cx: &mut Cx) {
        let checked = url::Url::parse(raw)
            .ok()
            .filter(|u| matches!(u.scheme(), "http" | "https"));
        let Some(url) = checked else {
            self.say(t("link.refused"));
            return cx.notify();
        };
        let mut body = vec![t("link.text"), raw.to_owned()];
        if let Some(host) = url.host_str() {
            let (readable, _) = idna::domain_to_unicode(host);
            if readable != host {
                body.extend([t("link.decoded"), url.as_str().replacen(host, &readable, 1)]);
            }
        }
        let href = url.to_string();
        self.ask(
            t("link.title"),
            body,
            t("action.open"),
            false,
            window,
            cx,
            move |app, window, cx| {
                app.act("open_link", json!({ "url": href }), window, cx, |_, _, _, _| {});
            },
        );
    }

    fn file(&self, chat: &str, m: &Message, cx: &mut Cx) -> AnyElement {
        let l = self.look;
        let Some(f) = &m.file else {
            return div().into_any_element();
        };
        let name = clean(&f.name);
        let got = self.got.get(&m.id);
        let req = json!({ "chat": chat, "message": m.id });
        let special = [
            (".flink-keys", "keys.review", "release_keys_import"),
            (".flink-update", "release.review", "release_import"),
        ]
        .into_iter()
        .find(|(end, _, _)| f.name.ends_with(end));
        let id = SharedString::from(format!("f-{}", m.id));
        let (message, shown) = (m.id.clone(), name.clone());
        let action = if m.outgoing {
            None
        } else if got.is_some_and(|g| g.busy) {
            Some(button(l, id, "…", Kind::Secondary).opacity(0.5))
        } else if let Some((_, key, cmd)) = special {
            Some(
                button(l, id, t(key), Kind::Secondary).on_click(cx.listener(move |app, _, window, cx| {
                    let import = req.clone();
                    app.act(
                        "download_file",
                        req.clone(),
                        window,
                        cx,
                        move |app, _, window, cx| {
                            app.act(cmd, import, window, cx, |app, v, window, cx| {
                                app.open.insert("release");
                                app.show(Page::Settings(Section::Updates), window, cx);
                                app.release = v;
                            });
                        },
                    );
                })),
            )
        } else if let Some(risky) = got.and_then(|g| g.saved) {
            Some(
                button(l, id, t("action.open"), Kind::Secondary).on_click(cx.listener(
                    move |app, _, window, cx| {
                        let req = req.clone();
                        if risky {
                            let body = vec![tf("file.risky_text", &[("name", &shown)])];
                            app.ask(
                                t("file.risky_title"),
                                body,
                                t("action.open_anyway"),
                                true,
                                window,
                                cx,
                                move |app, window, cx| {
                                    app.act("open_file", req.clone(), window, cx, |_, _, _, _| {});
                                },
                            );
                        } else {
                            app.act("open_file", req, window, cx, |_, _, _, _| {});
                        }
                    },
                )),
            )
        } else {
            let picture = matches!(
                f.mime.as_str(),
                "image/png" | "image/jpeg" | "image/webp" | "image/gif"
            );
            let key = if picture {
                "action.preview"
            } else {
                "action.download"
            };
            Some(
                button(l, id, t(key), Kind::Secondary).on_click(cx.listener(move |app, _, window, cx| {
                    app.download(message.clone(), &shown, req.clone(), window, cx);
                })),
            )
        };
        column()
            .max_w(rems(28.))
            .gap_3()
            .p_3()
            .rounded_xl()
            .border_1()
            .border_color(l.line)
            .bg(l.side)
            .child(
                row()
                    .gap_3()
                    .child(icon("file", l.muted))
                    .child(
                        column()
                            .flex_1()
                            .min_w_0()
                            .child(strong(name).truncate())
                            .child(hint(l, file_size(f.size))),
                    )
                    .children(action),
            )
            .children(got.and_then(|g| g.picture.clone()).map(|p| {
                img(p)
                    .max_w_full()
                    .max_h(rems(22.))
                    .object_fit(ObjectFit::Contain)
                    .rounded_lg()
            }))
            .into_any_element()
    }

    fn download(&mut self, message: String, name: &str, req: Value, window: &mut Window, cx: &mut Cx) {
        self.got.entry(message.clone()).or_default().busy = true;
        self.say(tf("file.downloading", &[("name", name)]));
        let preview = req.clone();
        self.call("download_file", req, window, cx, move |app, v, window, cx| {
            let Some(got) = app.got.get_mut(&message) else {
                return;
            };
            got.busy = false;
            let v = match v {
                Ok(v) => v,
                Err(code) => return app.fail(&code),
            };
            got.saved = Some(v["risky"].as_bool().unwrap_or(true));
            app.say(tf("file.saved", &[("name", &text(&v, "name"))]));
            if v["image"].as_bool() == Some(true) {
                app.call("file_preview", preview, window, cx, move |app, v, _, _| {
                    let picture = v.ok().and_then(|v| {
                        let format = match text(&v, "mime").as_str() {
                            "image/png" => ImageFormat::Png,
                            "image/jpeg" => ImageFormat::Jpeg,
                            "image/webp" => ImageFormat::Webp,
                            "image/gif" => ImageFormat::Gif,
                            _ => return None,
                        };
                        let bytes = BASE64.decode(text(&v, "data").as_bytes()).ok()?;
                        Some(Arc::new(Image::from_bytes(format, bytes)))
                    });
                    match app.got.get_mut(&message) {
                        Some(got) if picture.is_some() => {
                            got.picture = picture;
                            app.list.remeasure();
                        }
                        Some(_) => app.say(t("file.no_preview")),
                        None => {}
                    }
                });
            }
        });
        cx.notify();
    }

    fn composer(
        &mut self,
        id: &str,
        name: &str,
        group: bool,
        window: &mut Window,
        cx: &mut Cx,
    ) -> impl IntoElement {
        let l = self.look;
        let draft = self.draft(id, name, window, cx);
        let app = cx.entity().downgrade();
        let field = Textarea::new(&draft)
            .appearance(false)
            .aria_label(tf("chat.input_label", &[("name", name)]))
            .on_paste(move |item, window, cx| {
                let file = item.entries().iter().find_map(|e| match e {
                    ClipboardEntry::ExternalPaths(p) => p.paths().first().cloned(),
                    _ => None,
                });
                let Some(path) = file.filter(|_| !group) else {
                    return false;
                };
                let _ = app.update(cx, |app, cx| app.offer_file(path, window, cx));
                true
            });
        let emoji = self.emoji.then(|| {
            row()
                .flex_wrap()
                .gap_1()
                .p_2()
                .mb_2()
                .rounded_xl()
                .bg(l.raised)
                .children(EMOJI.split(' ').map(|c| {
                    row()
                        .id(c)
                        .role(Role::Button)
                        .aria_label(c)
                        .justify_center()
                        .size_9()
                        .rounded_lg()
                        .cursor_pointer()
                        .text_xl()
                        .hover(|s| s.bg(l.hover))
                        .child(c)
                        .on_click(cx.listener(move |app, _, window, cx| {
                            app.emoji = false;
                            if let Page::Chat { id, name, .. } = app.page.clone() {
                                app.draft(&id, &name, window, cx).update(cx, |d, cx| {
                                    d.insert(c, window, cx);
                                    d.focus(window, cx);
                                });
                            }
                        }))
                }))
        });
        column().flex_none().px_4().pb_4().pt_1().children(emoji).child(
            row()
                .items_end()
                .gap_1()
                .p_1()
                .rounded_xl()
                .bg(l.raised)
                .when(!group, |d| {
                    d.child(
                        icon_button(l, "attach", "plus", t("chat.file_label")).on_click(cx.listener(
                            |app, _, window, cx| {
                                app.pick_file(window, cx, |app, path, window, cx| {
                                    app.send_file(path, window, cx)
                                });
                            },
                        )),
                    )
                })
                .child(div().flex_1().min_w_0().child(field))
                .child(
                    icon_button(l, "emoji", "smile", t("chat.emoji")).on_click(cx.listener(
                        |app, _, _, cx| {
                            app.emoji = !app.emoji;
                            cx.notify();
                        },
                    )),
                )
                .child(
                    icon_button(l, "send", "send", t("action.send"))
                        .on_click(cx.listener(|app, _, window, cx| app.send_message(window, cx))),
                ),
        )
    }

    /// Whether a sent message reached the other side: only their device can confirm that.
    fn arrival(&self, m: &Message, chat: &str, group: bool) -> String {
        if !m.delivered {
            return format!("✓ {}", t("chat.sent"));
        }
        let members = |g: &crate::data::Group| g.members.len().saturating_sub(1);
        let others = self
            .groups
            .iter()
            .find(|g| group && g.id == chat)
            .map_or(1, members);
        if m.arrived < others {
            let (n, all) = (m.arrived.to_string(), others.to_string());
            return format!("✓✓ {}", tf("chat.delivered_some", &[("n", &n), ("all", &all)]));
        }
        format!("✓✓ {}", t("chat.delivered"))
    }

    pub fn send_message(&mut self, window: &mut Window, cx: &mut Cx) {
        let Page::Chat { id, name, group } = self.page.clone() else {
            return;
        };
        let draft = self.draft(&id, &name, window, cx);
        let text = draft.read(cx).value().trim().to_owned();
        if text.is_empty() {
            return;
        }
        if text.chars().count() > MAX_TEXT {
            self.say(t("error.too_large"));
            return cx.notify();
        }
        draft.update(cx, |d, cx| d.set_value("", window, cx));
        self.sending.push(text.clone());
        self.list.reset(self.messages.len() + self.sending.len() + 1);
        let cmd = if group { "send_group_text" } else { "send_text" };
        let known = self.messages.last().map(|m| m.id.clone());
        self.call(
            cmd,
            json!({ "id": id, "text": text }),
            window,
            cx,
            move |app, v, window, cx| {
                if app.open_chat() == id {
                    if let Some(at) = app.sending.iter().position(|s| *s == text) {
                        app.sending.remove(at);
                    }
                    app.list.reset(app.messages.len() + app.sending.len() + 1);
                }
                if let Err(code) = v {
                    app.fail(&code);
                    // The core stores a message before it sends it. Give the text back only when
                    // it did not even get that far.
                    app.call(
                        "history",
                        json!({ "id": id, "limit": 1 }),
                        window,
                        cx,
                        move |_, v, window, cx| {
                            let last = v.ok().and_then(|v| v.get(0).cloned()).unwrap_or_default();
                            let stored = last["outgoing"].as_bool() == Some(true)
                                && last["text"].as_str() == Some(&text)
                                && last["id"].as_str() != known.as_deref();
                            if !stored && draft.read(cx).value().is_empty() {
                                draft.update(cx, |d, cx| d.set_value(text, window, cx));
                            }
                        },
                    );
                }
                app.refresh(window, cx);
            },
        );
        cx.notify();
    }

    /// The system's file window; `then` runs with the chosen file.
    pub fn pick_file(
        &self,
        window: &mut Window,
        cx: &mut Cx,
        then: impl FnOnce(&mut Self, PathBuf, &mut Window, &mut Cx) + 'static,
    ) {
        let options = PathPromptOptions {
            files: true,
            directories: false,
            multiple: false,
            prompt: None,
        };
        let answer = cx.prompt_for_paths(options);
        cx.spawn_in(window, async move |this, cx| {
            let chosen = answer.await;
            let _ = this.update_in(cx, |app, window, cx| {
                match chosen {
                    Ok(Ok(Some(paths))) => {
                        if let Some(path) = paths.into_iter().next() {
                            then(app, path, window, cx);
                        }
                    }
                    Ok(Err(_)) => app.fail("failed"),
                    _ => {}
                }
                cx.notify();
            });
        })
        .detach();
    }

    /// A drop or paste happens easily by accident, so it asks first.
    fn offer_file(&mut self, path: PathBuf, window: &mut Window, cx: &mut Cx) {
        let Page::Chat {
            name, group: false, ..
        } = self.page.clone()
        else {
            return;
        };
        let head = tf("file.drop", &[("name", &name)]);
        let body = vec![file_name(&path)];
        self.ask(
            head,
            body,
            t("action.send"),
            false,
            window,
            cx,
            move |app, window, cx| {
                app.send_file(path.clone(), window, cx);
            },
        );
    }

    fn send_file(&mut self, path: PathBuf, window: &mut Window, cx: &mut Cx) {
        let Page::Chat { id, .. } = self.page.clone() else {
            return;
        };
        let mime = mime(&path);
        if mime.starts_with("image/") && self.setting("photo_notice_seen") != "1" {
            return self.ask(
                t("photo.title"),
                vec![t("photo.text")],
                t("photo.send"),
                false,
                window,
                cx,
                move |app, window, cx| {
                    app.settings.insert("photo_notice_seen".into(), "1".into());
                    let req = json!({ "key": "photo_notice_seen", "value": "1" });
                    app.call("set_setting", req, window, cx, |_, _, _, _| {});
                    app.send_file(path.clone(), window, cx);
                },
            );
        }
        let name = file_name(&path);
        self.say(tf("file.sending", &[("name", &name)]));
        let read = cx.background_executor().spawn(async move {
            let size = std::fs::metadata(&path).map_err(|_| "failed")?;
            if !size.is_file() {
                return Err("failed");
            }
            if size.len() > MAX_SEND {
                return Err("too_large");
            }
            std::fs::read(&path)
                .map(|b| BASE64.encode(&b))
                .map_err(|_| "failed")
        });
        cx.spawn_in(window, async move |this, cx| {
            let data = read.await;
            let _ = this.update_in(cx, |app, window, cx| match data {
                Ok(data) => {
                    let req = json!({ "id": id, "name": name, "mime": mime, "data": data });
                    app.call("send_file", req, window, cx, move |app, v, window, cx| {
                        match v {
                            Ok(_) => app.say(tf("file.sent", &[("name", &name)])),
                            Err(code) => app.fail(&code),
                        }
                        app.refresh(window, cx);
                    });
                }
                Err(code) => {
                    app.fail(code);
                    cx.notify();
                }
            });
        })
        .detach();
        cx.notify();
    }
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map_or_else(String::new, |n| n.to_string_lossy().into_owned())
}

fn mime(path: &Path) -> &'static str {
    let end = path
        .extension()
        .map(|e| e.to_string_lossy().to_lowercase())
        .unwrap_or_default();
    match end.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "pdf" => "application/pdf",
        "txt" | "md" | "log" => "text/plain",
        "mp4" => "video/mp4",
        "mp3" => "audio/mpeg",
        "zip" => "application/zip",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[core::prelude::v1::test]
    fn formats_times() {
        // Any time zone is within a day of this moment in 2026.
        assert!(day(1_797_900_000).contains("2026"));
        let c = clock(1_797_900_000);
        assert!(c.len() == 5 && c.as_bytes()[2] == b':', "{c}");
    }

    #[core::prelude::v1::test]
    fn finds_links() {
        let s = "see https://a.example/x?y=1 and HTTP://b.example, not ftp://c";
        let found: Vec<&str> = links(s).into_iter().map(|r| &s[r]).collect();
        assert_eq!(found, ["https://a.example/x?y=1", "HTTP://b.example,"]);
        assert!(links("ä http:/ x").is_empty());
    }

    #[core::prelude::v1::test]
    fn sizes() {
        assert_eq!(file_size(12), "12 B");
        assert_eq!(file_size(1536), "1.5 KB");
        assert_eq!(file_size(5 << 30), "5.0 GB");
    }
}
