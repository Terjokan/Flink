//! The state of the window: which screen is open, what it shows, and the way to the core.
//! Like the browser UI it holds no keys; only the open chat is here in plain text.
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use flink_desktop::Desktop;
use gpui_kit::component::input::{InputEvent, InputState, TextareaState};
use gpui_kit::prelude::*;
use gpui_kit::*;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::data::{Chat, Contact, Group, Message, Network, Profile, Status, Update};
use crate::look::{Look, column, icon_button, row};
use crate::words::{set_lang, t, tf};

const POLL: Duration = Duration::from_millis(1500);
const NOTICE: Duration = Duration::from_secs(6);
const ERROR: Duration = Duration::from_secs(15);
pub const PAGE: usize = 100;

pub type Cx<'a> = Context<'a, Flink>;
type Run = Rc<dyn Fn(&mut Flink, &mut Window, &mut Cx)>;

#[derive(Clone, Copy, PartialEq)]
pub enum Way {
    Invite,
    Host,
    Server,
}

#[derive(Clone, Copy, PartialEq)]
pub enum Section {
    Account,
    Appearance,
    Connection,
    Privacy,
    Notify,
    Calls,
    Lock,
    Updates,
}

#[derive(Clone, PartialEq)]
pub enum Page {
    Loading,
    Name,
    Connect(Option<Way>),
    Share,
    Unlock,
    Friends,
    Chat { id: String, name: String, group: bool },
    Settings(Section),
}

#[derive(Clone)]
pub struct Ask {
    pub title: String,
    pub body: Vec<String>,
    pub yes: String,
    pub danger: bool,
    pub run: Run,
}

/// Asks for the passphrase of a master key before `cmd` runs.
#[derive(Clone)]
pub struct KeyPass {
    pub title: String,
    pub text: String,
    /// A new key: long enough and typed twice.
    pub new: bool,
    pub cmd: &'static str,
    pub req: Value,
}

#[derive(Clone)]
pub enum Dialog {
    Invite,
    Add,
    Group(HashSet<String>),
    Safety { id: String, name: String, code: String },
    Ask(Ask),
    KeyPass(KeyPass),
    Renew { known: bool },
}

pub struct Preview {
    pub name: String,
    pub id: String,
    pub servers: Vec<String>,
}

/// A file in the open chat: being fetched, saved (risky or not), and its picture.
#[derive(Default)]
pub struct Got {
    pub busy: bool,
    pub saved: Option<bool>,
    pub picture: Option<Arc<Image>>,
}

pub struct Flink {
    core: Arc<Desktop>,
    pub look: Look,
    pub dark: bool,
    pub status: Status,
    pub page: Page,
    pub dialog: Option<Dialog>,
    pub profile: Profile,
    pub contacts: Vec<Contact>,
    pub groups: Vec<Group>,
    pub chats: HashMap<String, Chat>,
    pub network: Network,
    pub settings: HashMap<String, String>,
    pub update: Update,
    pub release: Value,
    /// Files chosen for a new update: platform -> path.
    pub release_files: HashMap<String, std::path::PathBuf>,
    pub messages: Vec<Message>,
    pub list: ListState,
    pub limit: usize,
    pub sending: Vec<String>,
    pub got: HashMap<String, Got>,
    pub drafts: HashMap<String, Entity<TextareaState>>,
    pub inputs: HashMap<&'static str, Entity<InputState>>,
    pub open: HashSet<&'static str>,
    pub busy: HashSet<String>,
    pub preview: Option<Result<Preview, ()>>,
    pub qr: Option<(usize, Vec<bool>)>,
    pub recovery: Option<String>,
    pub details: bool,
    pub emoji: bool,
    pub focus: FocusHandle,
    /// The message whose text shows, when texts are hidden (setting `hide_messages`).
    pub uncovered: Option<String>,
    /// Whether Flink can start with the computer, and does.
    pub autostart: Option<bool>,
    pub talk: Option<crate::call::Talk>,
    /// Microphones, speakers and cameras, for the settings.
    pub devices: Option<[Vec<String>; 3]>,
    notice: Option<(String, bool, Instant)>,
    last_input: Instant,
    generation: u64,
}

pub fn parse<T: DeserializeOwned + Default>(v: Value) -> T {
    serde_json::from_value(v).unwrap_or_default()
}

pub fn text(v: &Value, key: &str) -> String {
    v.get(key).and_then(Value::as_str).unwrap_or("").to_owned()
}

impl Flink {
    pub fn new(core: Arc<Desktop>, window: &mut Window, cx: &mut Cx) -> Self {
        set_lang("");
        let look = Look::new(true);
        look.apply(true, window, cx);
        let app = Self {
            core,
            look,
            dark: true,
            status: Status::default(),
            page: Page::Loading,
            dialog: None,
            profile: Profile::default(),
            contacts: Vec::new(),
            groups: Vec::new(),
            chats: HashMap::new(),
            network: Network::default(),
            settings: HashMap::new(),
            update: Update::default(),
            release: Value::Null,
            release_files: HashMap::new(),
            messages: Vec::new(),
            list: ListState::new(0, ListAlignment::Bottom, px(400.)),
            limit: PAGE,
            sending: Vec::new(),
            got: HashMap::new(),
            drafts: HashMap::new(),
            inputs: HashMap::new(),
            open: HashSet::new(),
            busy: HashSet::new(),
            preview: None,
            qr: None,
            recovery: None,
            details: true,
            emoji: false,
            focus: cx.focus_handle(),
            uncovered: None,
            autostart: None,
            talk: None,
            devices: None,
            notice: None,
            last_input: Instant::now(),
            generation: 0,
        };
        app.call("status", json!({}), window, cx, |app, answer, window, cx| {
            app.status = parse(answer.unwrap_or_default());
            if app.status.account && !app.status.locked {
                app.enter(window, cx);
            } else if app.status.account {
                app.show(Page::Unlock, window, cx);
            } else {
                app.show(Page::Name, window, cx);
            }
        });
        let visible = |app: &Self, window: &mut Window, cx: &mut Cx| {
            let on = window.is_window_active();
            app.call("visible", json!({ "on": on }), window, cx, |_, _, _, _| {});
        };
        visible(&app, window, cx);
        cx.observe_window_activation(window, move |app, window, cx| {
            visible(app, window, cx);
            // What came while the window was in the background counts as read once it is seen.
            if window.is_window_active() && matches!(app.page, Page::Chat { .. }) {
                app.refresh(window, cx);
            }
        })
        .detach();
        cx.spawn_in(window, async move |this, cx| {
            loop {
                let Ok(calling) = this.update(cx, |app, _| app.talk.is_some()) else {
                    return;
                };
                let pace = if calling { crate::call::FAST } else { POLL };
                cx.background_executor().timer(pace).await;
                if this.update_in(cx, Self::poll).is_err() {
                    return;
                }
            }
        })
        .detach();
        app
    }

    /// Sends one command to the core; `then` gets the answer or a short error code.
    pub fn call(
        &self,
        cmd: &str,
        req: Value,
        window: &mut Window,
        cx: &mut Cx,
        then: impl FnOnce(&mut Self, Result<Value, String>, &mut Window, &mut Cx) + 'static,
    ) {
        let core = self.core.clone();
        let cmd = cmd.to_owned();
        cx.spawn_in(window, async move |this, cx| {
            let answer = core.call(cmd, req).await;
            let _ = this.update_in(cx, |app, window, cx| {
                then(app, answer, window, cx);
                cx.notify();
            });
        })
        .detach();
    }

    /// The answer of one command, for work that needs several in a row.
    pub fn core_call(&self, cmd: &str, req: Value) -> impl Future<Output = Result<Value, String>> + use<> {
        let (core, cmd) = (self.core.clone(), cmd.to_owned());
        async move { core.call(cmd, req).await }
    }

    /// Like `call`, for buttons: not twice at the same time, and errors are shown.
    pub fn act(
        &mut self,
        cmd: &str,
        req: Value,
        window: &mut Window,
        cx: &mut Cx,
        then: impl FnOnce(&mut Self, Value, &mut Window, &mut Cx) + 'static,
    ) {
        if !self.busy.insert(cmd.to_owned()) {
            return;
        }
        let name = cmd.to_owned();
        self.call(cmd, req, window, cx, move |app, answer, window, cx| {
            app.busy.remove(&name);
            match answer {
                Ok(v) => then(app, v, window, cx),
                Err(code) => app.fail(&code),
            }
        });
        cx.notify();
    }

    pub fn say(&mut self, message: impl Into<String>) {
        let message = message.into();
        self.notice = (!message.is_empty()).then(|| (message, false, Instant::now()));
    }

    pub fn fail(&mut self, code: &str) {
        self.notice = Some((t(&format!("error.{code}")), true, Instant::now()));
    }

    pub fn setting(&self, key: &str) -> &str {
        self.settings.get(key).map_or("", String::as_str)
    }

    /// The account is open: read the settings, then show the friends.
    pub fn enter(&mut self, window: &mut Window, cx: &mut Cx) {
        self.status.locked = false;
        self.call("get_settings", json!({}), window, cx, |app, v, window, cx| {
            app.settings = parse(v.unwrap_or_default());
            app.apply_settings(window, cx);
            app.call("autostart", json!({}), window, cx, |app, v, _, _| {
                let v = v.unwrap_or_default();
                app.autostart = (v["can"] == true).then(|| v["on"] == true);
            });
            app.show(Page::Friends, window, cx);
        });
    }

    pub fn apply_settings(&mut self, window: &mut Window, cx: &mut Cx) {
        set_lang(self.setting("lang"));
        self.dark = match self.setting("theme") {
            "light" => false,
            "system" => matches!(
                window.appearance(),
                WindowAppearance::Dark | WindowAppearance::VibrantDark
            ),
            _ => true,
        };
        self.look = Look::new(self.dark);
        self.look.apply(self.dark, window, cx);
        window.set_rem_size(px(if self.setting("big_text") == "1" { 20. } else { 16. }));
    }

    pub fn show(&mut self, page: Page, window: &mut Window, cx: &mut Cx) {
        self.page = page;
        self.dialog = None;
        // Typed passwords and the messages of the last chat do not stay behind.
        self.inputs.retain(|k, _| *k == "filter");
        self.messages.clear();
        self.sending.clear();
        self.got.clear();
        // One line above the messages says how the chat began.
        self.list.reset(1);
        self.limit = PAGE;
        self.preview = None;
        self.recovery = None;
        self.qr = None;
        self.emoji = false;
        self.focus.focus(window, cx);
        match &self.page {
            Page::Chat { id, name, group } => {
                let waiting = !group && !self.contacts.iter().any(|c| c.id == *id && c.state == "accepted");
                let (id, name) = (id.clone(), name.clone());
                if !waiting {
                    let draft = self.draft(&id, &name, window, cx);
                    draft.update(cx, |d, cx| d.focus(window, cx));
                }
            }
            Page::Name => self
                .input("name", window, cx)
                .update(cx, |i, cx| i.focus(window, cx)),
            Page::Unlock => self
                .input("unlock", window, cx)
                .update(cx, |i, cx| i.focus(window, cx)),
            _ => {}
        }
        self.refresh(window, cx);
        cx.notify();
    }

    pub fn open_dialog(&mut self, dialog: Dialog, window: &mut Window, cx: &mut Cx) {
        for key in ["link", "group", "key-now", "key-one", "key-two", "key-place"] {
            self.inputs.remove(key);
        }
        self.preview = None;
        self.qr = None;
        self.focus.focus(window, cx);
        let first = match &dialog {
            Dialog::Add => Some("link"),
            Dialog::Group(_) => Some("group"),
            Dialog::KeyPass(_) => Some("key-one"),
            Dialog::Renew { known } => Some(if *known { "key-now" } else { "key-place" }),
            _ => None,
        };
        self.dialog = Some(dialog);
        if let Some(key) = first {
            self.input(key, window, cx)
                .update(cx, |i, cx| i.focus(window, cx));
        }
        cx.notify();
    }

    pub fn close_dialog(&mut self, window: &mut Window, cx: &mut Cx) {
        self.dialog = None;
        for key in ["key-now", "key-one", "key-two"] {
            self.inputs.remove(key);
        }
        self.focus.focus(window, cx);
        cx.notify();
    }

    pub fn ask(
        &mut self,
        title: String,
        body: Vec<String>,
        yes: String,
        danger: bool,
        window: &mut Window,
        cx: &mut Cx,
        run: impl Fn(&mut Self, &mut Window, &mut Cx) + 'static,
    ) {
        let ask = Ask {
            title,
            body,
            yes,
            danger,
            run: Rc::new(run),
        };
        self.open_dialog(Dialog::Ask(ask), window, cx);
    }

    /// The text field with this name; made when it is first needed.
    pub fn input(&mut self, key: &'static str, window: &mut Window, cx: &mut Cx) -> Entity<InputState> {
        if let Some(found) = self.inputs.get(key) {
            return found.clone();
        }
        let secret = matches!(
            key,
            "pass"
                | "pass2"
                | "unlock"
                | "now"
                | "next"
                | "again"
                | "own"
                | "code"
                | "code2"
                | "last"
                | "key-now"
                | "key-one"
                | "key-two"
        );
        let placeholder = match key {
            "filter" => t("list.filter"),
            "link" => "flink:invite/…".to_owned(),
            "server" => "/ip4/…/tcp/4001/p2p/…".to_owned(),
            "public" => "chat.example.org".to_owned(),
            "version" => "0.2.0".to_owned(),
            _ => String::new(),
        };
        let start = if key == "public" {
            self.network.public_host.clone()
        } else {
            String::new()
        };
        let made = cx.new(|cx| {
            InputState::new(window, cx)
                .masked(secret)
                .placeholder(placeholder)
                .default_value(start)
        });
        cx.subscribe_in(
            &made,
            window,
            move |app, _, event: &InputEvent, window, cx| match event {
                InputEvent::PressEnter { .. } => app.submit(key, window, cx),
                InputEvent::Change if key == "link" => app.check_link(window, cx),
                InputEvent::Change if key == "filter" => cx.notify(),
                _ => {}
            },
        )
        .detach();
        self.inputs.insert(key, made.clone());
        made
    }

    pub fn value(&self, key: &str, cx: &App) -> String {
        self.inputs
            .get(key)
            .map_or_else(String::new, |i| i.read(cx).value().to_string())
    }

    /// The message field of a chat keeps what was typed while another chat is open.
    pub fn draft(&mut self, id: &str, name: &str, window: &mut Window, cx: &mut Cx) -> Entity<TextareaState> {
        if let Some(found) = self.drafts.get(id) {
            return found.clone();
        }
        let hint = tf("chat.input_label", &[("name", name)]);
        let made = cx.new(|cx| {
            TextareaState::new(window, cx)
                .auto_grow(1, 8)
                .submit_on_enter(true)
                .placeholder(hint)
        });
        cx.subscribe_in(&made, window, |app, _, event: &InputEvent, window, cx| {
            if matches!(event, InputEvent::PressEnter { shift: false, .. }) {
                app.send_message(window, cx);
            }
        })
        .detach();
        self.drafts.insert(id.to_owned(), made.clone());
        made
    }

    /// Reads everything the current screen shows.
    pub fn refresh(&mut self, window: &mut Window, cx: &mut Cx) {
        if !self.status.account || self.status.locked {
            return;
        }
        self.generation += 1;
        let mine = self.generation;
        let core = self.core.clone();
        let chat = match &self.page {
            Page::Chat { id, .. } => Some((id.clone(), self.limit)),
            _ => None,
        };
        let updates = self.page == Page::Settings(Section::Updates);
        cx.spawn_in(window, async move |this, cx| {
            let mut got = HashMap::new();
            for cmd in [
                "profile",
                "contacts",
                "groups",
                "chat_list",
                "network_status",
                "get_settings",
            ] {
                let Ok(v) = core.call(cmd.to_owned(), json!({})).await else {
                    return;
                };
                got.insert(cmd, v);
            }
            let mut history = None;
            if let Some((id, limit)) = chat {
                let req = json!({ "id": id, "limit": limit });
                history = core.call("history".to_owned(), req).await.ok();
            }
            if updates && let Ok(v) = core.call("update_status".to_owned(), json!({})).await {
                got.insert("update_status", v);
            }
            let _ = this.update_in(cx, |app, window, cx| {
                if mine != app.generation || app.status.locked {
                    return;
                }
                let mut take = |cmd: &str| got.remove(cmd).unwrap_or_default();
                app.profile = parse(take("profile"));
                app.contacts = parse(take("contacts"));
                app.groups = parse(take("groups"));
                let chats: Vec<Chat> = parse(take("chat_list"));
                app.chats = chats.into_iter().map(|c| (c.id.clone(), c)).collect();
                app.network = parse(take("network_status"));
                app.settings = parse(take("get_settings"));
                if updates {
                    app.update = parse(take("update_status"));
                }
                if let Some(v) = history {
                    app.set_messages(parse(v), window, cx);
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn set_messages(&mut self, messages: Vec<Message>, window: &mut Window, cx: &mut Cx) {
        if messages != self.messages {
            let old = self.messages.len();
            let grown = old > 0
                && messages.len() > old
                && messages.get(messages.len() - old..).map(|m| &m[0].id) == Some(&self.messages[0].id);
            let added = messages.len().saturating_sub(old);
            let more_below = messages.last().map(|m| &m.id) != self.messages.last().map(|m| &m.id);
            self.messages = messages;
            if grown && !more_below {
                // Older messages appear above the place where the person reads.
                self.list.splice(0..0, added);
            } else {
                self.list.reset(self.messages.len() + self.sending.len() + 1);
            }
        }
        let Page::Chat { id, .. } = &self.page else { return };
        if let Some(chat) = self.chats.get_mut(id)
            && chat.unread > 0
            && window.is_window_active()
        {
            chat.unread = 0;
            self.call("mark_read", json!({ "id": id }), window, cx, |_, _, _, _| {});
        }
    }

    fn poll(&mut self, window: &mut Window, cx: &mut Cx) {
        if let Some((_, error, since)) = &self.notice
            && since.elapsed() > if *error { ERROR } else { NOTICE }
        {
            self.notice = None;
            cx.notify();
        }
        if !self.status.account || self.status.locked || self.page == Page::Loading {
            return;
        }
        self.call_tick(window, cx);
        let minutes: u64 = self.setting("auto_lock").parse().unwrap_or(0);
        if minutes > 0
            && self.status.password
            && self.talk.is_none()
            && self.last_input.elapsed() > Duration::from_secs(minutes * 60)
        {
            return self.lock(window, cx);
        }
        if self.page == Page::Settings(Section::Updates) {
            self.call("update_status", json!({}), window, cx, |app, v, _, _| {
                if let Ok(v) = v {
                    app.update = parse(v);
                }
            });
        }
        self.call("events", json!({}), window, cx, |app, answer, window, cx| {
            let events: Vec<Value> = parse(answer.unwrap_or_default());
            for e in &events {
                match text(e, "kind").as_str() {
                    "contact_request" => {
                        app.say(tf("friends.new_request", &[("name", &text(e, "name"))]));
                    }
                    "update" => app.call("update_status", json!({}), window, cx, |app, v, _, _| {
                        app.update = parse(v.unwrap_or_default());
                        if app.update.phase == "ready" {
                            let v = app.update.latest.clone().unwrap_or_default();
                            app.say(tf("update.notice", &[("v", &v)]));
                        }
                    }),
                    "call" => app.call_event(e, window, cx),
                    _ => {}
                }
            }
            if !events.is_empty() {
                app.refresh(window, cx);
            }
        });
    }

    pub fn name_of(&self, id: &str) -> String {
        if id == self.profile.account_id {
            return self.profile.name.clone();
        }
        self.contacts.iter().find(|c| c.id == id).map_or_else(
            || tf("group.unknown", &[("id", id.get(..6).unwrap_or(id))]),
            |c| c.name.clone(),
        )
    }

    pub fn lock(&mut self, window: &mut Window, cx: &mut Cx) {
        self.end_call(true, window, cx);
        self.act("lock", json!({}), window, cx, |app, _, window, cx| {
            app.status.locked = true;
            app.generation += 1;
            app.profile = Profile::default();
            app.contacts.clear();
            app.groups.clear();
            app.chats.clear();
            app.drafts.clear();
            app.inputs.clear();
            app.release = Value::Null;
            app.show(Page::Unlock, window, cx);
        });
    }

    pub fn copy(&mut self, value: String, cx: &mut Cx) {
        cx.write_to_clipboard(ClipboardItem::new_string(value));
        self.say(t("copy.done"));
        cx.notify();
    }

    /// Enter in a text field does what the button below it does.
    fn submit(&mut self, key: &str, window: &mut Window, cx: &mut Cx) {
        match key {
            "name" | "pass" | "pass2" | "recovery" => self.create_account(window, cx),
            "unlock" => self.unlock(window, cx),
            "link" => self.add_friend(window, cx),
            "server" => self.add_server(window, cx),
            "public" => self.save_public_host(window, cx),
            "group" => self.create_group(window, cx),
            "now" | "next" | "again" => self.save_password(window, cx),
            "own" | "code" | "code2" => self.save_emergency(window, cx),
            "last" => self.remove_password(window, cx),
            "filter" => self.open_first_match(window, cx),
            "key-now" | "key-one" | "key-two" | "key-place" => self.key_pass_done(window, cx),
            _ => {}
        }
    }

    pub fn toggle(&mut self, key: &'static str, cx: &mut Cx) {
        if !self.open.remove(key) {
            self.open.insert(key);
        }
        cx.notify();
    }

    fn on_key(&mut self, e: &KeyDownEvent, window: &mut Window, cx: &mut Cx) {
        self.last_input = Instant::now();
        let key = &e.keystroke;
        if key.key == "escape" {
            if self.dialog.is_some() {
                self.close_dialog(window, cx);
            } else if self.talk.as_ref().is_some_and(|c| c.large) {
                self.enlarge(false, window, cx);
            } else if self.emoji {
                self.emoji = false;
                cx.notify();
            } else if matches!(self.page, Page::Settings(_)) {
                self.show(Page::Friends, window, cx);
            }
        } else if key.modifiers.control && key.key == "k" && self.in_shell() && self.dialog.is_none() {
            cx.stop_propagation();
            self.input("filter", window, cx)
                .update(cx, |i, cx| i.focus(window, cx));
        } else if key.key == "tab" && !key.modifiers.control && !key.modifiers.alt {
            cx.stop_propagation();
            if key.modifiers.shift {
                window.focus_prev(cx);
            } else {
                window.focus_next(cx);
            }
        }
    }

    fn in_shell(&self) -> bool {
        matches!(self.page, Page::Friends | Page::Chat { .. })
    }
}

impl Render for Flink {
    fn render(&mut self, window: &mut Window, cx: &mut Cx) -> impl IntoElement {
        let l = self.look;
        let page = match self.page.clone() {
            Page::Loading => div().into_any_element(),
            Page::Name | Page::Connect(_) | Page::Share | Page::Unlock => {
                self.setup_page(window, cx).into_any_element()
            }
            Page::Settings(section) => self.settings_page(section, window, cx).into_any_element(),
            Page::Friends | Page::Chat { .. } => self.shell(window, cx).into_any_element(),
        };
        let page = match self.large_call(cx) {
            Some(call) => call.into_any_element(),
            None => page,
        };
        let ringing = self.ringing(cx);
        let dialog = self
            .dialog
            .clone()
            .map(|d| self.dialog_view(d, window, cx).into_any_element());
        div()
            .id("flink")
            .track_focus(&self.focus)
            .size_full()
            .relative()
            .bg(l.bg)
            .text_color(l.fg)
            .capture_key_down(cx.listener(Self::on_key))
            .on_mouse_move(cx.listener(|app, _, _, _| app.last_input = Instant::now()))
            .child(page)
            .children(dialog)
            .children(ringing)
            .children(self.notice.clone().map(|(message, error, _)| {
                row()
                    .absolute()
                    .bottom_6()
                    .left_0()
                    .w_full()
                    .justify_center()
                    .child(
                        row()
                            .max_w(rems(34.))
                            .gap_3()
                            .pl_4()
                            .pr_2()
                            .py_2()
                            .rounded_xl()
                            .shadow_lg()
                            .occlude()
                            .bg(if error { l.bad_fill } else { l.rail })
                            .border_1()
                            .border_color(l.line)
                            .text_color(if error { white() } else { l.fg })
                            .child(column().min_w_0().flex_1().child(message))
                            .child(
                                icon_button(l, "notice-close", "close", t("action.close")).on_click(
                                    cx.listener(|app, _, _, cx| {
                                        app.notice = None;
                                        cx.notify();
                                    }),
                                ),
                            ),
                    )
            }))
    }
}
