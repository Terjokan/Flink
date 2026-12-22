//! Life without a window: notifications, the symbol next to the clock, and opening the window
//! again. With a password, closing the window locks the account; Flink then notices that
//! something came but cannot read it.
use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;

use flink_desktop::{Choices, Computer, Desktop, Device, Notice, NoticeKind, rings_while_locked};
use gpui_kit::prelude::*;
use gpui_kit::*;
use serde_json::json;
use tokio::sync::mpsc::UnboundedSender;

use crate::app::Flink;
use crate::tray::Tray;
use crate::words::{t, tf};

const APP_ID: &str = "org.flink.desktop";
/// Written once the person knows that closing the window does not end Flink.
const TOLD_FILE: &str = "background.told";

pub enum Wish {
    Show,
    Quit,
    Tell(Notice),
    Apply(Choices),
}

/// The computer, with notifications and settings passed to the window thread.
pub struct Desk(pub UnboundedSender<Wish>);

impl Device for Desk {
    fn notify(&self, n: &Notice) {
        let _ = self.0.send(Wish::Tell(n.clone()));
    }
    fn apply(&self, c: &Choices) {
        let _ = self.0.send(Wish::Apply(c.clone()));
    }
    fn installed(&self) -> Option<PathBuf> {
        Computer.installed()
    }
    fn open_url(&self, url: &str) -> bool {
        Computer.open_url(url)
    }
    fn open_file(&self, path: &Path) -> bool {
        Computer.open_file(path)
    }
}

pub struct Background {
    core: Arc<Desktop>,
    data: PathBuf,
    wishes: UnboundedSender<Wish>,
    window: Option<AnyWindowHandle>,
    opening: bool,
    choices: Option<Choices>,
    tray: Option<Tray>,
}

pub type Shared = Rc<RefCell<Background>>;

impl Background {
    pub fn new(core: Arc<Desktop>, data: PathBuf, wishes: UnboundedSender<Wish>) -> Shared {
        Rc::new(RefCell::new(Self {
            core,
            data,
            wishes,
            window: None,
            opening: false,
            choices: None,
            tray: None,
        }))
    }

    /// Whether Flink goes on without a window. Before the account was opened only the file for
    /// the watch can tell.
    fn stays(&self) -> bool {
        self.choices
            .as_ref()
            .map_or_else(|| rings_while_locked(&self.data), |c| c.background != "0")
    }

    fn update_tray(&mut self) {
        if !self.stays() {
            self.tray = None;
        } else if self.tray.is_none() {
            self.tray = Tray::new(self.wishes.clone());
        }
    }
}

/// Starts without a window when the computer started Flink and it may stay.
pub fn start(this: &Shared, hidden: bool, cx: &mut App) {
    this.borrow_mut().update_tray();
    let closed = this.clone();
    cx.on_window_closed(move |cx, _| on_closed(&closed, cx)).detach();
    let clicked = this.clone();
    cx.on_system_notification_response(move |_, cx| show(&clicked, cx));
    if !hidden {
        return show(this, cx);
    }
    let (core, back) = (this.borrow().core.clone(), this.clone());
    cx.spawn(async move |cx| {
        let _ = core.call("visible".into(), json!({ "on": false })).await;
        let status = core.call("status".into(), json!({})).await.unwrap_or_default();
        let open = status["account"] == true && status["locked"] == false;
        // Locked and nothing to watch for: without a window it would only sit there.
        if !open && !rings_while_locked(&back.borrow().data) {
            cx.update(|cx| cx.quit());
        }
    })
    .detach();
}

pub fn fulfil(this: &Shared, wish: Wish, cx: &mut App) {
    match wish {
        Wish::Show => show(this, cx),
        Wish::Quit => cx.quit(),
        Wish::Tell(n) => tell(&n, cx),
        Wish::Apply(c) => {
            let mut b = this.borrow_mut();
            b.choices = Some(c);
            b.update_tray();
            let window = b.window;
            drop(b);
            if let Some(w) = window {
                protect(this, w, cx);
            }
        }
    }
}

fn notification(tag: &str, title: String, body: String, cx: &App) {
    cx.show_system_notification(SystemNotification {
        tag: tag.to_owned().into(),
        title: title.into(),
        body: body.into(),
        actions: Vec::new(),
    });
}

fn tell(n: &Notice, cx: &App) {
    let kind = match n.kind {
        NoticeKind::Message => "message",
        NoticeKind::Request => "request",
        NoticeKind::Call => "call",
    };
    let title = match &n.name {
        Some(name) => tf(&format!("notify.{kind}_from"), &[("name", name)]),
        None => t(&format!("notify.{kind}")),
    };
    notification(kind, title, t("notify.body"), cx);
}

/// Keeps the window out of pictures of the screen where the system can (Windows).
#[cfg_attr(not(windows), allow(unused_variables))]
fn protect(this: &Shared, window: AnyWindowHandle, cx: &mut App) {
    #[cfg(windows)]
    {
        let on = this.borrow().choices.as_ref().is_none_or(|c| c.block_capture);
        let _ = window.update(cx, |_, w, _| flink_capture::block(&*w, on));
    }
}

fn on_closed(this: &Shared, cx: &mut App) {
    let mut b = this.borrow_mut();
    b.window = None;
    if !b.stays() {
        let core = b.core.clone();
        drop(b);
        return cx
            .spawn(async move |cx| {
                let _ = core.call("call_hangup".into(), json!({})).await;
                cx.update(|cx| cx.quit());
            })
            .detach();
    }
    let core = b.core.clone();
    let told = b.data.join(TOLD_FILE);
    drop(b);
    if !told.exists() && std::fs::write(&told, "").is_ok() {
        notification("running", t("notify.running"), t("notify.running_text"), cx);
    }
    cx.spawn(async move |_| {
        // A call ends with its window.
        let _ = core.call("call_hangup".into(), json!({})).await;
        let _ = core.call("visible".into(), json!({ "on": false })).await;
        // Refused without a password: then Flink goes on reading.
        let _ = core.call("lock".into(), json!({})).await;
    })
    .detach();
}

/// Opens the window, or brings it to the front.
pub fn show(this: &Shared, cx: &mut App) {
    cx.activate(true);
    let mut b = this.borrow_mut();
    if b.opening {
        return;
    }
    if let Some(window) = b.window {
        drop(b);
        let _ = window.update(cx, |_, w, _| w.activate_window());
        return;
    }
    b.opening = true;
    let core = b.core.clone();
    let log = b.data.join("start-error.txt");
    drop(b);
    let options = WindowOptions {
        window_bounds: Some(WindowBounds::centered(None, size(px(1100.), px(740.)), cx)),
        window_min_size: Some(size(px(760.), px(520.))),
        titlebar: Some(TitlebarOptions {
            title: Some("Flink".into()),
            ..Default::default()
        }),
        app_id: Some(APP_ID.into()),
        // For X11; Windows takes it from the program, Wayland from the desktop file.
        icon: image::load_from_memory(include_bytes!("../icon.png"))
            .ok()
            .map(|i| Arc::new(i.into_rgba8())),
        ..Default::default()
    };
    let window = gpui_kit::open_window(options, cx, move |window, cx| {
        cx.new(|cx| Flink::new(core, window, cx))
    });
    let this = this.clone();
    cx.spawn(async move |cx| match window.await {
        Ok((handle, _)) => cx.update(|cx| {
            let mut b = this.borrow_mut();
            b.opening = false;
            b.window = Some(handle);
            drop(b);
            protect(&this, handle, cx);
        }),
        // Without a window nobody could see or end the program.
        Err(e) => no_window(&log, &e),
    })
    .detach();
}

/// Says why there is no window (mostly a graphics driver), also in a file: a Windows program
/// has no terminal.
fn no_window(log: &Path, error: &dyn std::fmt::Display) -> ! {
    let text = format!(
        "Flink {} could not open its window: {error:#}\n",
        env!("CARGO_PKG_VERSION")
    );
    eprint!("{text}");
    if std::fs::write(log, text).is_ok() {
        Computer.open_file(log);
    }
    std::process::exit(1);
}
