//! What the core asks of the system around it: open a link or a saved file, install an update.
//! On a computer this is done here; the phone app brings its own.
use std::path::{Path, PathBuf};
use std::process::Command;

/// Something to tell the person. Without a name when the account has a password: then a
/// notification says no more than that something came.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    pub kind: NoticeKind,
    /// The person or group.
    pub name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeKind {
    Message,
    Request,
    Call,
}

pub trait Device: Send {
    /// Shows a notification.
    fn notify(&self, _: &Notice) {}
    /// Tells the system about the choices of the person that concern it.
    fn apply(&self, _: &Choices) {}
    /// A phone: in the background everything stands still, and the system looks for messages.
    fn is_phone(&self) -> bool {
        false
    }

    /// The one file this app consists of, if there is one.
    fn installed(&self) -> Option<PathBuf>;
    /// Opens a checked web address in the system browser.
    fn open_url(&self, url: &str) -> bool;
    /// Opens a saved download with its default app.
    fn open_file(&self, path: &Path) -> bool;
    /// Hands a checked update to the system. `None`: the app replaces its file itself.
    fn install(&self, _update: &Path) -> Option<bool> {
        None
    }
}

/// Settings the system has to know.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Choices {
    pub notify: bool,
    /// See the setting `background`.
    pub background: String,
    pub block_capture: bool,
}

/// The target is passed as one argument, never through a shell.
pub struct Computer;

fn opener() -> Command {
    if cfg!(target_os = "macos") {
        Command::new("open")
    } else if cfg!(target_os = "windows") {
        Command::new("explorer.exe")
    } else {
        Command::new("xdg-open")
    }
}

impl Device for Computer {
    fn installed(&self) -> Option<PathBuf> {
        let program = if cfg!(target_os = "windows") && !cfg!(debug_assertions) {
            std::env::current_exe().ok()
        } else {
            // Set by the AppImage runtime.
            std::env::var_os("APPIMAGE").map(PathBuf::from)
        };
        program.filter(|p| p.is_file())
    }

    fn open_url(&self, url: &str) -> bool {
        opener().arg(url).spawn().is_ok()
    }

    fn open_file(&self, path: &Path) -> bool {
        opener().arg(path).spawn().is_ok()
    }
}

/// Only http and https URLs without spaces or control characters.
pub fn is_web_url(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    let web = lower.starts_with("https://") || lower.starts_with("http://");
    web && url.len() <= 4096 && !url.chars().any(|c| c.is_whitespace() || c.is_control())
}
