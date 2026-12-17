//! Opens a checked web address in the system browser, or a saved download with its default
//! app. The target is passed as one argument, never through a shell.
use std::path::Path;
use std::process::Command;

fn opener() -> Command {
    if cfg!(target_os = "macos") {
        Command::new("open")
    } else if cfg!(target_os = "windows") {
        Command::new("explorer.exe")
    } else {
        Command::new("xdg-open")
    }
}

/// Only http and https URLs without spaces or control characters.
pub fn open_url(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    let web = lower.starts_with("https://") || lower.starts_with("http://");
    if !web || url.len() > 4096 || url.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return false;
    }
    opener().arg(url).spawn().is_ok()
}

pub fn open_file(path: &Path) -> bool {
    path.is_file() && opener().arg(path).spawn().is_ok()
}
