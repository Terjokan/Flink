//! Flink for the desktop as a native window: no browser and no webview. The core, its commands
//! and the texts are the same as in the other versions.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
#![warn(clippy::pedantic)]
// The names of gpui are meant to be used like this; a window has many switches.
#![allow(
    clippy::wildcard_imports,
    clippy::similar_names,
    clippy::struct_excessive_bools
)]
#![deny(clippy::unwrap_used)]
#![allow(clippy::too_many_lines, clippy::too_many_arguments)]

extern crate gpui_kit as gpui;

mod app;
mod background;
mod call;
mod chat;
mod data;
mod dialogs;
mod look;
mod release;
mod settings;
mod setup;
mod tray;
mod words;

use std::path::PathBuf;
use std::sync::Arc;

use background::{Background, Desk, Wish};
use flink_desktop::Desktop;
use gpui_kit::QuitMode;

const APP_ID: &str = "org.flink.desktop";

/// The same folders as the version with the webview, so both open the same account.
fn folders() -> Option<(PathBuf, PathBuf)> {
    let var = |k: &str| std::env::var_os(k).map(PathBuf::from).filter(|p| p.is_absolute());
    let home = std::env::home_dir()?;
    let data = if cfg!(windows) {
        var("APPDATA")?
    } else {
        var("XDG_DATA_HOME").unwrap_or_else(|| home.join(".local/share"))
    };
    Some((data.join(APP_ID), download_dir(&home).join("Flink")))
}

/// The downloads folder: on Linux its name depends on the language (`user-dirs.dirs`).
fn download_dir(home: &std::path::Path) -> PathBuf {
    let config = std::env::var_os("XDG_CONFIG_HOME").map_or_else(|| home.join(".config"), PathBuf::from);
    std::fs::read_to_string(config.join("user-dirs.dirs"))
        .ok()
        .and_then(|s| {
            let line = s
                .lines()
                .find_map(|l| l.trim().strip_prefix("XDG_DOWNLOAD_DIR="))?;
            let path = line.trim_matches('"');
            Some(match path.strip_prefix("$HOME/") {
                Some(rest) => home.join(rest),
                None => PathBuf::from(path),
            })
        })
        .filter(|p| p.is_absolute())
        .unwrap_or_else(|| home.join("Downloads"))
}

fn main() {
    flink_desktop::protect_memory();
    let Some((data, downloads)) = folders() else {
        eprintln!("Flink: no home folder");
        std::process::exit(1);
    };
    words::set_lang("");
    let (wishes, mut wished) = tokio::sync::mpsc::unbounded_channel();
    let again = wishes.clone();
    let shown = move || {
        let _ = again.send(Wish::Show);
    };
    if !flink_desktop::instance::claim(&data, shown) {
        return;
    }
    let hidden = std::env::args().any(|a| a == flink_desktop::autostart::HIDDEN);
    let core = match Desktop::start(data.clone(), downloads, Desk(wishes.clone())) {
        Ok(core) => Arc::new(core),
        Err(e) => {
            eprintln!("Flink: {e}");
            std::process::exit(1);
        }
    };
    gpui_kit::application()
        .with_assets(gpui_kit::assets::Assets)
        .run(move |cx| {
            // gpui stops when it finds none of the fonts it knows; this one is always there.
            let fonts: [&[u8]; 2] = [
                include_bytes!("../../../assets/font/NotoSans-Regular.ttf"),
                include_bytes!("../../../assets/font/NotoSans-Bold.ttf"),
            ];
            if let Err(e) = cx.text_system().add_fonts(fonts.map(Into::into).to_vec()) {
                eprintln!("built-in font not loaded: {e}");
            }
            gpui_kit::init(cx);
            cx.set_app_identity("org.flink.desktop", "Flink");
            cx.set_quit_mode(QuitMode::Explicit);
            let background = Background::new(core, data, wishes);
            background::start(&background, hidden, cx);
            cx.spawn(async move |cx| {
                while let Some(wish) = wished.recv().await {
                    cx.update(|cx| background::fulfil(&background, wish, cx));
                }
            })
            .detach();
        });
}
