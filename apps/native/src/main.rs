//! Flink for the desktop as a native window: no browser and no webview. The core, its commands
//! and the texts are the same as in the other versions.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
#![warn(clippy::pedantic)]
#![deny(clippy::unwrap_used)]
#![allow(clippy::too_many_lines, clippy::too_many_arguments)]

extern crate gpui_kit as gpui;

mod app;
mod chat;
mod data;
mod dialogs;
mod look;
mod release;
mod settings;
mod setup;
mod words;

use std::path::PathBuf;
use std::sync::Arc;

use flink_desktop::{Computer, Desktop, Device};
use gpui_kit::prelude::*;
use gpui_kit::{TitlebarOptions, WindowBounds, WindowOptions, px, size};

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

/// Says why there is no window (mostly a graphics driver), also in a file: a Windows program
/// has no terminal.
fn no_window(log: &std::path::Path, error: &dyn std::fmt::Display) -> ! {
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

fn main() {
    flink_desktop::protect_memory();
    let Some((data, downloads)) = folders() else {
        eprintln!("Flink: no home folder");
        std::process::exit(1);
    };
    let log = data.join("start-error.txt");
    let core = match Desktop::start(data, downloads, Computer) {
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
            cx.on_window_closed(|cx, _| cx.quit()).detach();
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
                    .map(|i| std::sync::Arc::new(i.into_rgba8())),
                ..Default::default()
            };
            let window = gpui_kit::open_window(options, cx, move |window, cx| {
                cx.new(|cx| app::Flink::new(core, window, cx))
            });
            cx.spawn(async move |_| {
                // Without a window nobody could see or end the program.
                if let Err(e) = window.await {
                    no_window(&log, &e);
                }
            })
            .detach();
            cx.activate(true);
        });
}
