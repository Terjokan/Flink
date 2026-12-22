//! The symbol next to the clock: opens the window, or ends Flink. Desktops without a place for
//! it (GNOME) do without; starting Flink again opens the window there.
use tokio::sync::mpsc::UnboundedSender;

use crate::background::Wish;
use crate::words::t;

/// Pixels as red, green, blue, alpha.
fn picture(size: u32) -> Option<image::RgbaImage> {
    let icon = image::load_from_memory(include_bytes!("../icon.png")).ok()?;
    Some(icon.thumbnail(size, size).into_rgba8())
}

#[cfg(target_os = "linux")]
mod system {
    use super::{UnboundedSender, Wish, picture, t};
    use ksni::blocking::{Handle, TrayMethods};
    use ksni::menu::StandardItem;

    struct Symbol(UnboundedSender<Wish>);

    impl ksni::Tray for Symbol {
        fn id(&self) -> String {
            "org.flink.desktop".into()
        }
        fn title(&self) -> String {
            "Flink".into()
        }
        fn icon_pixmap(&self) -> Vec<ksni::Icon> {
            let icon = |size| {
                let mut p = picture(size)?;
                // The protocol wants alpha first.
                p.pixels_mut().for_each(|p| p.0.rotate_right(1));
                let (width, height) = (p.width().cast_signed(), p.height().cast_signed());
                Some(ksni::Icon {
                    width,
                    height,
                    data: p.into_raw(),
                })
            };
            [22, 48].into_iter().filter_map(icon).collect()
        }
        fn activate(&mut self, _: i32, _: i32) {
            let _ = self.0.send(Wish::Show);
        }
        fn menu(&self) -> Vec<ksni::MenuItem<Self>> {
            let item = |label: String, wish: fn() -> Wish| {
                StandardItem {
                    label,
                    activate: Box::new(move |s: &mut Self| {
                        let _ = s.0.send(wish());
                    }),
                    ..Default::default()
                }
                .into()
            };
            vec![
                item(t("tray.open"), || Wish::Show),
                item(t("tray.quit"), || Wish::Quit),
            ]
        }
    }

    pub struct Tray(Handle<Symbol>);

    impl Tray {
        pub fn new(wishes: UnboundedSender<Wish>) -> Option<Self> {
            Symbol(wishes).spawn().ok().map(Self)
        }
    }

    impl Drop for Tray {
        fn drop(&mut self) {
            self.0.shutdown();
        }
    }
}

#[cfg(windows)]
mod system {
    use super::{UnboundedSender, Wish, picture, t};
    use std::sync::Arc;
    use tray_icon::menu::{Menu, MenuEvent, MenuItem};
    use tray_icon::{Icon, MouseButton, TrayIcon, TrayIconBuilder, TrayIconEvent};

    /// Fixed, because the handler is set only once, also when the symbol is made again.
    const OPEN: &str = "open";

    pub struct Tray(#[allow(dead_code)] TrayIcon);

    impl Tray {
        pub fn new(wishes: UnboundedSender<Wish>) -> Option<Self> {
            let p = picture(32)?;
            let (width, height) = p.dimensions();
            let icon = Icon::from_rgba(p.into_raw(), width, height).ok()?;
            let open = MenuItem::with_id(OPEN, t("tray.open"), true, None);
            let quit = MenuItem::new(t("tray.quit"), true, None);
            let menu = Menu::with_items(&[&open, &quit]).ok()?;
            let clicked = wishes.clone();
            MenuEvent::set_event_handler(Some(Arc::new(move |e: MenuEvent| {
                let wish = if e.id == OPEN { Wish::Show } else { Wish::Quit };
                let _ = wishes.send(wish);
            })));
            TrayIconEvent::set_event_handler(Some(move |e| {
                if let TrayIconEvent::Click {
                    button: MouseButton::Left,
                    ..
                } = e
                {
                    let _ = clicked.send(Wish::Show);
                }
            }));
            TrayIconBuilder::new()
                .with_icon(icon)
                .with_tooltip("Flink")
                .with_menu(Box::new(menu))
                .with_menu_on_left_click(false)
                .build()
                .ok()
                .map(Self)
        }
    }
}

pub use system::Tray;
