//! Older desktops with X11 and no dialog for this: the whole screen. The mouse is not visible.
use std::time::{Duration, Instant};

use flink_picture::I420;
use x11rb::connection::Connection;
use x11rb::protocol::xproto::{ConnectionExt, ImageFormat};

const PACE: Duration = Duration::from_millis(100);

pub fn share() -> Result<(), String> {
    // There, programs with X11 see only a black screen.
    if std::env::var_os("WAYLAND_DISPLAY").is_some() {
        return Err("not possible with this Wayland desktop".into());
    }
    let failed = |e: &dyn std::fmt::Display| e.to_string();
    let (display, number) = x11rb::connect(None).map_err(|e| failed(&e))?;
    let screen = display.setup().roots.get(number).ok_or("no screen")?;
    let mut last = Vec::new();
    loop {
        let start = Instant::now();
        let size = display
            .get_geometry(screen.root)
            .map_err(|e| failed(&e))?
            .reply()
            .map_err(|e| failed(&e))?;
        let (w, h) = (size.width, size.height);
        let image = display
            .get_image(ImageFormat::Z_PIXMAP, screen.root, 0, 0, w, h, !0)
            .map_err(|e| failed(&e))?
            .reply();
        // Refused for a moment while the size changes.
        if let Ok(image) = image
            && image.data != last
        {
            let (w, h) = (usize::from(w), usize::from(h));
            let p = I420::from_rgba(w, h, w * 4, false, &image.data).ok_or("unknown kind of screen")?;
            last = image.data;
            if !crate::write(p) {
                return Ok(());
            }
        }
        std::thread::sleep(
            PACE.saturating_sub(start.elapsed())
                .max(Duration::from_millis(20)),
        );
    }
}
