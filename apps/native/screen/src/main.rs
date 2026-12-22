//! Asks the desktop which screen or window to share, and writes its pictures to the output:
//! width and height (four bytes each, low byte first), then the picture in I420.
//!
//! A program of its own because it needs `PipeWire`, and Flink should start without. It ends
//! when its input closes, so it never outlives Flink. Exit code 3: this system cannot do it.
#![forbid(unsafe_code)]
#![warn(clippy::pedantic)]

#[cfg(target_os = "linux")]
mod portal;
#[cfg(target_os = "linux")]
mod x11;

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    let watch = std::thread::Builder::new().spawn(|| {
        let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
        std::process::exit(0);
    });
    if watch.is_err() {
        return 1.into();
    }
    let done = match portal::share() {
        Err(portal::Failure::Missing(e)) => {
            eprintln!("no screen portal: {e}");
            x11::share()
        }
        Err(portal::Failure::Broken(e)) => Err(e),
        Err(portal::Failure::Cancelled) | Ok(()) => Ok(()),
    };
    match done {
        Ok(()) => 0.into(),
        Err(e) => {
            eprintln!("cannot share the screen: {e}");
            3.into()
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() {}

/// Large enough for text, small enough for a call.
#[cfg(target_os = "linux")]
const MOST: (usize, usize) = (1920, 1080);

/// False when nobody reads any more.
#[cfg(target_os = "linux")]
fn write(p: flink_picture::I420) -> bool {
    use std::io::Write;
    let (w, h) = p.size_within(MOST.0, MOST.1);
    let p = p.scaled(w, h);
    let mut out = std::io::stdout().lock();
    let head = [p.width(), p.height()].map(|n| u32::try_from(n).unwrap_or(0).to_le_bytes());
    out.write_all(head.as_flattened())
        .and_then(|()| out.write_all(p.data()))
        .and_then(|()| out.flush())
        .is_ok()
}
