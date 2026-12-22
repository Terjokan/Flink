//! Between pictures and frames: sending adapts size and rate to the connection, receiving
//! decodes on a thread of its own.
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use flink_picture::I420;
use flink_vpx::{Decoder, Encoder, Frame};

use crate::{Bgra, Tell, View, Views};

pub const CAMERA_MOST: u32 = 2_000;
pub const SCREEN_MOST: u32 = 4_000;
/// A still screen is sent again at this distance: it gets sharper, and a late key frame works.
const AGAIN: Duration = Duration::from_millis(500);

/// Size limits and pictures per second for a bitrate (kbit/s).
fn plan(kbps: u32, screen: bool) -> (usize, usize, u32) {
    match (screen, kbps) {
        (true, 2_000..) => (1920, 1080, 30),
        (true, 700..) => (1920, 1080, 12),
        (true, 300..) => (1280, 720, 8),
        (true, _) => (1280, 720, 4),
        (false, 1_100..) => (1280, 720, 30),
        (false, 500..) => (960, 540, 30),
        (false, 220..) => (640, 360, 25),
        (false, _) => (320, 180, 15),
    }
}

/// The newest picture of a camera or screen, waiting to be encoded.
#[derive(Default)]
struct Slot {
    picture: Mutex<(Option<I420>, bool)>,
    changed: Condvar,
}

struct Wishes {
    kbps: AtomicU32,
    key: AtomicBool,
}

/// Encodes what is put in. Ends when dropped.
pub struct Outgoing {
    slot: Arc<Slot>,
    wishes: Arc<Wishes>,
}

/// Puts pictures into an [`Outgoing`].
#[derive(Clone)]
pub struct Feed(Arc<Slot>);

impl Feed {
    pub fn put(&self, p: I420) {
        if let Ok(mut s) = self.0.picture.lock() {
            s.0 = Some(p);
            self.0.changed.notify_one();
        }
    }
}

impl Drop for Outgoing {
    fn drop(&mut self) {
        if let Ok(mut s) = self.slot.picture.lock() {
            s.1 = true;
            self.slot.changed.notify_one();
        }
    }
}

impl Outgoing {
    /// `send` gets finished frames with their time in milliseconds.
    pub fn start(screen: bool, kbps: u32, send: impl Fn(u64, Frame) + Send + 'static) -> Self {
        let slot = Arc::new(Slot::default());
        let wishes = Arc::new(Wishes {
            kbps: AtomicU32::new(kbps),
            key: AtomicBool::new(true),
        });
        let (from, wanted) = (slot.clone(), wishes.clone());
        let _ = std::thread::Builder::new()
            .name("flink-encode".into())
            .spawn(move || encode(screen, &from, &wanted, send));
        Self { slot, wishes }
    }

    pub fn feed(&self) -> Feed {
        Feed(self.slot.clone())
    }

    pub fn set_bitrate(&self, kbps: u32) {
        self.wishes.kbps.store(kbps, Ordering::Relaxed);
    }

    /// The other side cannot go on without a whole picture.
    pub fn send_key(&self) {
        self.wishes.key.store(true, Ordering::Relaxed);
    }
}

fn encode(screen: bool, slot: &Slot, wishes: &Wishes, send: impl Fn(u64, Frame)) {
    let start = Instant::now();
    let mut encoder: Option<Encoder> = None;
    let mut last: Option<I420> = None;
    let mut due = start;
    // The size changes only after a while: each change costs a whole picture.
    let (mut size, mut since) = (plan(wishes.kbps.load(Ordering::Relaxed), screen), start);
    loop {
        let Ok(s) = slot.picture.lock() else { return };
        let Ok((mut s, _)) = slot
            .changed
            .wait_timeout_while(s, AGAIN, |s| s.0.is_none() && !s.1)
        else {
            return;
        };
        if s.1 {
            return;
        }
        let new = s.0.take();
        drop(s);
        let kbps = wishes.kbps.load(Ordering::Relaxed);
        let wish = plan(kbps, screen);
        let smaller = wish.0 < size.0;
        if wish != size && since.elapsed() > Duration::from_secs(if smaller { 2 } else { 8 }) {
            (size, since) = (wish, Instant::now());
        } else if wish == size {
            since = Instant::now();
        }
        let now = Instant::now();
        // Sooner than wanted: skip it. Half a picture of tolerance for uneven cameras.
        let distance = Duration::from_secs(1) / size.2;
        if new.is_some() && now + distance / 2 < due {
            // On a screen it may be the last change for long: keep it for the next round.
            if screen {
                last = new;
            }
            continue;
        }
        due = due.max(now.checked_sub(distance).unwrap_or(now)) + distance;
        let picture = match new {
            Some(p) => {
                let (w, h) = p.size_within(size.0, size.1);
                p.scaled(w, h)
            }
            None => match last.take() {
                Some(p) if screen => {
                    let (w, h) = p.size_within(size.0, size.1);
                    p.scaled(w, h)
                }
                _ => continue,
            },
        };
        if encoder.as_ref().is_none_or(|e| !e.fits(&picture)) {
            encoder = Encoder::new(picture.width(), picture.height(), kbps, screen)
                .inspect_err(|e| tracing::warn!(event = "call.no_encoder", error = %e))
                .ok();
        }
        let Some(e) = encoder.as_mut() else { continue };
        let _ = e.set_bitrate(kbps);
        let at = start.elapsed().as_millis() as u64;
        let key = wishes.key.swap(false, Ordering::Relaxed);
        match e.encode(&picture, at.cast_signed(), key) {
            Ok(Some(frame)) => send(at, frame),
            Ok(None) if key => wishes.key.store(true, Ordering::Relaxed),
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(event = "call.encode_failed", error = %e);
                encoder = None;
            }
        }
        if screen {
            last = Some(picture);
        }
    }
}

/// Decodes the frames of the other side.
pub struct Incoming(Sender<(Vec<u8>, bool)>);

impl Incoming {
    /// `need_key` asks the other side for a whole picture.
    pub fn start(view: View, views: Views, tell: Tell, need_key: impl Fn() + Send + 'static) -> Self {
        let (to, from) = channel::<(Vec<u8>, bool)>();
        let work = move || {
            let mut decoder = None;
            // Frames after a lost one cannot be shown until the next whole picture.
            let mut whole = false;
            let mut asked: Option<Instant> = None;
            while let Ok((frame, follows)) = from.recv() {
                let key = frame.first().is_some_and(|b| b & 1 == 0);
                whole = key || (whole && follows);
                if whole {
                    if decoder.is_none() {
                        decoder = Decoder::new().ok();
                    }
                    match decoder.as_mut().map(|d| d.decode(&frame)) {
                        Some(Ok(Some(p))) => {
                            let data = p.to_bgra();
                            let (width, height) = (p.width(), p.height());
                            views.put(view, Bgra { width, height, data }, &tell);
                        }
                        Some(Ok(None)) => {}
                        _ => {
                            whole = false;
                            decoder = None;
                        }
                    }
                }
                if !whole && asked.is_none_or(|a| a.elapsed() > Duration::from_millis(400)) {
                    asked = Some(Instant::now());
                    need_key();
                }
            }
        };
        let _ = std::thread::Builder::new()
            .name("flink-decode".into())
            .spawn(work);
        Self(to)
    }

    /// `follows`: nothing is missing between the frame before and this one.
    pub fn put(&self, frame: Vec<u8>, follows: bool) {
        let _ = self.0.send((frame, follows));
    }
}
