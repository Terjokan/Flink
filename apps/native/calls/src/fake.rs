//! For tests: a voice nobody has to speak, and pictures nobody has to be in.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::time::Duration;

use flink_picture::I420;

use crate::camera::Running;
use crate::sound::SoundOrder;

pub const FAKE: bool = cfg!(any(test, feature = "fake"));

/// Calls `step` again and again until the result is dropped.
fn repeat(every: Duration, mut step: impl FnMut(usize) + Send + 'static) -> Running {
    let ended = Arc::new(AtomicBool::new(false));
    let stopped = ended.clone();
    let _ = std::thread::Builder::new()
        .name("flink-fake".into())
        .spawn(move || {
            for n in 0.. {
                if stopped.load(Ordering::Relaxed) {
                    return;
                }
                step(n);
                std::thread::sleep(every);
            }
        });
    Running(ended)
}

/// Something like syllables, and a pause every other second.
pub fn microphone(to: Sender<SoundOrder>) -> Running {
    repeat(Duration::from_millis(10), move |step| {
        let sound = |n: usize| {
            let t = ((step * 480 + n) % 96_000) as f32 / 48_000.0;
            let voice: f32 = (1..12u8)
                .map(|h| (t * 140.0 * f32::from(h) * std::f32::consts::TAU).sin() / f32::from(h))
                .sum();
            let syllable = (t * 4.0 * std::f32::consts::PI).sin().abs();
            if t < 1.0 { voice * 0.15 * syllable } else { 0.0 }
        };
        let _ = to.send(SoundOrder::Recorded((0..480).map(sound).collect()));
    })
}

/// A square that moves, on a coloured ground.
fn pattern(n: usize, width: usize, height: usize, ground: [u8; 4]) -> Option<I420> {
    let mut data = ground.repeat(width * height);
    let size = height / 5;
    let x = n * 6 % (width - size);
    for y in height / 3..height / 3 + size {
        data.get_mut((y * width + x) * 4..(y * width + x + size) * 4)?
            .fill(240);
    }
    I420::from_rgba(width, height, width * 4, false, &data)
}

pub fn camera(picture: impl Fn(I420) + Send + 'static) -> Running {
    repeat(Duration::from_millis(33), move |n| {
        if let Some(p) = pattern(n, 1280, 720, [140, 90, 30, 0]) {
            picture(p);
        }
    })
}

/// Stands still, as screens mostly do.
pub fn screen(picture: impl Fn(I420) + Send + 'static) -> Running {
    repeat(Duration::from_millis(100), move |n| {
        if n == 0
            && let Some(p) = pattern(n, 1920, 1080, [30, 30, 200, 0])
        {
            picture(p);
        }
    })
}
