//! Pictures of a webcam, on a thread of its own while the camera is on.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use flink_picture::I420;
use nokhwa::Camera;
use nokhwa::utils::{
    ApiBackend, CameraFormat, CameraIndex, FrameFormat, RequestedFormat, RequestedFormatType,
};

use crate::fake::{self, FAKE};

const WIDTH: u32 = 1280;
const HEIGHT: u32 = 720;
const RATE: u32 = 30;
/// Broken pictures in a row until the camera counts as gone.
const PATIENCE: u32 = 60;
const FORMATS: [FrameFormat; 3] = [FrameFormat::MJPEG, FrameFormat::YUYV, FrameFormat::NV12];

/// Windows N has no cameras until its "Media Feature Pack" is installed.
fn possible() -> bool {
    !cfg!(windows)
        || std::env::var_os("SystemRoot").is_some_and(|root| {
            let system = std::path::Path::new(&root).join("System32");
            ["mf.dll", "mfplat.dll", "mfreadwrite.dll"]
                .iter()
                .all(|f| system.join(f).exists())
        })
}

fn all() -> Vec<(CameraIndex, String)> {
    if !possible() {
        return Vec::new();
    }
    let found = nokhwa::query(ApiBackend::Auto).unwrap_or_default();
    found
        .into_iter()
        .map(|c| (c.index().clone(), c.human_name()))
        .collect()
}

/// Names of the cameras that are connected.
#[must_use]
pub fn cameras() -> Vec<String> {
    let mut names: Vec<String> = all().into_iter().map(|(_, name)| name).collect();
    names.sort();
    names.dedup();
    names
}

/// Stops when dropped.
pub struct Running(pub(crate) Arc<AtomicBool>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

fn open(wanted: &str) -> Option<Camera> {
    let mut list = all();
    // The chosen one first. A webcam often has a second entry that gives no pictures.
    list.sort_by_key(|(index, name)| {
        (
            crate::device_id(name) != wanted,
            index.as_index().unwrap_or(u32::MAX),
        )
    });
    for (index, _) in list {
        for format in FORMATS {
            let wish = CameraFormat::new_from(WIDTH, HEIGHT, format, RATE);
            let wish = RequestedFormat::with_formats(RequestedFormatType::Closest(wish), &FORMATS);
            let opened = Camera::new(index.clone(), wish).and_then(|mut c| {
                c.open_stream()?;
                Ok(c)
            });
            match opened {
                Ok(c) => return Some(c),
                Err(e) => tracing::info!(event = "call.camera_refused", error = %e),
            }
        }
    }
    None
}

/// `picture` gets every picture; `gone` is called when there is no camera (any more).
pub fn start(
    wanted: String,
    picture: impl Fn(I420) + Send + 'static,
    gone: impl FnOnce() + Send + 'static,
) -> Running {
    if FAKE {
        return fake::camera(picture);
    }
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = stop.clone();
    let work = move || {
        let Some(mut camera) = open(&wanted) else {
            return gone();
        };
        let mut broken = 0;
        while !stopped.load(Ordering::Relaxed) {
            let p = camera.frame().ok().and_then(|f| {
                let (w, h) = (f.resolution().width() as usize, f.resolution().height() as usize);
                match f.source_frame_format() {
                    FrameFormat::MJPEG => I420::from_jpeg(f.buffer()),
                    FrameFormat::YUYV => I420::from_yuyv(w, h, f.buffer()),
                    FrameFormat::NV12 => I420::from_nv12(w, h, f.buffer()),
                    _ => None,
                }
            });
            if let Some(p) = p {
                broken = 0;
                picture(p);
                continue;
            }
            broken += 1;
            if broken > PATIENCE {
                return gone();
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let _ = camera.stop_stream();
    };
    let _ = std::thread::Builder::new()
        .name("flink-camera".into())
        .spawn(work);
    Running(stop)
}
