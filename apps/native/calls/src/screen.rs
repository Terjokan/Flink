//! Pictures of a screen or a window. Which one is chosen in a dialog of the system; Flink sees
//! nothing before that.
use flink_picture::I420;

use crate::fake::{self, FAKE};

/// Why sharing ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// The person closed the dialog, or stopped it in the system.
    Stopped,
    /// This system has no way to share the screen.
    Missing,
}

/// Shares until this is dropped.
#[allow(dead_code)]
pub enum Running {
    Real(system::Running),
    Fake(crate::camera::Running),
}

/// `picture` gets every picture; `ended` is called once at the end.
pub fn start(picture: impl Fn(I420) + Send + 'static, ended: impl FnOnce(End) + Send + 'static) -> Running {
    if FAKE {
        Running::Fake(fake::screen(picture))
    } else {
        Running::Real(system::start(picture, ended))
    }
}

/// On Linux a small program next to Flink does it: it needs `PipeWire`, and Flink itself should
/// start without. It writes pictures to its output: width, height, then the picture in I420.
#[cfg(target_os = "linux")]
mod system {
    use super::{End, I420};
    use std::io::Read;
    use std::process::{Child, Command, Stdio};
    use std::sync::{Arc, Mutex};

    use flink_picture::MAX_SIDE;

    const PROGRAM: &str = "flink-screen";
    const MISSING: i32 = 3;

    pub struct Running(Arc<Mutex<Option<Child>>>);

    impl Drop for Running {
        fn drop(&mut self) {
            if let Ok(mut c) = self.0.lock()
                && let Some(c) = c.as_mut()
            {
                let _ = c.kill();
            }
        }
    }

    fn number(from: &mut impl Read) -> Option<usize> {
        let mut n = [0; 4];
        from.read_exact(&mut n).ok()?;
        usize::try_from(u32::from_le_bytes(n))
            .ok()
            .filter(|n| (16..=MAX_SIDE).contains(n))
    }

    pub fn start(
        picture: impl Fn(I420) + Send + 'static,
        ended: impl FnOnce(End) + Send + 'static,
    ) -> Running {
        let program = std::env::current_exe().ok().map(|p| p.with_file_name(PROGRAM));
        let child = program.and_then(|p| {
            let mut c = Command::new(p);
            c.stdin(Stdio::piped()).stdout(Stdio::piped());
            c.spawn().ok()
        });
        let Some(mut child) = child else {
            ended(End::Missing);
            return Running(Arc::default());
        };
        let out = child.stdout.take();
        let child = Arc::new(Mutex::new(Some(child)));
        let running = child.clone();
        let work = move || {
            let mut out = out;
            while let Some(out) = out.as_mut() {
                let (Some(w), Some(h)) = (number(out), number(out)) else {
                    break;
                };
                let mut data = vec![0; w * h * 3 / 2];
                if out.read_exact(&mut data).is_err() {
                    break;
                }
                let Some(p) = I420::from_data(w, h, data) else {
                    break;
                };
                picture(p);
            }
            let code = running.lock().ok().and_then(|mut c| {
                let mut c = c.take()?;
                let _ = c.kill();
                c.wait().ok()?.code()
            });
            ended(if code == Some(MISSING) {
                End::Missing
            } else {
                End::Stopped
            });
        };
        let _ = std::thread::Builder::new()
            .name("flink-screen".into())
            .spawn(work);
        Running(child)
    }
}

#[cfg(windows)]
mod system {
    use super::{End, I420};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use windows_capture::capture::{Context, GraphicsCaptureApiHandler};
    use windows_capture::frame::Frame;
    use windows_capture::graphics_capture_api::InternalCaptureControl;
    use windows_capture::graphics_capture_picker::GraphicsCapturePicker;
    use windows_capture::settings::{
        ColorFormat, CursorCaptureSettings, DirtyRegionSettings, DrawBorderSettings,
        MinimumUpdateIntervalSettings, SecondaryWindowSettings, Settings,
    };

    pub struct Running(Arc<AtomicBool>);

    impl Drop for Running {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    type Picture = Box<dyn Fn(I420) + Send>;
    type Failure = Box<dyn std::error::Error + Send + Sync>;

    struct Capture {
        picture: Picture,
        stop: Arc<AtomicBool>,
    }

    impl GraphicsCaptureApiHandler for Capture {
        type Flags = (Picture, Arc<AtomicBool>);
        type Error = Failure;

        fn new(ctx: Context<Self::Flags>) -> Result<Self, Failure> {
            let (picture, stop) = ctx.flags;
            Ok(Self { picture, stop })
        }

        fn on_frame_arrived(
            &mut self,
            frame: &mut Frame,
            control: InternalCaptureControl,
        ) -> Result<(), Failure> {
            if self.stop.load(Ordering::Relaxed) {
                control.stop();
                return Ok(());
            }
            let mut b = frame.buffer()?;
            let (w, h, stride) = (b.width(), b.height(), b.row_pitch());
            if let Some(p) =
                I420::from_rgba(w as usize, h as usize, stride as usize, false, b.as_raw_buffer())
            {
                (self.picture)(p);
            }
            Ok(())
        }
    }

    pub fn start(
        picture: impl Fn(I420) + Send + 'static,
        ended: impl FnOnce(End) + Send + 'static,
    ) -> Running {
        let stop = Arc::new(AtomicBool::new(false));
        let flags: (Picture, _) = (Box::new(picture), stop.clone());
        let work = move || {
            let item = match GraphicsCapturePicker::pick_item() {
                Ok(Some(item)) => item,
                Ok(None) => return ended(End::Stopped),
                Err(e) => {
                    tracing::info!(event = "call.screen_refused", error = %e);
                    let cancelled = matches!(e, windows_capture::graphics_capture_picker::Error::Canceled);
                    return ended(if cancelled { End::Stopped } else { End::Missing });
                }
            };
            if flags.1.load(Ordering::Relaxed) {
                return ended(End::Stopped);
            }
            let settings = Settings::new(
                item,
                CursorCaptureSettings::Default,
                DrawBorderSettings::Default,
                SecondaryWindowSettings::Default,
                // Older systems do not know the setting; there the encoder drops what is too much.
                MinimumUpdateIntervalSettings::Default,
                DirtyRegionSettings::Default,
                ColorFormat::Bgra8,
                flags,
            );
            if let Err(e) = Capture::start(settings) {
                tracing::warn!(event = "call.screen_failed", error = %e);
            }
            ended(End::Stopped);
        };
        let _ = std::thread::Builder::new()
            .name("flink-screen".into())
            .spawn(work);
        // A still screen gives no pictures, so the thread notices the end only with the next one.
        Running(stop)
    }
}
