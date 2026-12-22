//! The way of today's desktops (Wayland, and most with X11): a dialog of the system, then
//! pictures through `PipeWire`.
use std::os::fd::OwnedFd;
use std::time::{Duration, Instant};

use ashpd::desktop::screencast::{
    CursorMode, OpenPipeWireRemoteOptions, Screencast, SelectSourcesOptions, SourceType, StartCastOptions,
};
use ashpd::desktop::{CreateSessionOptions, PersistMode, ResponseError};
use flink_picture::I420;
use pipewire as pw;
use pw::spa::param::ParamType;
use pw::spa::param::format::{FormatProperties, MediaSubtype, MediaType};
use pw::spa::param::video::{VideoFormat, VideoInfoRaw};
use pw::spa::pod::{Pod, Value, object, property, serialize::PodSerializer};
use pw::spa::utils::{Direction, Fraction, Rectangle, SpaTypes};
use pw::stream::{StreamBox, StreamFlags, StreamState};

pub enum Failure {
    /// The desktop does not offer this.
    Missing(String),
    Cancelled,
    Broken(String),
}

/// Between two pictures; the call rarely wants more.
const PACE: Duration = Duration::from_millis(30);

pub fn share() -> Result<(), Failure> {
    let missing = |e: ashpd::Error| Failure::Missing(e.to_string());
    async_io::block_on(async {
        let portal = Screencast::new().await.map_err(missing)?;
        let kinds = portal.available_source_types().await.map_err(missing)?;
        let cursors = portal.available_cursor_modes().await.unwrap_or_default();
        let session = portal
            .create_session(CreateSessionOptions::default())
            .await
            .map_err(missing)?;
        let mut wish = SelectSourcesOptions::default()
            .set_sources(kinds & (SourceType::MONITOR | SourceType::WINDOW))
            .set_multiple(false)
            // Ask every time: sharing must never start without a click.
            .set_persist_mode(PersistMode::DoNot);
        if cursors.contains(CursorMode::EMBEDDED) {
            wish = wish.set_cursor_mode(CursorMode::EMBEDDED);
        }
        portal.select_sources(&session, wish).await.map_err(missing)?;
        let chosen = portal
            .start(&session, None, StartCastOptions::default())
            .await
            .and_then(|r| r.response())
            .map_err(|e| match e {
                ashpd::Error::Response(ResponseError::Cancelled) => Failure::Cancelled,
                e => Failure::Broken(e.to_string()),
            })?;
        let node = chosen
            .streams()
            .first()
            .ok_or(Failure::Cancelled)?
            .pipe_wire_node_id();
        let remote = portal
            .open_pipe_wire_remote(&session, OpenPipeWireRemoteOptions::default())
            .await
            .map_err(|e| Failure::Broken(e.to_string()))?;
        let done = pictures(remote, node).map_err(|e| Failure::Broken(e.to_string()));
        let _ = session.close().await;
        done
    })
}

/// What we understand: four bytes per pixel, any size.
fn wish() -> Result<Vec<u8>, pw::Error> {
    let wish = object!(
        SpaTypes::ObjectParamFormat,
        ParamType::EnumFormat,
        property!(FormatProperties::MediaType, Id, MediaType::Video),
        property!(FormatProperties::MediaSubtype, Id, MediaSubtype::Raw),
        property!(
            FormatProperties::VideoFormat,
            Choice,
            Enum,
            Id,
            VideoFormat::BGRx,
            VideoFormat::BGRx,
            VideoFormat::BGRA,
            VideoFormat::RGBx,
            VideoFormat::RGBA,
        ),
        property!(
            FormatProperties::VideoSize,
            Choice,
            Range,
            Rectangle,
            Rectangle {
                width: 1920,
                height: 1080
            },
            Rectangle { width: 1, height: 1 },
            Rectangle {
                width: 16384,
                height: 16384
            }
        ),
        property!(
            FormatProperties::VideoFramerate,
            Choice,
            Range,
            Fraction,
            Fraction { num: 30, denom: 1 },
            Fraction { num: 0, denom: 1 },
            Fraction { num: 60, denom: 1 }
        ),
    );
    PodSerializer::serialize(std::io::Cursor::new(Vec::new()), &Value::Object(wish))
        .map(|(c, _)| c.into_inner())
        .map_err(|_| pw::Error::CreationFailed)
}

struct Seen {
    format: VideoInfoRaw,
    due: Instant,
}

/// Runs until the person stops it in the desktop, or nobody reads any more.
fn pictures(remote: OwnedFd, node: u32) -> Result<(), pw::Error> {
    pw::init();
    let main = pw::main_loop::MainLoopRc::new(None)?;
    let context = pw::context::ContextRc::new(&main, None)?;
    let core = context.connect_fd_rc(remote, None)?;
    let stream = StreamBox::new(
        &core,
        "flink-screen",
        pw::properties::properties! {
            *pw::keys::MEDIA_TYPE => "Video",
            *pw::keys::MEDIA_CATEGORY => "Capture",
            *pw::keys::MEDIA_ROLE => "Screen",
        },
    )?;
    let (ended, unread) = (main.clone(), main.clone());
    let seen = Seen {
        format: VideoInfoRaw::default(),
        due: Instant::now(),
    };
    let _listener = stream
        .add_local_listener_with_user_data(seen)
        .state_changed(move |_, _, old, new| {
            let over = matches!(new, StreamState::Error(_))
                || (matches!(new, StreamState::Unconnected) && !matches!(old, StreamState::Unconnected));
            if over {
                ended.quit();
            }
        })
        .param_changed(|_, seen, id, param| {
            if let Some(param) = param.filter(|_| id == ParamType::Format.as_raw()) {
                let _ = seen.format.parse(param);
            }
        })
        .process(move |stream, seen| {
            // Only the newest picture counts.
            let mut newest = None;
            while let Some(b) = stream.dequeue_buffer() {
                newest = Some(b);
            }
            let Some(mut buffer) = newest else { return };
            let now = Instant::now();
            if now < seen.due {
                return;
            }
            let Some(data) = buffer.datas_mut().first_mut() else {
                return;
            };
            let (offset, stride, size) = {
                let c = data.chunk();
                (
                    c.offset() as usize,
                    usize::try_from(c.stride()).unwrap_or(0),
                    c.size(),
                )
            };
            // No contents: only the mouse moved, or a window is hidden.
            let Some(bytes) = data.data().and_then(|d| d.get(offset..)).filter(|_| size > 0) else {
                return;
            };
            let (w, h) = (
                seen.format.size().width as usize,
                seen.format.size().height as usize,
            );
            let stride = if stride == 0 { w * 4 } else { stride };
            let format = seen.format.format();
            let rgb = format == VideoFormat::RGBx || format == VideoFormat::RGBA;
            if let Some(p) = I420::from_rgba(w, h, stride, rgb, bytes) {
                seen.due = now + PACE;
                if !crate::write(p) {
                    unread.quit();
                }
            }
        })
        .register()?;
    let wish = wish()?;
    let mut wishes = [Pod::from_bytes(&wish).ok_or(pw::Error::CreationFailed)?];
    let flags = StreamFlags::AUTOCONNECT | StreamFlags::MAP_BUFFERS;
    stream.connect(Direction::Input, Some(node), flags, &mut wishes)?;
    main.run();
    Ok(())
}
