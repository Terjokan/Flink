//! VP8 with libvpx, for calls: pictures in, frames out, and back. All unsafe code for video is
//! in this crate; the C library is built by `scripts/vpx.sh` from a pinned release.
#![warn(clippy::pedantic)]
#![allow(clippy::missing_errors_doc, clippy::cast_possible_truncation)]

#[allow(non_camel_case_types, non_upper_case_globals, dead_code, clippy::all, clippy::pedantic)]
mod sys;

use std::ffi::{c_int, c_long, c_uint};
use std::mem::MaybeUninit;
use std::ptr;

/// The largest side of a picture, also for pictures of others.
pub const MAX_SIDE: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Error(pub u32);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "libvpx error {}", self.0)
    }
}
impl std::error::Error for Error {}

fn check(code: sys::vpx_codec_err_t) -> Result<(), Error> {
    if code == sys::VPX_CODEC_OK { Ok(()) } else { Err(Error(code)) }
}

const BAD_PARAMETER: Error = Error(8);

/// A picture in I420: brightness, then the two colour planes at half the size. Width and
/// height are even.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct I420 {
    width: usize,
    height: usize,
    data: Vec<u8>,
}

impl I420 {
    /// A black picture. Odd sizes are rounded down, too large or small ones are limited.
    #[must_use]
    pub fn new(width: usize, height: usize) -> Self {
        let side = |n: usize| n.clamp(16, MAX_SIDE) & !1;
        let (width, height) = (side(width), side(height));
        let mut data = vec![0; width * height * 3 / 2];
        data[width * height..].fill(128);
        Self { width, height, data }
    }
    #[must_use]
    pub fn width(&self) -> usize {
        self.width
    }
    #[must_use]
    pub fn height(&self) -> usize {
        self.height
    }
    #[must_use]
    pub fn data(&self) -> &[u8] {
        &self.data
    }
    #[must_use]
    pub fn data_mut(&mut self) -> &mut [u8] {
        &mut self.data
    }
    /// Brightness, blue difference, red difference; the last two with half the width.
    #[must_use]
    pub fn planes(&self) -> (&[u8], &[u8], &[u8]) {
        let (y, rest) = self.data.split_at(self.width * self.height);
        let (u, v) = rest.split_at(rest.len() / 2);
        (y, u, v)
    }
    pub fn planes_mut(&mut self) -> (&mut [u8], &mut [u8], &mut [u8]) {
        let (y, rest) = self.data.split_at_mut(self.width * self.height);
        let half = rest.len() / 2;
        let (u, v) = rest.split_at_mut(half);
        (y, u, v)
    }
}

pub struct Frame {
    pub data: Vec<u8>,
    pub key: bool,
}

/// The library's state. It is large and points to itself in places, so it never moves.
struct Context(Box<sys::vpx_codec_ctx_t>);

// SAFETY: libvpx keeps no thread-local state; a context may be used by one thread at a time,
// which `&mut self` everywhere ensures.
unsafe impl Send for Context {}

impl Drop for Context {
    fn drop(&mut self) {
        // SAFETY: a `Context` exists only after a successful init, and is destroyed once.
        unsafe { sys::vpx_codec_destroy(&raw mut *self.0) };
    }
}

impl Context {
    fn control(&mut self, id: sys::vp8e_enc_control_id, value: c_int) -> Result<(), Error> {
        // SAFETY: every control used in this file takes one int (or unsigned int).
        check(unsafe { sys::vpx_codec_control_(&raw mut *self.0, id.cast_signed(), value) })
    }
}

pub struct Encoder {
    ctx: Context,
    cfg: sys::vpx_codec_enc_cfg_t,
    time: i64,
}

impl Encoder {
    /// `screen` is tuned for sharp text that rarely changes, otherwise for a camera.
    pub fn new(width: usize, height: usize, kbps: u32, screen: bool) -> Result<Self, Error> {
        if !(16..=MAX_SIDE).contains(&width) || !(16..=MAX_SIDE).contains(&height) {
            return Err(BAD_PARAMETER);
        }
        let mut cfg = MaybeUninit::<sys::vpx_codec_enc_cfg_t>::zeroed();
        // SAFETY: the interface is a static of the library, `cfg` is written by the call; a
        // zeroed value is valid for this plain C struct anyway.
        let mut cfg = unsafe {
            check(sys::vpx_codec_enc_config_default(
                sys::vpx_codec_vp8_cx(),
                cfg.as_mut_ptr(),
                0,
            ))?;
            cfg.assume_init()
        };
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        cfg.g_w = width as c_uint;
        cfg.g_h = height as c_uint;
        cfg.g_threads = if width * height < 640 * 480 { 1 } else { cores.div_ceil(3).min(4) as c_uint };
        // Milliseconds.
        cfg.g_timebase = sys::vpx_rational { num: 1, den: 1000 };
        cfg.g_error_resilient = sys::VPX_ERROR_RESILIENT_DEFAULT;
        cfg.g_pass = sys::VPX_RC_ONE_PASS;
        cfg.g_lag_in_frames = 0;
        cfg.rc_end_usage = sys::VPX_CBR;
        cfg.rc_target_bitrate = kbps.max(30);
        cfg.rc_dropframe_thresh = if screen { 0 } else { 30 };
        cfg.rc_min_quantizer = 2;
        cfg.rc_max_quantizer = 56;
        cfg.rc_undershoot_pct = 100;
        cfg.rc_overshoot_pct = 15;
        cfg.rc_buf_sz = 1000;
        cfg.rc_buf_initial_sz = 500;
        cfg.rc_buf_optimal_sz = 600;
        cfg.rc_resize_allowed = 0;
        // Only when the other side asks for one.
        cfg.kf_mode = sys::VPX_KF_AUTO;
        cfg.kf_max_dist = 3000;
        let mut raw = Box::new(MaybeUninit::<sys::vpx_codec_ctx_t>::zeroed());
        // SAFETY: `raw` is zeroed memory of the right size, `cfg` comes from the library; on
        // success the context is initialised and owned by `Context` from here on.
        let ctx = unsafe {
            check(sys::vpx_codec_enc_init_ver(
                raw.as_mut_ptr(),
                sys::vpx_codec_vp8_cx(),
                &raw const cfg,
                0,
                sys::VPX_ENCODER_ABI_VERSION.cast_signed(),
            ))?;
            Context(raw.assume_init())
        };
        let mut encoder = Self { ctx, cfg, time: -1 };
        for (id, value) in [
            (sys::VP8E_SET_CPUUSED, if screen { -10 } else { -8 }),
            (sys::VP8E_SET_STATIC_THRESHOLD, if screen { 100 } else { 1 }),
            (sys::VP8E_SET_NOISE_SENSITIVITY, i32::from(!screen)),
            (sys::VP8E_SET_TOKEN_PARTITIONS, 1),
            (sys::VP8E_SET_MAX_INTRA_BITRATE_PCT, if screen { 0 } else { 900 }),
            (sys::VP8E_SET_SCREEN_CONTENT_MODE, i32::from(screen)),
        ] {
            encoder.ctx.control(id, value)?;
        }
        Ok(encoder)
    }

    /// Whether this encoder was made for pictures of this size.
    #[must_use]
    pub fn fits(&self, p: &I420) -> bool {
        self.cfg.g_w as usize == p.width && self.cfg.g_h as usize == p.height
    }

    pub fn set_bitrate(&mut self, kbps: u32) -> Result<(), Error> {
        let kbps = kbps.max(30);
        if self.cfg.rc_target_bitrate == kbps {
            return Ok(());
        }
        self.cfg.rc_target_bitrate = kbps;
        // SAFETY: an initialised context, and its own configuration with one number changed.
        check(unsafe { sys::vpx_codec_enc_config_set(&raw mut *self.ctx.0, &raw const self.cfg) })
    }

    /// `at` in milliseconds, growing. Nothing comes back when the encoder skips the picture to
    /// keep to the bitrate.
    pub fn encode(&mut self, p: &I420, at: i64, key: bool) -> Result<Option<Frame>, Error> {
        if !self.fits(p) {
            return Err(BAD_PARAMETER);
        }
        let at = at.max(self.time + 1);
        let duration = (at - self.time).clamp(1, 1000);
        self.time = at;
        let mut img = MaybeUninit::<sys::vpx_image_t>::zeroed();
        let flags = if key { c_long::from(sys::VPX_EFLAG_FORCE_KF.cast_signed()) } else { 0 };
        // SAFETY: `img` describes `p.data`, which holds width * height * 3 / 2 bytes with even
        // sides (kept by `I420`), and stays borrowed during the call. The encoder only reads it.
        // The packets point into the context and are copied before the next call.
        unsafe {
            let wrapped = sys::vpx_img_wrap(
                img.as_mut_ptr(),
                sys::VPX_IMG_FMT_I420,
                self.cfg.g_w,
                self.cfg.g_h,
                1,
                p.data.as_ptr().cast_mut(),
            );
            if wrapped.is_null() {
                return Err(BAD_PARAMETER);
            }
            check(sys::vpx_codec_encode(
                &raw mut *self.ctx.0,
                wrapped,
                at,
                duration as _,
                flags,
                sys::VPX_DL_REALTIME.into(),
            ))?;
            let mut iter = ptr::null();
            let mut out: Option<Frame> = None;
            while let Some(packet) = sys::vpx_codec_get_cx_data(&raw mut *self.ctx.0, &raw mut iter).as_ref() {
                if packet.kind != sys::VPX_CODEC_CX_FRAME_PKT {
                    continue;
                }
                let f = packet.data.frame;
                let bytes = std::slice::from_raw_parts(f.buf.cast::<u8>(), f.sz);
                let frame = out.get_or_insert_with(|| Frame { data: Vec::new(), key: false });
                frame.data.extend_from_slice(bytes);
                frame.key |= f.flags & sys::VPX_FRAME_IS_KEY != 0;
            }
            Ok(out)
        }
    }
}

pub struct Decoder(Context);

impl Decoder {
    pub fn new() -> Result<Self, Error> {
        let mut raw = Box::new(MaybeUninit::<sys::vpx_codec_ctx_t>::zeroed());
        let cfg = sys::vpx_codec_dec_cfg_t { threads: 2, w: 0, h: 0 };
        // SAFETY: as in `Encoder::new`.
        unsafe {
            check(sys::vpx_codec_dec_init_ver(
                raw.as_mut_ptr(),
                sys::vpx_codec_vp8_dx(),
                &raw const cfg,
                0,
                sys::VPX_DECODER_ABI_VERSION.cast_signed(),
            ))?;
            Ok(Self(Context(raw.assume_init())))
        }
    }

    pub fn decode(&mut self, frame: &[u8]) -> Result<Option<I420>, Error> {
        // The size stands in the clear in a key frame: refuse huge ones before memory is taken.
        if let [first, _, _, 0x9d, 0x01, 0x2a, w0, w1, h0, h1, ..] = *frame
            && first & 1 == 0
        {
            let side = |lo, hi| usize::from(u16::from_le_bytes([lo, hi]) & 0x3fff);
            if side(w0, w1) > MAX_SIDE || side(h0, h1) > MAX_SIDE {
                return Err(BAD_PARAMETER);
            }
        }
        let len = c_uint::try_from(frame.len()).map_err(|_| BAD_PARAMETER)?;
        if len == 0 {
            // For libvpx that would mean "lost, show the last one again".
            return Err(BAD_PARAMETER);
        }
        // SAFETY: pointer and length belong to `frame`. The picture belongs to the context
        // until the next call and is copied here, row by row, within the sizes it states.
        unsafe {
            check(sys::vpx_codec_decode(&raw mut *self.0.0, frame.as_ptr(), len, ptr::null_mut(), 0))?;
            let mut iter = ptr::null();
            let Some(img) = sys::vpx_codec_get_frame(&raw mut *self.0.0, &raw mut iter).as_ref() else {
                return Ok(None);
            };
            let (w, h) = (img.d_w as usize, img.d_h as usize);
            if img.fmt != sys::VPX_IMG_FMT_I420 || !(16..=MAX_SIDE).contains(&w) || !(16..=MAX_SIDE).contains(&h) {
                return Err(BAD_PARAMETER);
            }
            let mut out = I420::new(w, h);
            let (w, h) = (out.width, out.height);
            let (y, u, v) = out.planes_mut();
            for (plane, target, width, rows) in [(0, y, w, h), (1, u, w / 2, h / 2), (2, v, w / 2, h / 2)] {
                let stride = img.stride[plane] as isize;
                for (row, line) in target.chunks_exact_mut(width).take(rows).enumerate() {
                    let from = img.planes[plane].offset(row.cast_signed() * stride);
                    ptr::copy_nonoverlapping(from, line.as_mut_ptr(), width);
                }
            }
            Ok(Some(out))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn picture(shift: usize) -> I420 {
        let mut p = I420::new(320, 240);
        let w = p.width();
        for (i, y) in p.planes_mut().0.iter_mut().enumerate() {
            *y = (usize::midpoint(i % w, shift) + i / w / 2) as u8;
        }
        p
    }

    #[test]
    fn pictures_survive() -> Result<(), Error> {
        for screen in [false, true] {
            let mut encoder = Encoder::new(320, 240, 1500, screen)?;
            let mut decoder = Decoder::new()?;
            for n in 0..20usize {
                let p = picture(n);
                let Some(frame) = encoder.encode(&p, n.cast_signed() as i64 * 33, n == 10)? else {
                    continue;
                };
                assert_eq!(frame.key, n == 0 || n == 10);
                assert_eq!(frame.data[0] & 1 == 0, frame.key);
                let got = decoder.decode(&frame.data)?.ok_or(BAD_PARAMETER)?;
                assert_eq!((got.width(), got.height()), (320, 240));
                let wrong: u64 = p.data().iter().zip(got.data()).map(|(a, b)| u64::from(a.abs_diff(*b))).sum();
                assert!(wrong / (p.data().len() as u64) < 8, "{wrong}");
            }
            encoder.set_bitrate(300)?;
            assert!(encoder.encode(&I420::new(640, 480), 1000, false).is_err());
        }
        Ok(())
    }

    #[test]
    fn rubbish_is_refused() -> Result<(), Error> {
        let mut decoder = Decoder::new()?;
        assert!(decoder.decode(&[]).is_err());
        assert!(decoder.decode(&[7; 40]).is_err());
        let mut frame = Encoder::new(320, 240, 500, false)?
            .encode(&picture(0), 0, true)?
            .ok_or(BAD_PARAMETER)?
            .data;
        frame[7] = 0x3f;
        assert!(decoder.decode(&frame).is_err());
        Ok(())
    }
}
