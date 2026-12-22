//! Pictures of calls. Everything is turned into I420, which the video codec wants, and back
//! into BGRA for the window. Colours are BT.601 with limited range, as WebRTC uses them.
#![forbid(unsafe_code)]
#![warn(clippy::pedantic)]
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    clippy::many_single_char_names,
    clippy::missing_panics_doc,
    clippy::chunks_exact_to_as_chunks
)]

use fast_image_resize::images::{Image, ImageRef};
use fast_image_resize::{PixelType, Resizer};
use zune_jpeg::JpegDecoder;
use zune_jpeg::zune_core::bytestream::ZCursor;
use zune_jpeg::zune_core::colorspace::ColorSpace;
use zune_jpeg::zune_core::options::DecoderOptions;

/// The largest side of a picture, also for pictures of others.
pub const MAX_SIDE: usize = 4096;

/// A picture in I420: brightness, then the two colour planes at half the size. Width and
/// height are even.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct I420 {
    width: usize,
    height: usize,
    data: Vec<u8>,
}

fn side(n: usize) -> usize {
    n.clamp(16, MAX_SIDE) & !1
}

impl I420 {
    /// A black picture. Odd sizes are rounded down, too large or small ones are limited.
    #[must_use]
    pub fn new(width: usize, height: usize) -> Self {
        let (width, height) = (side(width), side(height));
        let mut data = vec![16; width * height * 3 / 2];
        data[width * height..].fill(128);
        Self { width, height, data }
    }
    /// From bytes in exactly this layout.
    #[must_use]
    pub fn from_data(width: usize, height: usize, data: Vec<u8>) -> Option<Self> {
        let fits = side(width) == width && side(height) == height && data.len() == width * height * 3 / 2;
        fits.then_some(Self { width, height, data })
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

    /// Two pixels in four bytes: brightness, blue, brightness, red (most webcams).
    #[must_use]
    pub fn from_yuyv(width: usize, height: usize, data: &[u8]) -> Option<Self> {
        let stride = width * 2;
        let mut p = Self::sized(width, height, data.len(), stride * height)?;
        let (w, h) = (p.width, p.height);
        let (y, u, v) = p.planes_mut();
        for (row, line) in data.chunks_exact(stride).take(h).enumerate() {
            for (to, from) in y[row * w..][..w].iter_mut().zip(line.iter().step_by(2)) {
                *to = *from;
            }
            if row % 2 == 0 {
                let at = row / 2 * (w / 2);
                for (n, four) in line.chunks_exact(4).take(w / 2).enumerate() {
                    u[at + n] = four[1];
                    v[at + n] = four[3];
                }
            }
        }
        Some(p)
    }

    /// Brightness, then blue and red differences in turn.
    #[must_use]
    pub fn from_nv12(width: usize, height: usize, data: &[u8]) -> Option<Self> {
        let mut p = Self::sized(width, height, data.len(), width * height * 3 / 2)?;
        let (w, h) = (p.width, p.height);
        let (y, u, v) = p.planes_mut();
        for (to, from) in y.chunks_exact_mut(w).zip(data.chunks_exact(width)) {
            to.copy_from_slice(&from[..w]);
        }
        let colours = &data[width * height..];
        for row in 0..h / 2 {
            let line = &colours[row * width..][..w];
            for (n, two) in line.chunks_exact(2).enumerate() {
                u[row * (w / 2) + n] = two[0];
                v[row * (w / 2) + n] = two[1];
            }
        }
        Some(p)
    }

    /// Webcams send single JPEG pictures at higher resolutions.
    #[must_use]
    pub fn from_jpeg(data: &[u8]) -> Option<Self> {
        let options = DecoderOptions::default()
            .set_max_width(MAX_SIDE)
            .set_max_height(MAX_SIDE)
            .jpeg_set_out_colorspace(ColorSpace::YCbCr);
        let mut decoder = JpegDecoder::new_with_options(ZCursor::new(data), options);
        let pixels = decoder.decode().ok()?;
        let info = decoder.info()?;
        let (width, height) = (usize::from(info.width), usize::from(info.height));
        let mut p = Self::sized(width, height, pixels.len(), width * height * 3)?;
        let (w, h) = (p.width, p.height);
        let (y, u, v) = p.planes_mut();
        // JPEG uses the full range, video leaves room at both ends.
        let luma = |n: u8| ((u32::from(n) * 219 + 127) / 255 + 16) as u8;
        let chroma = |n: u8| ((i32::from(n) - 128) * 224 / 255 + 128) as u8;
        for (row, line) in pixels.chunks_exact(width * 3).take(h).enumerate() {
            for (to, from) in y[row * w..][..w].iter_mut().zip(line.chunks_exact(3)) {
                *to = luma(from[0]);
            }
            if row % 2 == 0 {
                let at = row / 2 * (w / 2);
                for (n, six) in line.chunks_exact(6).take(w / 2).enumerate() {
                    u[at + n] = chroma(six[1]);
                    v[at + n] = chroma(six[2]);
                }
            }
        }
        Some(p)
    }

    /// Four bytes per pixel, rows of `stride` bytes. `rgb`: red first, otherwise blue first.
    #[must_use]
    pub fn from_rgba(width: usize, height: usize, stride: usize, rgb: bool, data: &[u8]) -> Option<Self> {
        if stride < width * 4 {
            return None;
        }
        let mut p = Self::sized(width, height, data.len(), stride * (height - 1) + width * 4)?;
        let (w, h) = (p.width, p.height);
        let (red, blue) = if rgb { (0, 2) } else { (2, 0) };
        let (y, u, v) = p.planes_mut();
        for (two, ((yy, u), v)) in y
            .chunks_exact_mut(w * 2)
            .zip(u.chunks_exact_mut(w / 2))
            .zip(v.chunks_exact_mut(w / 2))
            .take(h / 2)
            .enumerate()
        {
            let line = |n: usize| &data[(two * 2 + n) * stride..][..w * 4];
            let (top, bottom) = (line(0), line(1));
            let (y0, y1) = yy.split_at_mut(w);
            for (to, from) in [(y0, top), (y1, bottom)] {
                for (to, px) in to.iter_mut().zip(from.chunks_exact(4)) {
                    let (r, g, b) = (i32::from(px[red]), i32::from(px[1]), i32::from(px[blue]));
                    *to = (((66 * r + 129 * g + 25 * b + 128) >> 8) + 16) as u8;
                }
            }
            for (((u, v), a), b) in u
                .iter_mut()
                .zip(v)
                .zip(top.chunks_exact(8))
                .zip(bottom.chunks_exact(8))
            {
                let sum =
                    |c: usize| i32::from(a[c]) + i32::from(a[c + 4]) + i32::from(b[c]) + i32::from(b[c + 4]);
                let (r, g, b) = (sum(red), sum(1), sum(blue));
                *u = (((-38 * r - 74 * g + 112 * b + 512) >> 10) + 128) as u8;
                *v = (((112 * r - 94 * g - 18 * b + 512) >> 10) + 128) as u8;
            }
        }
        Some(p)
    }

    /// An empty picture, if the source is large enough for its stated size.
    fn sized(width: usize, height: usize, have: usize, need: usize) -> Option<Self> {
        let fine = (16..=MAX_SIDE).contains(&width) && (16..=MAX_SIDE).contains(&height);
        (fine && have >= need).then(|| Self::new(width, height))
    }

    /// For the window.
    #[must_use]
    pub fn to_bgra(&self) -> Vec<u8> {
        let (w, half) = (self.width, self.width / 2);
        let (y, u, v) = self.planes();
        let mut out = vec![255; w * self.height * 4];
        for (row, line) in out.chunks_exact_mut(w * 4).enumerate() {
            let y = &y[row * w..][..w];
            let u = &u[row / 2 * half..][..half];
            let v = &v[row / 2 * half..][..half];
            for (((px, y), u), v) in line.chunks_exact_mut(8).zip(y.chunks_exact(2)).zip(u).zip(v) {
                let (u, v) = (i32::from(*u) - 128, i32::from(*v) - 128);
                let (red, green, blue) = (409 * v + 128, 128 - 100 * u - 208 * v, 516 * u + 128);
                for (px, y) in px.chunks_exact_mut(4).zip(y) {
                    let y = 298 * (i32::from(*y) - 16);
                    px[0] = ((y + blue) >> 8).clamp(0, 255) as u8;
                    px[1] = ((y + green) >> 8).clamp(0, 255) as u8;
                    px[2] = ((y + red) >> 8).clamp(0, 255) as u8;
                }
            }
        }
        out
    }

    /// The largest size with the same shape that fits; never larger than now.
    #[must_use]
    pub fn size_within(&self, width: usize, height: usize) -> (usize, usize) {
        let (w, h) = (self.width, self.height);
        if w <= width && h <= height {
            return (w, h);
        }
        if w * height > h * width {
            (side(width), side(h * width / w))
        } else {
            (side(w * height / h), side(height))
        }
    }

    #[must_use]
    pub fn scaled(self, width: usize, height: usize) -> Self {
        let mut out = Self::new(width, height);
        if (out.width, out.height) == (self.width, self.height) {
            return self;
        }
        let mut resizer = Resizer::new();
        let (sizes, targets) = ((self.width, self.height), (out.width, out.height));
        let from = self.planes();
        let to = out.planes_mut();
        for (from, to, half) in [(from.0, to.0, 1), (from.1, to.1, 2), (from.2, to.2, 2)] {
            let source = ImageRef::new(
                (sizes.0 / half) as u32,
                (sizes.1 / half) as u32,
                from,
                PixelType::U8,
            );
            let target = Image::from_slice_u8(
                (targets.0 / half) as u32,
                (targets.1 / half) as u32,
                to,
                PixelType::U8,
            );
            if let (Ok(source), Ok(mut target)) = (source, target) {
                // Fails only for sizes that do not match the planes, and these do.
                let _ = resizer.resize(&source, &mut target, None);
            }
        }
        out
    }

    /// Like a mirror, as people expect to see themselves.
    #[must_use]
    pub fn mirrored(&self) -> Self {
        let mut out = self.clone();
        let w = self.width;
        let (y, u, v) = out.planes_mut();
        y.chunks_exact_mut(w).for_each(<[u8]>::reverse);
        u.chunks_exact_mut(w / 2).for_each(<[u8]>::reverse);
        v.chunks_exact_mut(w / 2).for_each(<[u8]>::reverse);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn colours_survive() {
        for bgr in [
            [0u8, 0, 255],
            [0, 255, 0],
            [255, 0, 0],
            [255, 255, 255],
            [40, 90, 160],
        ] {
            let data = [bgr[0], bgr[1], bgr[2], 0].repeat(64 * 32);
            let p = I420::from_rgba(64, 32, 256, false, &data).map(|p| p.scaled(32, 16).to_bgra());
            let px = p.as_deref().and_then(|p| p.get(400..404)).unwrap_or_default();
            for (a, b) in bgr.iter().zip(px) {
                assert!(a.abs_diff(*b) < 5, "{bgr:?} became {px:?}");
            }
            assert_eq!(px.last(), Some(&255));
        }
    }

    #[test]
    fn camera_formats() {
        let yuyv = [100u8, 50, 100, 200].repeat(32 * 32);
        let nv12: Vec<u8> = [[100u8; 64 * 32].to_vec(), [50u8, 200].repeat(32 * 16)].concat();
        let a = I420::from_yuyv(64, 32, &yuyv);
        assert_eq!(a, I420::from_nv12(64, 32, &nv12));
        assert_eq!(a.as_ref().map(|p| p.planes().2[7]), Some(200));
        assert_eq!(I420::from_yuyv(64, 32, &yuyv[1..]), None);
        assert_eq!(I420::from_jpeg(&yuyv), None);
        assert_eq!(I420::from_rgba(64, 64, 256, false, &yuyv), None);
    }

    #[test]
    fn sizes() {
        let p = I420::new(1921, 1081);
        assert_eq!((p.width(), p.height()), (1920, 1080));
        assert_eq!(p.size_within(1280, 720), (1280, 720));
        assert_eq!(p.size_within(4000, 4000), (1920, 1080));
        assert_eq!(I420::new(1080, 1920).size_within(1280, 720), (404, 720));
        assert_eq!(I420::from_data(16, 16, vec![0; 383]), None);
    }
}
