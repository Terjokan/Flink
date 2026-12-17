//! Preview check (spec section 7): only PNG, JPEG, WebP and GIF, at most 20 megapixels. The
//! size is read from the file header before the webview decodes anything, so a small file
//! that expands to a huge bitmap is refused.
pub const MAX_PREVIEW_PIXELS: u64 = 20_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageInfo {
    pub mime: &'static str,
    pub width: u32,
    pub height: u32,
}

fn be16(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from(u16::from_be_bytes(
        b.get(at..at.checked_add(2)?)?.try_into().ok()?,
    )))
}

fn le16(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from(u16::from_le_bytes(
        b.get(at..at.checked_add(2)?)?.try_into().ok()?,
    )))
}

fn be32(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(
        b.get(at..at.checked_add(4)?)?.try_into().ok()?,
    ))
}

fn le24(b: &[u8], at: usize) -> Option<u32> {
    let s = b.get(at..at.checked_add(3)?)?;
    Some(u32::from(*s.first()?) | u32::from(*s.get(1)?) << 8 | u32::from(*s.get(2)?) << 16)
}

fn png(b: &[u8]) -> Option<ImageInfo> {
    if !b.starts_with(b"\x89PNG\r\n\x1a\n") || b.get(12..16)? != b"IHDR" {
        return None;
    }
    Some(ImageInfo {
        mime: "image/png",
        width: be32(b, 16)?,
        height: be32(b, 20)?,
    })
}

fn gif(b: &[u8]) -> Option<ImageInfo> {
    if !(b.starts_with(b"GIF87a") || b.starts_with(b"GIF89a")) {
        return None;
    }
    Some(ImageInfo {
        mime: "image/gif",
        width: le16(b, 6)?,
        height: le16(b, 8)?,
    })
}

fn webp(b: &[u8]) -> Option<ImageInfo> {
    if b.get(0..4)? != b"RIFF" || b.get(8..12)? != b"WEBP" {
        return None;
    }
    let (width, height) = match b.get(12..16)? {
        b"VP8 " => (le16(b, 26)? & 0x3fff, le16(b, 28)? & 0x3fff),
        b"VP8L" => {
            let bits = u32::from_le_bytes(b.get(21..25)?.try_into().ok()?);
            ((bits & 0x3fff) + 1, ((bits >> 14) & 0x3fff) + 1)
        }
        b"VP8X" => (le24(b, 24)? + 1, le24(b, 27)? + 1),
        _ => return None,
    };
    Some(ImageInfo {
        mime: "image/webp",
        width,
        height,
    })
}

/// JPEG: walks the segments to the first start-of-frame marker.
fn jpeg(b: &[u8]) -> Option<ImageInfo> {
    if !b.starts_with(&[0xFF, 0xD8]) {
        return None;
    }
    let mut at = 2usize;
    loop {
        if *b.get(at)? != 0xFF {
            return None;
        }
        let marker = *b.get(at.checked_add(1)?)?;
        if marker == 0xFF {
            at = at.checked_add(1)?;
            continue;
        }
        let len = usize::try_from(be16(b, at.checked_add(2)?)?).ok()?;
        let is_sof = matches!(marker, 0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF);
        if is_sof {
            return Some(ImageInfo {
                mime: "image/jpeg",
                height: be16(b, at.checked_add(5)?)?,
                width: be16(b, at.checked_add(7)?)?,
            });
        }
        if len < 2 {
            return None;
        }
        at = at.checked_add(2)?.checked_add(len)?;
    }
}

/// The type and size of a previewable image, or None (unknown type, damaged header, or more
/// than 20 megapixels).
pub fn image_info(bytes: &[u8]) -> Option<ImageInfo> {
    let info = png(bytes)
        .or_else(|| gif(bytes))
        .or_else(|| webp(bytes))
        .or_else(|| jpeg(bytes))?;
    let pixels = u64::from(info.width).checked_mul(u64::from(info.height))?;
    (info.width > 0 && info.height > 0 && pixels <= MAX_PREVIEW_PIXELS).then_some(info)
}
