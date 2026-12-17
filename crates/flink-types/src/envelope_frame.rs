use crate::WireError;

/// Envelope size buckets from spec section 4. A frame is always exactly one bucket long.
pub const ENVELOPE_BUCKETS: [usize; 5] = [256, 1024, 4096, 16_384, 65_536];

const LEN_PREFIX: usize = 4;

/// Pads an encoded envelope into the smallest bucket: 4-byte big-endian length, data, zeros.
pub fn pad_frame(inner: &[u8]) -> Result<Vec<u8>, WireError> {
    let needed = inner
        .len()
        .checked_add(LEN_PREFIX)
        .ok_or(WireError::TooLarge)?;
    let bucket = ENVELOPE_BUCKETS
        .iter()
        .copied()
        .find(|b| *b >= needed)
        .ok_or(WireError::TooLarge)?;
    let len = u32::try_from(inner.len()).map_err(|_| WireError::TooLarge)?;
    let mut frame = Vec::with_capacity(bucket);
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(inner);
    frame.resize(bucket, 0);
    Ok(frame)
}

/// Reverses [`pad_frame`]. Refuses frames that are not exactly a bucket long or whose
/// padding is not all zeros.
pub fn unpad_frame(frame: &[u8]) -> Result<&[u8], WireError> {
    if !ENVELOPE_BUCKETS.contains(&frame.len()) {
        return Err(WireError::Padding);
    }
    let (prefix, rest) = frame
        .split_at_checked(LEN_PREFIX)
        .ok_or(WireError::Padding)?;
    let prefix: [u8; LEN_PREFIX] = prefix.try_into().map_err(|_| WireError::Padding)?;
    let len = usize::try_from(u32::from_be_bytes(prefix)).map_err(|_| WireError::Padding)?;
    let (data, padding) = rest.split_at_checked(len).ok_or(WireError::Padding)?;
    if padding.iter().any(|b| *b != 0) {
        return Err(WireError::Padding);
    }
    Ok(data)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn picks_smallest_bucket() {
        assert_eq!(pad_frame(&[]).unwrap().len(), 256);
        assert_eq!(pad_frame(&[1; 252]).unwrap().len(), 256);
        assert_eq!(pad_frame(&[1; 253]).unwrap().len(), 1024);
        assert_eq!(pad_frame(&vec![1; 65_532]).unwrap().len(), 65_536);
        assert_eq!(pad_frame(&vec![1; 65_533]), Err(WireError::TooLarge));
    }

    #[test]
    fn rejects_bad_frames() {
        let mut f = pad_frame(b"hello").unwrap();
        f[200] = 1;
        assert_eq!(unpad_frame(&f), Err(WireError::Padding));
        assert_eq!(unpad_frame(&[0; 255]), Err(WireError::Padding));
        let mut f = pad_frame(b"hello").unwrap();
        f[0..4].copy_from_slice(&300u32.to_be_bytes());
        assert_eq!(unpad_frame(&f), Err(WireError::Padding));
    }

    proptest! {
        #[test]
        fn round_trip(data in proptest::collection::vec(any::<u8>(), 0..70_000)) {
            match pad_frame(&data) {
                Ok(frame) => {
                    prop_assert!(ENVELOPE_BUCKETS.contains(&frame.len()));
                    prop_assert_eq!(unpad_frame(&frame).unwrap(), &data[..]);
                }
                Err(e) => {
                    prop_assert_eq!(e, WireError::TooLarge);
                    prop_assert!(data.len() > 65_532);
                }
            }
        }

        #[test]
        fn unpad_never_panics(data in proptest::collection::vec(any::<u8>(), 0..5000)) {
            let _ = unpad_frame(&data);
        }
    }
}
