use prost::Message;

use crate::{Validate, WireError};

/// Decodes untrusted bytes: checks the size limit first, then decodes, then validates
/// field sizes and counts.
pub fn decode_limited<T: Message + Default + Validate>(bytes: &[u8]) -> Result<T, WireError> {
    if bytes.len() > T::MAX_ENCODED {
        return Err(WireError::TooLarge);
    }
    let msg = T::decode(bytes).map_err(|_| WireError::Malformed)?;
    msg.validate()?;
    Ok(msg)
}

/// Like [`decode_limited`], and also refuses any encoding that is not the canonical one
/// (unknown fields, default values written out, wrong field order, non-minimal varints).
/// Used for everything that is signed.
pub fn decode_canonical<T: Message + Default + Validate>(bytes: &[u8]) -> Result<T, WireError> {
    let msg: T = decode_limited(bytes)?;
    if msg.encode_to_vec() != bytes {
        return Err(WireError::NonCanonical);
    }
    Ok(msg)
}

/// Canonical encoding: prost writes fields in field-number order, skips defaults and our
/// schemas contain no maps, so encoding is deterministic.
pub fn encode_canonical<T: Message>(msg: &T) -> Vec<u8> {
    msg.encode_to_vec()
}
