use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::{Context, CryptoError, SecretBytes};

/// HKDF-SHA-256. info = context string, then 0x00, then `extra_info`.
pub fn hkdf_sha256(
    ikm: &[u8],
    salt: Option<&[u8]>,
    context: Context,
    extra_info: &[u8],
    out: &mut [u8],
) -> Result<(), CryptoError> {
    let hk = Hkdf::<Sha256>::new(salt, ikm);
    let mut info = Zeroizing::new(Vec::with_capacity(
        context.as_bytes().len() + 1 + extra_info.len(),
    ));
    info.extend_from_slice(context.as_bytes());
    info.push(0);
    info.extend_from_slice(extra_info);
    hk.expand(&info, out).map_err(|_| CryptoError)
}

/// HKDF-SHA-256 to a 32-byte secret.
pub fn hkdf_sha256_32(
    ikm: &[u8],
    context: Context,
    extra_info: &[u8],
) -> Result<SecretBytes<32>, CryptoError> {
    let mut out = Zeroizing::new([0u8; 32]);
    hkdf_sha256(ikm, None, context, extra_info, out.as_mut())?;
    Ok(SecretBytes::new(*out))
}
