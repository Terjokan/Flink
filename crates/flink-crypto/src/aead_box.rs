use chacha20poly1305::XChaCha20Poly1305;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};

use crate::{CryptoError, SecretBytes, random_array};

const NONCE_LEN: usize = 24;

/// XChaCha20-Poly1305 with a random 24-byte nonce prepended. Used for local storage records.
pub fn seal_box(
    key: &SecretBytes<32>,
    aad: &[u8],
    plaintext: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    let cipher = XChaCha20Poly1305::new(key.expose_secret().into());
    let nonce: [u8; NONCE_LEN] = random_array()?;
    let ct = cipher
        .encrypt(
            (&nonce).into(),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| CryptoError)?;
    let mut out = Vec::with_capacity(NONCE_LEN + ct.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ct);
    Ok(out)
}

pub fn open_box(key: &SecretBytes<32>, aad: &[u8], sealed: &[u8]) -> Result<Vec<u8>, CryptoError> {
    let (nonce, ct) = sealed.split_at_checked(NONCE_LEN).ok_or(CryptoError)?;
    let nonce: &[u8; NONCE_LEN] = nonce.try_into().map_err(|_| CryptoError)?;
    let cipher = XChaCha20Poly1305::new(key.expose_secret().into());
    cipher
        .decrypt(nonce.into(), Payload { msg: ct, aad })
        .map_err(|_| CryptoError)
}
