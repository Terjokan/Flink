use data_encoding::BASE32_NOPAD;
use zeroize::Zeroizing;

use crate::{AccountSeed, Context, CryptoError, SecretBytes, blake3_hash, ct_eq};

const CHECKSUM_LEN: usize = 2;
const GROUP: usize = 5;

/// Recovery code: base32 of seed plus a 2-byte checksum, in groups of five characters.
/// It restores the identity, not the message history.
pub fn encode_recovery_code(seed: &AccountSeed) -> Zeroizing<String> {
    let secret = seed.secret().expose_secret();
    let mut raw = Zeroizing::new(Vec::with_capacity(secret.len() + CHECKSUM_LEN));
    raw.extend_from_slice(secret);
    let sum = blake3_hash(Context::RecoveryChecksum, secret);
    raw.extend_from_slice(sum.get(..CHECKSUM_LEN).unwrap_or(&[]));
    let encoded = Zeroizing::new(BASE32_NOPAD.encode(&raw));
    let mut out = Zeroizing::new(String::with_capacity(encoded.len() + encoded.len() / GROUP));
    for (i, ch) in encoded.chars().enumerate() {
        if i > 0 && i % GROUP == 0 {
            out.push(' ');
        }
        out.push(ch);
    }
    out
}

/// Parses a recovery code typed by a person: spaces and dashes are ignored, case too.
pub fn decode_recovery_code(code: &str) -> Result<AccountSeed, CryptoError> {
    let cleaned: Zeroizing<String> = Zeroizing::new(
        code.chars()
            .filter(|c| !c.is_whitespace() && *c != '-')
            .map(|c| c.to_ascii_uppercase())
            .collect(),
    );
    if cleaned.len() > 64 {
        return Err(CryptoError);
    }
    let raw = Zeroizing::new(
        BASE32_NOPAD
            .decode(cleaned.as_bytes())
            .map_err(|_| CryptoError)?,
    );
    if raw.len() != 32 + CHECKSUM_LEN {
        return Err(CryptoError);
    }
    let (secret, sum) = raw.split_at(32);
    let expected = blake3_hash(Context::RecoveryChecksum, secret);
    if !ct_eq(sum, expected.get(..CHECKSUM_LEN).unwrap_or(&[])) {
        return Err(CryptoError);
    }
    let secret = SecretBytes::try_from_slice(secret).ok_or(CryptoError)?;
    Ok(AccountSeed::from_secret(secret))
}
