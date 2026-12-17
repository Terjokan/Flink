use argon2::{Algorithm, Argon2, Params, Version};
use zeroize::Zeroizing;

use crate::{CryptoError, SecretBytes};

/// Argon2id parameters from spec section 5: at least 64 MiB, 3 passes, 1 lane.
pub const ARGON2_MEMORY_KIB: u32 = 64 * 1024;
pub const ARGON2_PASSES: u32 = 3;
pub const ARGON2_LANES: u32 = 1;

/// Derives a 32-byte key from a passphrase and a 16-byte random salt with Argon2id.
pub fn derive_password_key(
    passphrase: &[u8],
    salt: &[u8; 16],
) -> Result<SecretBytes<32>, CryptoError> {
    let params = Params::new(ARGON2_MEMORY_KIB, ARGON2_PASSES, ARGON2_LANES, Some(32))
        .map_err(|_| CryptoError)?;
    let argon = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let mut out = Zeroizing::new([0u8; 32]);
    argon
        .hash_password_into(passphrase, salt, out.as_mut())
        .map_err(|_| CryptoError)?;
    Ok(SecretBytes::new(*out))
}
