use rand_core::{OsRng, TryRngCore, UnwrapErr};

use crate::CryptoError;

/// Operating-system RNG in the form libsignal expects (rand 0.9 traits).
pub fn create_rng() -> UnwrapErr<OsRng> {
    OsRng.unwrap_err()
}

/// Fresh random bytes from the operating system.
pub fn random_array<const N: usize>() -> Result<[u8; N], CryptoError> {
    let mut out = [0u8; N];
    getrandom::fill(&mut out).map_err(|_| CryptoError)?;
    Ok(out)
}
