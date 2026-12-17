use std::fmt;

use subtle::ConstantTimeEq;
use zeroize::{Zeroize, ZeroizeOnDrop};

/// Fixed-size secret. Zeroized on drop, never printed, compared in constant time.
/// Replaces the `secrecy` crate (docs/DECISIONS.md D-004).
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct SecretBytes<const N: usize>([u8; N]);

impl<const N: usize> SecretBytes<N> {
    pub fn new(bytes: [u8; N]) -> Self {
        Self(bytes)
    }

    /// Copies from a slice of the right length. The caller zeroizes the source if needed.
    pub fn try_from_slice(bytes: &[u8]) -> Option<Self> {
        let arr: [u8; N] = bytes.try_into().ok()?;
        Some(Self(arr))
    }

    /// Explicit access; grep for `expose_secret` to find every place a secret leaves its box.
    pub fn expose_secret(&self) -> &[u8; N] {
        &self.0
    }
}

impl<const N: usize> PartialEq for SecretBytes<N> {
    fn eq(&self, other: &Self) -> bool {
        self.0.ct_eq(&other.0).into()
    }
}

impl<const N: usize> Eq for SecretBytes<N> {}

impl<const N: usize> fmt::Debug for SecretBytes<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SecretBytes<{N}>([redacted])")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_never_shows_content() {
        let s = SecretBytes::new([0xAB; 32]);
        let out = format!("{s:?}");
        assert!(!out.to_lowercase().contains("ab"), "{out}");
        assert!(out.contains("redacted"));
    }

    #[test]
    fn zeroize_clears() {
        let mut s = SecretBytes::new([7u8; 32]);
        s.zeroize();
        assert_eq!(s.expose_secret(), &[0u8; 32]);
    }
}
