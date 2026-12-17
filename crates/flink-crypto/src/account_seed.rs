use crate::{CryptoError, HybridSigningKey, SecretBytes, random_array};

/// The 32 random bytes everything about an account derives from. Shown once as recovery code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountSeed(SecretBytes<32>);

impl AccountSeed {
    pub fn create() -> Result<Self, CryptoError> {
        Ok(Self(SecretBytes::new(random_array()?)))
    }

    pub fn from_secret(secret: SecretBytes<32>) -> Self {
        Self(secret)
    }

    pub fn secret(&self) -> &SecretBytes<32> {
        &self.0
    }

    pub fn account_key(&self) -> Result<HybridSigningKey, CryptoError> {
        HybridSigningKey::account_from_seed(&self.0)
    }
}
