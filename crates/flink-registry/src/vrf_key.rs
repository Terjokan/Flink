use std::sync::Arc;

use akd::ecvrf::{VRFKeyStorage, VrfError};
use flink_crypto::{Context, SecretBytes, hkdf_sha256_32};

/// The registry's akd VRF private key (Ed25519 secret bytes), derived from the operator seed.
#[derive(Clone)]
pub struct RegistryVrfKey {
    secret: Arc<SecretBytes<32>>,
}

impl RegistryVrfKey {
    pub fn from_seed(seed: &SecretBytes<32>) -> Result<Self, flink_crypto::CryptoError> {
        let secret = hkdf_sha256_32(seed.expose_secret(), Context::RegistryVrfSeed, &[])?;
        Ok(Self {
            secret: Arc::new(secret),
        })
    }
}

#[async_trait::async_trait]
impl VRFKeyStorage for RegistryVrfKey {
    async fn retrieve(&self) -> Result<Vec<u8>, VrfError> {
        //ACHTUNG: akd copies the key into a plain Vec; it is zeroized only inside akd's own key type.
        Ok(self.secret.expose_secret().to_vec())
    }
}
