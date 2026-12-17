use ed25519_dalek::{Signer as _, SigningKey};
use flink_types::pb;
use libcrux_ml_dsa::ml_dsa_65::{self, MLDSA65SigningKey};
use zeroize::{Zeroize, Zeroizing};

use crate::hybrid_verifying_key::ed25519_message;
use crate::{Context, CryptoError, HybridVerifyingKey, SecretBytes, hkdf_sha256_32, random_array};

/// Ed25519 AND ML-DSA-65 signing key, derived from a 32-byte seed with HKDF-SHA-256.
/// ML-DSA key generation uses the derived 32 bytes as the FIPS 204 seed (xi).
pub struct HybridSigningKey {
    ed: SigningKey,
    ml: MLDSA65SigningKey,
    public: HybridVerifyingKey,
}

impl HybridSigningKey {
    /// Account key from the account seed (recovery code).
    pub fn account_from_seed(seed: &SecretBytes<32>) -> Result<Self, CryptoError> {
        Self::from_seed(seed, Context::AccountEd25519Seed, Context::AccountMlDsaSeed)
    }

    /// Device key from a device seed.
    pub fn device_from_seed(seed: &SecretBytes<32>) -> Result<Self, CryptoError> {
        Self::from_seed(seed, Context::DeviceEd25519Seed, Context::DeviceMlDsaSeed)
    }

    /// Mailbox owner key (authorises fetch, delete and token updates at holders).
    pub fn mailbox_owner_from_seed(seed: &SecretBytes<32>) -> Result<Self, CryptoError> {
        Self::from_seed(
            seed,
            Context::MailboxOwnerEd25519Seed,
            Context::MailboxOwnerMlDsaSeed,
        )
    }

    /// Registry epoch-root signing key (registry operator's seed).
    pub fn registry_from_seed(seed: &SecretBytes<32>) -> Result<Self, CryptoError> {
        Self::from_seed(
            seed,
            Context::RegistryEd25519Seed,
            Context::RegistryMlDsaSeed,
        )
    }

    /// Witness co-signing key (witness operator's seed).
    pub fn witness_from_seed(seed: &SecretBytes<32>) -> Result<Self, CryptoError> {
        Self::from_seed(seed, Context::WitnessEd25519Seed, Context::WitnessMlDsaSeed)
    }

    /// Release master key (one of the nine; key ceremony, docs/KEY_HOLDER_GUIDE.md). Signs
    /// only manifests and master-set rotations (flink-update enforces that).
    pub fn master_from_seed(seed: &SecretBytes<32>) -> Result<Self, CryptoError> {
        Self::from_seed(seed, Context::MasterEd25519Seed, Context::MasterMlDsaSeed)
    }

    fn from_seed(
        seed: &SecretBytes<32>,
        ed_ctx: Context,
        ml_ctx: Context,
    ) -> Result<Self, CryptoError> {
        let ed_seed = hkdf_sha256_32(seed.expose_secret(), ed_ctx, &[])?;
        let ml_seed = hkdf_sha256_32(seed.expose_secret(), ml_ctx, &[])?;
        let ed = SigningKey::from_bytes(ed_seed.expose_secret());
        let mut pair = ml_dsa_65::generate_key_pair(*ml_seed.expose_secret());
        let ml = pair.signing_key.clone();
        pair.signing_key.as_mut_slice().zeroize();
        let public = HybridVerifyingKey::from_parts(ed.verifying_key(), pair.verification_key);
        Ok(Self { ed, ml, public })
    }

    pub fn verifying_key(&self) -> &HybridVerifyingKey {
        &self.public
    }

    /// Hedged ML-DSA signing with fresh OS randomness (FIPS 204), deterministic Ed25519.
    pub fn sign(&self, context: Context, msg: &[u8]) -> Result<pb::HybridSignature, CryptoError> {
        let ed_sig = self.ed.sign(&ed25519_message(context, msg));
        let randomness = Zeroizing::new(random_array::<32>()?);
        let ml_sig = ml_dsa_65::sign(&self.ml, msg, context.as_bytes(), *randomness)
            .map_err(|_| CryptoError)?;
        Ok(pb::HybridSignature {
            ed25519: ed_sig.to_bytes().to_vec(),
            ml_dsa_65: ml_sig.as_slice().to_vec(),
        })
    }
}

impl Drop for HybridSigningKey {
    fn drop(&mut self) {
        // libcrux keys do not zeroize themselves; ed25519-dalek does (feature "zeroize").
        self.ml.as_mut_slice().zeroize();
    }
}

impl std::fmt::Debug for HybridSigningKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HybridSigningKey([redacted])")
    }
}
