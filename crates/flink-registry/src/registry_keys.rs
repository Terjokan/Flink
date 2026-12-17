use flink_crypto::HybridVerifyingKey;
use flink_types::{PROTOCOL_VERSION, VersionPolicy, pb};

use crate::RegistryError;

/// What a client pins for the registry: the registry signing key, its akd VRF key, the witness
/// keys and how many witness co-signatures an epoch root needs. Comes from the signed manifest.
#[derive(Clone)]
pub struct RegistryKeys {
    pub registry: HybridVerifyingKey,
    pub vrf_public: [u8; 32],
    pub witnesses: Vec<HybridVerifyingKey>,
    pub threshold: usize,
    pub policy: VersionPolicy,
}

impl RegistryKeys {
    pub fn new(
        registry: HybridVerifyingKey,
        vrf_public: [u8; 32],
        witnesses: Vec<HybridVerifyingKey>,
        threshold: usize,
    ) -> Self {
        Self {
            registry,
            vrf_public,
            witnesses,
            threshold,
            policy: VersionPolicy::new(PROTOCOL_VERSION),
        }
    }

    /// Keys from a verified manifest. A manifest without registry keys means: no registry.
    pub fn from_manifest(m: &pb::Manifest) -> Result<Self, RegistryError> {
        let registry = HybridVerifyingKey::try_from_proto(
            m.registry_key.as_ref().ok_or(RegistryError::Malformed)?,
        )
        .map_err(|_| RegistryError::Malformed)?;
        let vrf_public = <[u8; 32]>::try_from(m.registry_vrf_key.as_slice())
            .map_err(|_| RegistryError::Malformed)?;
        let witnesses = m
            .witness_keys
            .iter()
            .map(HybridVerifyingKey::try_from_proto)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| RegistryError::Malformed)?;
        let threshold =
            usize::try_from(m.witness_threshold).map_err(|_| RegistryError::Malformed)?;
        if threshold > witnesses.len() {
            return Err(RegistryError::Malformed);
        }
        Ok(Self::new(registry, vrf_public, witnesses, threshold))
    }
}
