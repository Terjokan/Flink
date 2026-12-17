use std::collections::BTreeSet;

use flink_crypto::{HybridSigningKey, sign_object, verify_object};
use flink_types::{PROTOCOL_VERSION, TypeTag, decode_canonical, encode_canonical, pb};

use crate::{RegistryError, RegistryKeys};

/// Registry side: signs an epoch root.
pub fn sign_root(
    key: &HybridSigningKey,
    root: &pb::EpochRoot,
) -> Result<pb::SignedEpochRoot, RegistryError> {
    let obj = sign_object(
        key,
        TypeTag::EpochRoot,
        PROTOCOL_VERSION,
        encode_canonical(root),
        0,
        root.epoch,
    )
    .map_err(|_| RegistryError::Internal)?;
    Ok(pb::SignedEpochRoot {
        root: Some(obj),
        witnesses: Vec::new(),
    })
}

/// The object a witness signs: the registry's root body under the witness type tag.
pub(crate) fn witness_object(
    root: &pb::SignedObject,
    signature: Option<pb::HybridSignature>,
) -> pb::SignedObject {
    pb::SignedObject {
        type_tag: TypeTag::WitnessEpochRoot.as_u32(),
        protocol_version: root.protocol_version,
        not_after: 0,
        epoch: root.epoch,
        body: root.body.clone(),
        signature,
    }
}

/// Checks the registry signature, then parses the root. No witness check.
pub fn decode_root_body(
    keys: &RegistryKeys,
    root: &pb::SignedEpochRoot,
    now: u64,
) -> Result<pb::EpochRoot, RegistryError> {
    let obj = root.root.as_ref().ok_or(RegistryError::Malformed)?;
    let body = verify_object(&keys.registry, TypeTag::EpochRoot, obj, &keys.policy, now)
        .map_err(|_| RegistryError::BadProof)?;
    let parsed: pb::EpochRoot = decode_canonical(body).map_err(|_| RegistryError::Malformed)?;
    if parsed.epoch != obj.epoch {
        return Err(RegistryError::BadProof);
    }
    Ok(parsed)
}

/// Registry signature plus at least `threshold` valid signatures of distinct pinned witnesses.
pub fn verify_root(
    keys: &RegistryKeys,
    root: &pb::SignedEpochRoot,
    now: u64,
) -> Result<pb::EpochRoot, RegistryError> {
    let parsed = decode_root_body(keys, root, now)?;
    let obj = root.root.as_ref().ok_or(RegistryError::Malformed)?;
    let mut valid = BTreeSet::new();
    for w in &root.witnesses {
        let Ok(index) = usize::try_from(w.witness_index) else {
            continue;
        };
        let Some(key) = keys.witnesses.get(index) else {
            continue;
        };
        let candidate = witness_object(obj, w.signature.clone());
        if verify_object(
            key,
            TypeTag::WitnessEpochRoot,
            &candidate,
            &keys.policy,
            now,
        )
        .is_ok()
        {
            valid.insert(index);
        }
    }
    if valid.len() < keys.threshold {
        return Err(RegistryError::NotWitnessed);
    }
    Ok(parsed)
}

/// The root hash as an akd digest.
pub(crate) fn root_hash(root: &pb::EpochRoot) -> Result<[u8; 32], RegistryError> {
    <[u8; 32]>::try_from(root.root_hash.as_slice()).map_err(|_| RegistryError::Malformed)
}
