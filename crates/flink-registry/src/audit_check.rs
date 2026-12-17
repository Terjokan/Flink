use akd::auditor::audit_verify;

use crate::epoch_root::root_hash;
use crate::{
    FlinkAkdConfig, RegistryError, RegistryKeys, decode_append_only_proof, decode_root_body,
};
use flink_types::pb;

/// Verifies an audit response: every root signed by the registry, epochs contiguous, and the
/// akd append-only proof valid across all of them. Returns `(epoch, hash, published_at)` per
/// root, ascending.
pub(crate) async fn verify_audit(
    keys: &RegistryKeys,
    audit: &pb::AuditResponse,
    now: u64,
) -> Result<Vec<(u64, [u8; 32], u64)>, RegistryError> {
    let mut chain = Vec::with_capacity(audit.roots.len());
    for r in &audit.roots {
        if !r.witnesses.is_empty() {
            return Err(RegistryError::Malformed);
        }
        let root = decode_root_body(keys, r, now)?;
        if let Some((prev, _, _)) = chain.last()
            && Some(root.epoch) != u64::checked_add(*prev, 1)
        {
            return Err(RegistryError::BadProof);
        }
        chain.push((root.epoch, root_hash(&root)?, root.published_at));
    }
    if chain.len() < 2 {
        return Err(RegistryError::BadProof);
    }
    let proof = decode_append_only_proof(&audit.append_only_proof)?;
    let hashes = chain.iter().map(|(_, h, _)| *h).collect();
    audit_verify::<FlinkAkdConfig>(hashes, proof)
        .await
        .map_err(|_| RegistryError::BadProof)?;
    Ok(chain)
}
