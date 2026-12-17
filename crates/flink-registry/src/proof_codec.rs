use akd::proto::specs::types;
use akd::{AppendOnlyProof, LookupProof, MembershipProof, NodeLabel};
use flink_types::limits::MAX_PROOF;
use protobuf::Message;

use crate::RegistryError;

/// akd's own protobuf encoding of a lookup proof.
pub fn encode_lookup_proof(p: &LookupProof) -> Result<Vec<u8>, RegistryError> {
    types::LookupProof::from(p)
        .write_to_bytes()
        .map_err(|_| RegistryError::Internal)
}

/// Parses an untrusted lookup proof (size-limited before parsing).
pub fn decode_lookup_proof(bytes: &[u8]) -> Result<LookupProof, RegistryError> {
    if bytes.len() > MAX_PROOF {
        return Err(RegistryError::Malformed);
    }
    let p = types::LookupProof::parse_from_bytes(bytes).map_err(|_| RegistryError::Malformed)?;
    let proof = LookupProof::try_from(&p).map_err(|_| RegistryError::Malformed)?;
    let memberships = [
        &proof.existence_proof,
        &proof.marker_proof,
        &proof.freshness_proof.longest_prefix_membership_proof,
    ];
    if !memberships.iter().all(|m| has_canonical_root_label(m)) {
        return Err(RegistryError::Malformed);
    }
    Ok(proof)
}

/// akd's membership check never reads the label of the topmost sibling proof (the root's
/// label), so a proof with any value there verifies the same statement. Flink accepts only the
/// root label there, so a proof has one encoding (D-037).
fn has_canonical_root_label(m: &MembershipProof) -> bool {
    m.sibling_proofs
        .first()
        .is_none_or(|s| s.label == NodeLabel::root())
}

pub fn encode_append_only_proof(p: &AppendOnlyProof) -> Result<Vec<u8>, RegistryError> {
    types::AppendOnlyProof::from(p)
        .write_to_bytes()
        .map_err(|_| RegistryError::Internal)
}

/// Parses an untrusted append-only proof (size-limited before parsing).
pub fn decode_append_only_proof(bytes: &[u8]) -> Result<AppendOnlyProof, RegistryError> {
    if bytes.len() > MAX_PROOF {
        return Err(RegistryError::Malformed);
    }
    let p =
        types::AppendOnlyProof::parse_from_bytes(bytes).map_err(|_| RegistryError::Malformed)?;
    AppendOnlyProof::try_from(&p).map_err(|_| RegistryError::Malformed)
}
