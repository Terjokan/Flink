use flink_crypto::{
    Context, HybridSigningKey, HybridVerifyingKey, pow_solve, pow_valid, sign_object, verify_object,
};
use flink_types::{
    PROTOCOL_VERSION, TypeTag, VersionPolicy, decode_canonical, encode_canonical, pb,
};

use crate::{RegistryError, claim_pow_subject, is_valid_name};

/// Client side: a signed claim for `name` with proof of work.
pub fn create_claim_request(
    account: &HybridSigningKey,
    name: &str,
    now: u64,
    pow_bits: u32,
) -> Result<pb::ClaimRequest, RegistryError> {
    if !is_valid_name(name) {
        return Err(RegistryError::Malformed);
    }
    let key = account.verifying_key();
    let subject = claim_pow_subject(name, &key.account_id(), now);
    let claim = pb::NameClaim {
        name: name.to_owned(),
        account_key: Some(key.to_proto().clone()),
        claimed_at: now,
        pow_nonce: pow_solve(Context::NamePow, &subject, pow_bits),
    };
    let obj = sign_object(
        account,
        TypeTag::NameClaim,
        PROTOCOL_VERSION,
        encode_canonical(&claim),
        0,
        0,
    )
    .map_err(|_| RegistryError::Internal)?;
    Ok(pb::ClaimRequest {
        account_key: Some(key.to_proto().clone()),
        claim: Some(obj),
    })
}

/// Checks a claim: signature by `account_key` first, then name rules, key binding and proof of
/// work. Returns the verified key and claim.
pub fn verify_claim(
    account_key: &pb::HybridPublicKey,
    claim: &pb::SignedObject,
    pow_bits: u32,
    policy: &VersionPolicy,
    now: u64,
) -> Result<(HybridVerifyingKey, pb::NameClaim), RegistryError> {
    let key =
        HybridVerifyingKey::try_from_proto(account_key).map_err(|_| RegistryError::Malformed)?;
    let body = verify_object(&key, TypeTag::NameClaim, claim, policy, now)
        .map_err(|_| RegistryError::BadProof)?;
    let parsed: pb::NameClaim = decode_canonical(body).map_err(|_| RegistryError::Malformed)?;
    if parsed.account_key.as_ref() != Some(account_key) || !is_valid_name(&parsed.name) {
        return Err(RegistryError::BadProof);
    }
    let subject = claim_pow_subject(&parsed.name, &key.account_id(), parsed.claimed_at);
    if !pow_valid(Context::NamePow, &subject, &parsed.pow_nonce, pow_bits) {
        return Err(RegistryError::Refused(crate::RegistryStatus::ProofOfWork));
    }
    Ok((key, parsed))
}
