use flink_types::{TypeTag, VersionPolicy, encode_canonical, pb};

use crate::{Context, CryptoError, HybridSigningKey, HybridVerifyingKey};

fn context_for(tag: TypeTag) -> Context {
    match tag {
        TypeTag::DeviceCertificate => Context::DeviceCertificate,
        TypeTag::DeviceRevocation => Context::DeviceRevocation,
        TypeTag::MailboxAuth => Context::MailboxAuth,
        TypeTag::NameClaim => Context::NameClaim,
        TypeTag::GroupState => Context::GroupState,
        TypeTag::EpochRoot => Context::EpochRoot,
        TypeTag::PrekeyBundle => Context::PrekeyBundle,
        TypeTag::Handshake => Context::Handshake,
        TypeTag::WitnessEpochRoot => Context::WitnessEpochRoot,
        TypeTag::DeviceList => Context::DeviceList,
    }
}

/// Canonical bytes that are signed: `SignedPayload` with context, type tag, version, expiry,
/// epoch and the body.
fn signed_bytes(
    tag: TypeTag,
    protocol_version: u32,
    not_after: u64,
    epoch: u64,
    body: &[u8],
) -> Vec<u8> {
    encode_canonical(&pb::SignedPayload {
        context: context_for(tag).as_str().to_owned(),
        type_tag: tag.as_u32(),
        protocol_version,
        not_after,
        epoch,
        body: body.to_vec(),
    })
}

/// Signs `body` (canonical bytes of the inner message). `not_after` 0 means no expiry.
pub fn sign_object(
    key: &HybridSigningKey,
    tag: TypeTag,
    protocol_version: u16,
    body: Vec<u8>,
    not_after: u64,
    epoch: u64,
) -> Result<pb::SignedObject, CryptoError> {
    let version = u32::from(protocol_version);
    let msg = signed_bytes(tag, version, not_after, epoch, &body);
    let signature = key.sign(context_for(tag), &msg)?;
    Ok(pb::SignedObject {
        type_tag: tag.as_u32(),
        protocol_version: version,
        not_after,
        epoch,
        body,
        signature: Some(signature),
    })
}

/// Verifies a signed object and returns its body. The body must not be parsed before this
/// returns Ok. Checks type tag, protocol version, both signatures and expiry.
pub fn verify_object<'a>(
    key: &HybridVerifyingKey,
    expected: TypeTag,
    obj: &'a pb::SignedObject,
    policy: &VersionPolicy,
    now_unix: u64,
) -> Result<&'a [u8], CryptoError> {
    if obj.type_tag != expected.as_u32() {
        return Err(CryptoError);
    }
    let version = u16::try_from(obj.protocol_version).map_err(|_| CryptoError)?;
    if !policy.accepts(version, now_unix) {
        return Err(CryptoError);
    }
    let sig = obj.signature.as_ref().ok_or(CryptoError)?;
    let msg = signed_bytes(
        expected,
        obj.protocol_version,
        obj.not_after,
        obj.epoch,
        &obj.body,
    );
    key.verify(context_for(expected), &msg, sig)?;
    if obj.not_after != 0 && now_unix > obj.not_after {
        return Err(CryptoError);
    }
    Ok(&obj.body)
}
