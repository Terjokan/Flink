use flink_types::{TypeTag, VersionPolicy, decode_canonical, pb};
use libsignal_protocol::{
    DeviceId, IdentityKey, KyberPreKeyId, PreKeyBundle, PreKeyId, PublicKey, SignedPreKeyId, kem,
};

use crate::{CryptoError, HybridVerifyingKey, ct_eq, verify_object};

/// A verified prekey bundle, ready for libsignal's PQXDH.
pub struct PrekeyBundleInfo {
    pub certificate: pb::DeviceCertificate,
    pub bundle: PreKeyBundle,
}

/// Verifies, in order: the device certificate against the expected account key, then the
/// bundle against the device key from that certificate. Only then is anything parsed further.
pub fn verify_prekey_bundle(
    published: &pb::PublishedPrekeys,
    account: &HybridVerifyingKey,
    policy: &VersionPolicy,
    now_unix: u64,
) -> Result<PrekeyBundleInfo, CryptoError> {
    let cert_obj = published.device.as_ref().ok_or(CryptoError)?;
    let cert_body = verify_object(
        account,
        TypeTag::DeviceCertificate,
        cert_obj,
        policy,
        now_unix,
    )?;
    let certificate: pb::DeviceCertificate =
        decode_canonical(cert_body).map_err(|_| CryptoError)?;
    let cert_account = certificate.account_key.as_ref().ok_or(CryptoError)?;
    if !ct_eq(
        &flink_types::encode_canonical(cert_account),
        &flink_types::encode_canonical(account.to_proto()),
    ) {
        return Err(CryptoError);
    }
    let device_key =
        HybridVerifyingKey::try_from_proto(certificate.device_key.as_ref().ok_or(CryptoError)?)?;
    let bundle_obj = published.bundle.as_ref().ok_or(CryptoError)?;
    let bundle_body = verify_object(
        &device_key,
        TypeTag::PrekeyBundle,
        bundle_obj,
        policy,
        now_unix,
    )?;
    let b: pb::PrekeyBundle = decode_canonical(bundle_body).map_err(|_| CryptoError)?;
    if bundle_obj.not_after == 0 {
        // Prekey bundles must expire.
        return Err(CryptoError);
    }
    let identity =
        IdentityKey::decode(&certificate.device_identity_key).map_err(|_| CryptoError)?;
    if b.signal_device_id != certificate.signal_device_id {
        return Err(CryptoError);
    }
    let device_id = DeviceId::try_from(b.signal_device_id).map_err(|_| CryptoError)?;
    let pre_key = if b.prekey.is_empty() {
        None
    } else {
        Some((
            PreKeyId::from(b.prekey_id),
            PublicKey::deserialize(&b.prekey).map_err(|_| CryptoError)?,
        ))
    };
    let bundle = PreKeyBundle::new(
        certificate.registration_id,
        device_id,
        pre_key,
        SignedPreKeyId::from(b.signed_prekey_id),
        PublicKey::deserialize(&b.signed_prekey).map_err(|_| CryptoError)?,
        b.signed_prekey_signature,
        KyberPreKeyId::from(b.kyber_prekey_id),
        kem::PublicKey::deserialize(&b.kyber_prekey).map_err(|_| CryptoError)?,
        b.kyber_prekey_signature,
        identity,
    )
    .map_err(|_| CryptoError)?;
    Ok(PrekeyBundleInfo {
        certificate,
        bundle,
    })
}
