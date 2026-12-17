use flink_types::{TypeTag, VersionPolicy, decode_canonical, decode_limited, encode_canonical, pb};
use libsignal_protocol::{
    CiphertextMessage, ContentHint, IdentityKeyStore, ProtocolAddress, SenderCertificate,
    ServerCertificate, Timestamp, UnidentifiedSenderMessageContent, sealed_sender_decrypt_to_usmc,
    sealed_sender_encrypt_from_usmc,
};

use crate::{
    Context, CryptoError, DeviceIdentity, HybridVerifyingKey, blake3_hash, create_rng, ct_eq,
    verify_object,
};

/// libsignal sealed sender v1 version byte ((1 << 4) | 1). libsignal only reads the high
/// nibble, so Flink pins the whole byte: a flipped low bit must not be accepted (D-016).
const SEALED_SENDER_V1: u8 = 0x11;

/// Who is sending: the device, its account key and its account-signed certificate.
/// `full_certificate`: include the certificate (first contact), or only its hash.
pub struct SenderContext<'a> {
    pub device: &'a DeviceIdentity,
    pub account: &'a pb::HybridPublicKey,
    pub certificate: &'a pb::SignedObject,
    pub full_certificate: bool,
}

/// Hash by which a known device certificate is referenced.
pub fn device_certificate_ref(certificate: &pb::SignedObject) -> [u8; 32] {
    blake3_hash(
        Context::DeviceCertificateRef,
        &encode_canonical(certificate),
    )
}

/// The sender as the recipient learns it.
// The account key (2.4 KiB) is boxed; the rest (~290 bytes) is returned once per message.
#[allow(clippy::large_enum_variant)]
pub enum UnsealedSender {
    /// Full certificate, verified with the included account key.
    Certified {
        account: Box<HybridVerifyingKey>,
        device: pb::DeviceCertificate,
        certificate: pb::SignedObject,
    },
    /// Reference to a certificate the recipient must already know. The caller must check that
    /// the known certificate's `device_identity_key` equals `outer_identity_key`.
    Reference([u8; 32]),
}

/// What the recipient learns after unsealing. The inner libsignal message is still encrypted
/// with the session.
pub struct UnsealedMessage {
    pub sender: UnsealedSender,
    /// Sender identity key, authenticated by libsignal's sealed-sender layer.
    pub outer_identity_key: Vec<u8>,
    pub message_type: u32,
    pub signal_message: Vec<u8>,
    pub group_id: Vec<u8>,
}

/// Wraps a libsignal message in libsignal's sealed-sender layer, so relays and holders never
/// see who sent it. libsignal's sender certificate is self-issued by the device (its own
/// identity key is the "server" key); Flink does not use it for trust. Trust comes from the
/// hybrid-signed device certificate, which must name the same identity key as libsignal's
/// authenticated outer static key (D-015).
pub async fn seal_message(
    sender: &SenderContext<'_>,
    destination: &ProtocolAddress,
    inner: &CiphertextMessage,
    group_id: &[u8],
    identity_store: &dyn IdentityKeyStore,
    now_unix: u64,
) -> Result<Vec<u8>, CryptoError> {
    let mut rng = create_rng();
    let (sender_device, sender_account, sender_device_ref) = if sender.full_certificate {
        (
            Some(sender.certificate.clone()),
            Some(sender.account.clone()),
            Vec::new(),
        )
    } else {
        (
            None,
            None,
            device_certificate_ref(sender.certificate).to_vec(),
        )
    };
    let content = pb::SealedContent {
        sender_device,
        message_type: u32::from(inner.message_type() as u8),
        signal_message: inner.serialize().to_vec(),
        group_id: group_id.to_vec(),
        sender_account,
        sender_device_ref,
    };
    let identity = sender.device.signal_identity();
    let server =
        ServerCertificate::new(0, *identity.public_key(), identity.private_key(), &mut rng)
            .map_err(|_| CryptoError)?;
    // Short expiry; the recipient does not check it (libsignal's trust root is unused).
    let expiration =
        Timestamp::from_epoch_millis(now_unix.saturating_add(86_400).saturating_mul(1000));
    let device_hex = data_encoding::HEXLOWER.encode(&sender.device.device_id());
    let cert = SenderCertificate::new(
        device_hex,
        None,
        *identity.public_key(),
        sender.device.signal_device_id(),
        expiration,
        server,
        identity.private_key(),
        &mut rng,
    )
    .map_err(|_| CryptoError)?;
    let group = if group_id.is_empty() {
        None
    } else {
        Some(group_id.to_vec())
    };
    let usmc = UnidentifiedSenderMessageContent::new(
        inner.message_type(),
        cert,
        encode_canonical(&content),
        ContentHint::Default,
        group,
    )
    .map_err(|_| CryptoError)?;
    let sealed = sealed_sender_encrypt_from_usmc(destination, &usmc, identity_store, &mut rng)
        .await
        .map_err(|_| CryptoError)?;
    if sealed.first() != Some(&SEALED_SENDER_V1) {
        return Err(CryptoError);
    }
    Ok(sealed)
}

/// Opens the sealed-sender layer and, for a full certificate, verifies it. For a reference,
/// the caller resolves and checks it. The caller also checks that the account is a contact.
pub async fn unseal_message(
    sealed: &[u8],
    identity_store: &dyn IdentityKeyStore,
    policy: &VersionPolicy,
    now_unix: u64,
) -> Result<UnsealedMessage, CryptoError> {
    if sealed.first() != Some(&SEALED_SENDER_V1) {
        return Err(CryptoError);
    }
    let usmc = sealed_sender_decrypt_to_usmc(sealed, identity_store)
        .await
        .map_err(|_| CryptoError)?;
    let content: pb::SealedContent =
        decode_limited(usmc.contents().map_err(|_| CryptoError)?).map_err(|_| CryptoError)?;
    let outer_key = usmc
        .sender()
        .and_then(SenderCertificate::key)
        .map_err(|_| CryptoError)?
        .serialize()
        .to_vec();
    let same_type = u8::try_from(content.message_type).ok()
        == Some(usmc.msg_type().map_err(|_| CryptoError)? as u8);
    if !same_type {
        return Err(CryptoError);
    }
    let sender = match (&content.sender_device, &content.sender_account) {
        (Some(cert_obj), Some(account_proto)) => {
            let account = HybridVerifyingKey::try_from_proto(account_proto)?;
            let cert_body = verify_object(
                &account,
                TypeTag::DeviceCertificate,
                cert_obj,
                policy,
                now_unix,
            )?;
            let cert: pb::DeviceCertificate =
                decode_canonical(cert_body).map_err(|_| CryptoError)?;
            let cert_account = cert.account_key.as_ref().ok_or(CryptoError)?;
            let same_account = ct_eq(
                &encode_canonical(cert_account),
                &encode_canonical(account_proto),
            );
            // libsignal identity keys serialise with the same 33-byte encoding as public keys.
            let same_device = ct_eq(&cert.device_identity_key, &outer_key);
            if !(same_account & same_device) {
                return Err(CryptoError);
            }
            UnsealedSender::Certified {
                account: Box::new(account),
                device: cert,
                certificate: cert_obj.clone(),
            }
        }
        _ => UnsealedSender::Reference(
            content
                .sender_device_ref
                .as_slice()
                .try_into()
                .map_err(|_| CryptoError)?,
        ),
    };
    Ok(UnsealedMessage {
        sender,
        outer_identity_key: outer_key,
        message_type: content.message_type,
        signal_message: content.signal_message,
        group_id: content.group_id,
    })
}
