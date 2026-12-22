// Property tests for the wire format: decoding never panics, canonical round trips hold,
// non-canonical and oversize inputs are refused.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use flink_types::limits::{
    ED25519_PUBLIC_LEN, ED25519_SIGNATURE_LEN, ML_DSA_65_PUBLIC_LEN, ML_DSA_65_SIGNATURE_LEN,
};
use flink_types::{Validate, WireError, decode_canonical, decode_limited, encode_canonical, pb};
use proptest::prelude::*;

fn hybrid_key(seed: u8) -> pb::HybridPublicKey {
    pb::HybridPublicKey {
        ed25519: vec![seed; ED25519_PUBLIC_LEN],
        ml_dsa_65: vec![seed; ML_DSA_65_PUBLIC_LEN],
    }
}

fn hybrid_sig() -> pb::HybridSignature {
    pb::HybridSignature {
        ed25519: vec![7; ED25519_SIGNATURE_LEN],
        ml_dsa_65: vec![9; ML_DSA_65_SIGNATURE_LEN],
    }
}

fn device_cert() -> pb::DeviceCertificate {
    pb::DeviceCertificate {
        account_key: Some(hybrid_key(1)),
        device_id: vec![2; 16],
        device_identity_key: vec![5; 33],
        registration_id: 42,
        issued_at: 1_700_000_000,
        device_key: Some(hybrid_key(3)),
        peer_id: String::new(),
        signal_device_id: 5,
    }
}

#[test]
fn canonical_round_trip() {
    let c = device_cert();
    let bytes = encode_canonical(&c);
    let back: pb::DeviceCertificate = decode_canonical(&bytes).unwrap();
    assert_eq!(back, c);
}

#[test]
fn unknown_field_is_non_canonical() {
    let mut bytes = encode_canonical(&device_cert());
    // field 99, varint 1
    bytes.extend_from_slice(&[0x98, 0x06, 0x01]);
    assert!(decode_limited::<pb::DeviceCertificate>(&bytes).is_ok());
    assert_eq!(
        decode_canonical::<pb::DeviceCertificate>(&bytes),
        Err(WireError::NonCanonical)
    );
}

#[test]
fn explicit_default_is_non_canonical() {
    let mut bytes = encode_canonical(&pb::DeviceRevocation {
        device_id: vec![1; 16],
        revoked_at: 0,
    });
    // revoked_at = 0 written explicitly
    bytes.extend_from_slice(&[0x10, 0x00]);
    assert_eq!(
        decode_canonical::<pb::DeviceRevocation>(&bytes),
        Err(WireError::NonCanonical)
    );
}

#[test]
fn wrong_key_sizes_refused() {
    let mut c = device_cert();
    c.account_key.as_mut().unwrap().ml_dsa_65.pop();
    assert!(matches!(
        decode_limited::<pb::DeviceCertificate>(&encode_canonical(&c)),
        Err(WireError::Limit(_))
    ));
    let mut c = device_cert();
    c.device_key = None;
    assert!(matches!(
        decode_limited::<pb::DeviceCertificate>(&encode_canonical(&c)),
        Err(WireError::Limit(_))
    ));
}

#[test]
fn oversize_refused_before_decode() {
    let big = vec![0u8; pb::Invite::MAX_ENCODED + 1];
    assert_eq!(decode_limited::<pb::Invite>(&big), Err(WireError::TooLarge));
}

#[test]
fn signed_object_requires_full_signature() {
    let mut s = pb::SignedObject {
        type_tag: 1,
        protocol_version: 1,
        not_after: 0,
        epoch: 0,
        body: vec![1, 2, 3],
        signature: Some(hybrid_sig()),
    };
    assert!(decode_limited::<pb::SignedObject>(&encode_canonical(&s)).is_ok());
    s.signature.as_mut().unwrap().ed25519.truncate(63);
    assert!(decode_limited::<pb::SignedObject>(&encode_canonical(&s)).is_err());
}

#[test]
fn master_set_must_have_nine_keys() {
    let set = |n: u8| pb::MasterSet {
        set_id: 1,
        keys: (0..n).map(hybrid_key).collect(),
    };
    let rot = |n| pb::MasterRotation {
        from_set_id: 0,
        next: Some(set(n)),
        created_at: 1,
        current_manifest: vec![7; 32],
    };
    assert!(decode_canonical::<pb::MasterRotation>(&encode_canonical(&rot(9))).is_ok());
    assert!(decode_canonical::<pb::MasterRotation>(&encode_canonical(&rot(8))).is_err());
    assert!(decode_canonical::<pb::MasterRotation>(&encode_canonical(&rot(10))).is_err());
}

macro_rules! never_panics {
    ($name:ident, $t:ty) => {
        proptest! {
            #![proptest_config(ProptestConfig::with_cases(512))]
            #[test]
            fn $name(data in proptest::collection::vec(any::<u8>(), 0..4096)) {
                let _ = decode_limited::<$t>(&data);
                let _ = decode_canonical::<$t>(&data);
            }
        }
    };
}

never_panics!(fuzz_signed_object, pb::SignedObject);
never_panics!(fuzz_device_cert, pb::DeviceCertificate);
never_panics!(fuzz_invite, pb::Invite);
never_panics!(fuzz_envelope, pb::Envelope);
never_panics!(fuzz_sealed, pb::SealedContent);
never_panics!(fuzz_mailbox_request, pb::MailboxRequest);
never_panics!(fuzz_mailbox_response, pb::MailboxResponse);
never_panics!(fuzz_mailbox_auth, pb::MailboxAuth);
never_panics!(fuzz_manifest, pb::Manifest);
never_panics!(fuzz_master_signed, pb::MasterSigned);
never_panics!(fuzz_name_claim, pb::NameClaim);
never_panics!(fuzz_lookup_response, pb::LookupResponse);
never_panics!(fuzz_audit_response, pb::AuditResponse);
never_panics!(fuzz_chat_content, pb::ChatContent);
never_panics!(fuzz_group_state, pb::GroupState);

proptest! {
    #[test]
    fn envelope_round_trip(sealed in proptest::collection::vec(any::<u8>(), 0..60_000), hour in any::<u64>()) {
        let e = pb::Envelope { protocol_version: 1, mailbox_id: vec![1; 32], expires_hour: hour, send_token: vec![2; 32], sealed, pow_nonce: vec![], hint: vec![3; 24] };
        let bytes = encode_canonical(&e);
        let frame = flink_types::pad_frame(&bytes).unwrap();
        let inner = flink_types::unpad_frame(&frame).unwrap();
        prop_assert_eq!(decode_canonical::<pb::Envelope>(inner).unwrap(), e);
    }
}
