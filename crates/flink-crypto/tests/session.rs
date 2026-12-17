// Two in-memory peers talk through libsignal PQXDH and the SPQR triple ratchet, wrapped in
// sealed sender, with Flink's hybrid device certificates and prekey bundle signatures.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use std::time::{SystemTime, UNIX_EPOCH};

use flink_crypto::signal::{
    CiphertextMessage, CiphertextMessageType, InMemSignalProtocolStore, PreKeySignalMessage,
    ProtocolAddress, SessionStore as _, SessionUsabilityRequirements, SignalMessage,
    message_decrypt, message_encrypt, process_prekey_bundle,
};
use flink_crypto::{
    AccountSeed, DeviceIdentity, HybridSigningKey, SenderContext, create_rng, seal_message,
    unseal_message, verify_prekey_bundle,
};
use flink_types::{PROTOCOL_VERSION, VersionPolicy, pb};
use futures_executor::block_on;

struct Peer {
    account: HybridSigningKey,
    device: DeviceIdentity,
    cert: pb::SignedObject,
    store: InMemSignalProtocolStore,
    address: ProtocolAddress,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn peer(name: &str) -> Peer {
    let account = AccountSeed::create().unwrap().account_key().unwrap();
    let device = DeviceIdentity::create().unwrap();
    let cert = device.create_certificate(&account, "", now()).unwrap();
    let store =
        InMemSignalProtocolStore::new(*device.signal_identity(), device.registration_id()).unwrap();
    let address = ProtocolAddress::new(name.to_owned(), device.signal_device_id());
    Peer {
        account,
        device,
        cert,
        store,
        address,
    }
}

fn policy() -> VersionPolicy {
    VersionPolicy::new(PROTOCOL_VERSION)
}

fn encrypt(from: &mut Peer, to: &ProtocolAddress, text: &[u8]) -> CiphertextMessage {
    block_on(message_encrypt(
        text,
        to,
        &from.address,
        &mut from.store.session_store,
        &mut from.store.identity_store,
        SystemTime::now(),
        &mut create_rng(),
    ))
    .unwrap()
}

fn seal(from: &Peer, to: &ProtocolAddress, msg: &CiphertextMessage) -> Vec<u8> {
    let ctx = SenderContext {
        device: &from.device,
        account: from.account.verifying_key().to_proto(),
        certificate: &from.cert,
        full_certificate: true,
    };
    block_on(seal_message(
        &ctx,
        to,
        msg,
        &[],
        &from.store.identity_store,
        now(),
    ))
    .unwrap()
}

/// Unseals, checks the sender is `expected`, decrypts with the session.
fn receive(to: &mut Peer, sealed: &[u8], expected: &Peer) -> Result<Vec<u8>, ()> {
    let unsealed = block_on(unseal_message(
        sealed,
        &to.store.identity_store,
        &policy(),
        now(),
    ))
    .map_err(|_| ())?;
    let flink_crypto::UnsealedSender::Certified { account, .. } = &unsealed.sender else {
        return Err(());
    };
    assert_eq!(
        account.to_proto(),
        expected.account.verifying_key().to_proto()
    );
    let msg = match CiphertextMessageType::try_from(u8::try_from(unsealed.message_type).unwrap())
        .unwrap()
    {
        CiphertextMessageType::PreKey => CiphertextMessage::PreKeySignalMessage(
            PreKeySignalMessage::try_from(unsealed.signal_message.as_slice()).unwrap(),
        ),
        CiphertextMessageType::Whisper => CiphertextMessage::SignalMessage(
            SignalMessage::try_from(unsealed.signal_message.as_slice()).unwrap(),
        ),
        _ => return Err(()),
    };
    let s = &mut to.store;
    block_on(message_decrypt(
        &msg,
        &expected.address,
        &to.address,
        &mut s.session_store,
        &mut s.identity_store,
        &mut s.pre_key_store,
        &s.signed_pre_key_store,
        &mut s.kyber_pre_key_store,
        &mut create_rng(),
    ))
    .map_err(|_| ())
}

fn establish() -> (Peer, Peer) {
    let mut alice = peer("alice");
    let mut bob = peer("bob");
    let published = block_on(alice.device.create_published_prekeys(
        &mut alice.store,
        alice.cert.clone(),
        (11, 22, 33),
        now(),
    ))
    .unwrap();
    let info =
        verify_prekey_bundle(&published, alice.account.verifying_key(), &policy(), now()).unwrap();
    block_on(process_prekey_bundle(
        &alice.address,
        &bob.address,
        &mut bob.store.session_store,
        &mut bob.store.identity_store,
        &info.bundle,
        SystemTime::now(),
        &mut create_rng(),
    ))
    .unwrap();
    (alice, bob)
}

#[test]
fn two_peer_conversation_with_pqxdh_and_spqr() {
    let (mut alice, mut bob) = establish();
    let first = encrypt(&mut bob, &alice.address, b"hello alice");
    assert_eq!(first.message_type(), CiphertextMessageType::PreKey);
    let sealed = seal(&bob, &alice.address, &first);
    assert_eq!(receive(&mut alice, &sealed, &bob).unwrap(), b"hello alice");
    let reply = encrypt(&mut alice, &bob.address, b"hi bob");
    let sealed = seal(&alice, &bob.address, &reply);
    assert_eq!(receive(&mut bob, &sealed, &alice).unwrap(), b"hi bob");
    for i in 0..20u8 {
        let m = encrypt(&mut bob, &alice.address, &[i; 100]);
        let s = seal(&bob, &alice.address, &m);
        assert_eq!(receive(&mut alice, &s, &bob).unwrap(), vec![i; 100]);
    }
    // Both sides run PQXDH and SPQR (post-quantum ratchet).
    let req =
        SessionUsabilityRequirements::EstablishedWithPqxdh | SessionUsabilityRequirements::Spqr;
    for (p, other) in [(&alice, &bob.address), (&bob, &alice.address)] {
        let rec = block_on(p.store.session_store.load_session(other))
            .unwrap()
            .unwrap();
        assert!(rec.has_usable_sender_chain(SystemTime::now(), req).unwrap());
    }
}

#[test]
fn reordering_and_replay() {
    let (mut alice, mut bob) = establish();
    let first = encrypt(&mut bob, &alice.address, b"setup");
    let s = seal(&bob, &alice.address, &first);
    receive(&mut alice, &s, &bob).unwrap();
    let r = encrypt(&mut alice, &bob.address, b"ack");
    let s = seal(&alice, &bob.address, &r);
    receive(&mut bob, &s, &alice).unwrap();
    let sealed: Vec<Vec<u8>> = (0..5u8)
        .map(|i| {
            let m = encrypt(&mut bob, &alice.address, &[i]);
            seal(&bob, &alice.address, &m)
        })
        .collect();
    for i in [4usize, 0, 2, 1, 3] {
        assert_eq!(
            receive(&mut alice, &sealed[i], &bob).unwrap(),
            vec![u8::try_from(i).unwrap()]
        );
    }
    // Replay of an already decrypted message is refused.
    assert!(receive(&mut alice, &sealed[2], &bob).is_err());
}

#[test]
fn tampered_sealed_message_rejected() {
    let (mut alice, mut bob) = establish();
    let m = encrypt(&mut bob, &alice.address, b"tamper me");
    let sealed = seal(&bob, &alice.address, &m);
    for i in 0..sealed.len() {
        let mut t = sealed.clone();
        t[i] ^= 0x01;
        assert!(
            block_on(unseal_message(
                &t,
                &alice.store.identity_store,
                &policy(),
                now()
            ))
            .is_err(),
            "byte {i}"
        );
    }
    assert_eq!(receive(&mut alice, &sealed, &bob).unwrap(), b"tamper me");
}

#[test]
fn certificate_for_another_account_rejected() {
    let (mut alice, mut bob) = establish();
    // Mallory signs Bob's device into her own account: the sealed layer still names Mallory's
    // account, so Alice would see Mallory, not Bob. Here we check the forged combination where
    // Bob's message carries Mallory's certificate but claims Bob's account.
    let mallory = AccountSeed::create().unwrap().account_key().unwrap();
    let forged_cert = bob.device.create_certificate(&mallory, "", now()).unwrap();
    let m = encrypt(&mut bob, &alice.address, b"forged");
    let ctx = SenderContext {
        device: &bob.device,
        account: bob.account.verifying_key().to_proto(),
        certificate: &forged_cert,
        full_certificate: true,
    };
    let sealed = block_on(seal_message(
        &ctx,
        &alice.address,
        &m,
        &[],
        &bob.store.identity_store,
        now(),
    ))
    .unwrap();
    assert!(
        block_on(unseal_message(
            &sealed,
            &alice.store.identity_store,
            &policy(),
            now()
        ))
        .is_err()
    );
    let genuine = seal(&bob, &alice.address, &m);
    assert!(receive(&mut alice, &genuine, &bob).is_ok());
}

#[test]
fn prekey_bundle_checks() {
    let mut alice = peer("alice");
    let published = block_on(alice.device.create_published_prekeys(
        &mut alice.store,
        alice.cert.clone(),
        (1, 2, 3),
        now(),
    ))
    .unwrap();
    let other = AccountSeed::create().unwrap().account_key().unwrap();
    assert!(verify_prekey_bundle(&published, other.verifying_key(), &policy(), now()).is_err());
    assert!(
        verify_prekey_bundle(
            &published,
            alice.account.verifying_key(),
            &policy(),
            now() + 31 * 86_400
        )
        .is_err()
    );
    let mut t = published.clone();
    t.bundle.as_mut().unwrap().body[10] ^= 1;
    assert!(verify_prekey_bundle(&t, alice.account.verifying_key(), &policy(), now()).is_err());
    assert!(
        verify_prekey_bundle(&published, alice.account.verifying_key(), &policy(), now()).is_ok()
    );
}

#[test]
fn device_identity_round_trip() {
    let d = DeviceIdentity::create().unwrap();
    let bytes = d.to_bytes();
    let back = DeviceIdentity::try_from_bytes(&bytes).unwrap();
    assert_eq!(back.device_id(), d.device_id());
    assert_eq!(
        back.signing_key().verifying_key().to_proto(),
        d.signing_key().verifying_key().to_proto()
    );
    assert_eq!(
        back.signal_identity().identity_key(),
        d.signal_identity().identity_key()
    );
    assert!(DeviceIdentity::try_from_bytes(&bytes[..40]).is_err());
}
