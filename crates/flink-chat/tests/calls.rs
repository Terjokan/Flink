// M11 gate: frame-encryption round trip and tamper tests. Each sender has its own key per
// generation; the clear codec header is authenticated; every flipped byte, replay, unknown
// sender, old generation and removed participant is refused with one generic error.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use flink_chat::{CallFrames, CallSession, ChatError, FrameKind, call_sender_index};
use flink_crypto::SecretBytes;
use flink_types::pb;

const NOW: u64 = 1_800_000_000;
const CALL: [u8; 16] = [7; 16];
const KINDS: [FrameKind; 3] = [FrameKind::Audio, FrameKind::VideoKey, FrameKind::VideoDelta];

fn secret(b: u8) -> SecretBytes<32> {
    SecretBytes::new([b; 32])
}

/// Sender with index 0, receiver that knows it.
fn pair(generation: u32) -> (CallFrames, CallFrames) {
    let mut tx = CallFrames::new(CALL);
    tx.set_own_key(&secret(1), 0, generation).unwrap();
    let mut rx = CallFrames::new(CALL);
    rx.add_peer_key(0, generation, &secret(1)).unwrap();
    (tx, rx)
}

fn frame(len: usize) -> Vec<u8> {
    (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect()
}

#[test]
fn round_trip_every_kind_and_size() {
    let (mut tx, mut rx) = pair(0);
    for kind in KINDS {
        for len in [0, 1, 2, 3, 9, 10, 11, 160, 1200, 60_000] {
            let f = frame(len);
            let enc = tx.encrypt(kind, &f).unwrap();
            assert_eq!(enc.len(), len + 12 + 16, "header (gen, counter) and tag");
            let clear = kind.clear_len().min(len);
            assert_eq!(enc[..clear], f[..clear], "codec header stays in the clear");
            if len > clear + 8 {
                assert_ne!(
                    enc[clear + 12..clear + 12 + 8],
                    f[clear..clear + 8],
                    "payload is encrypted"
                );
            }
            assert_eq!(rx.decrypt(0, kind, &enc).unwrap(), f);
        }
    }
}

#[test]
fn every_flipped_byte_is_refused() {
    for kind in KINDS {
        let (mut tx, _) = pair(3);
        let f = frame(200);
        let enc = tx.encrypt(kind, &f).unwrap();
        for i in 0..enc.len() {
            for bit in [0x01, 0x80] {
                let (_, mut rx) = pair(3);
                let mut bad = enc.clone();
                bad[i] ^= bit;
                assert_eq!(
                    rx.decrypt(0, kind, &bad),
                    Err(ChatError::Crypto),
                    "{kind:?} byte {i}"
                );
            }
        }
        // Truncated and extended frames.
        let (_, mut rx) = pair(3);
        for cut in [0, 5, enc.len() - 1] {
            assert!(rx.decrypt(0, kind, &enc[..cut]).is_err());
        }
        let mut longer = enc.clone();
        longer.push(0);
        assert!(rx.decrypt(0, kind, &longer).is_err());
        // The untouched frame still decrypts afterwards (failures do not poison state).
        assert_eq!(rx.decrypt(0, kind, &enc).unwrap(), f);
    }
}

#[test]
fn wrong_key_sender_kind_replay() {
    let (mut tx, mut rx) = pair(0);
    let enc = tx.encrypt(FrameKind::VideoDelta, &frame(100)).unwrap();
    // Another sender index, a key the receiver does not have, a different clear-header length.
    assert!(rx.decrypt(1, FrameKind::VideoDelta, &enc).is_err());
    assert!(rx.decrypt(0, FrameKind::VideoKey, &enc).is_err());
    let mut other = CallFrames::new(CALL);
    other.add_peer_key(0, 0, &secret(2)).unwrap();
    assert!(other.decrypt(0, FrameKind::VideoDelta, &enc).is_err());
    let mut other_call = CallFrames::new([8; 16]);
    other_call.add_peer_key(0, 0, &secret(1)).unwrap();
    assert!(
        other_call.decrypt(0, FrameKind::VideoDelta, &enc).is_err(),
        "keys are bound to the call id"
    );
    // Replay of an accepted frame.
    rx.decrypt(0, FrameKind::VideoDelta, &enc).unwrap();
    assert!(rx.decrypt(0, FrameKind::VideoDelta, &enc).is_err());
    // No own key: nothing is sent.
    assert!(
        CallFrames::new(CALL)
            .encrypt(FrameKind::Audio, b"x")
            .is_err()
    );
}

#[test]
fn rotation_keeps_two_generations_and_membership_change_cuts_off() {
    let mut rx = CallFrames::new(CALL);
    let mut sent = Vec::new();
    for generation in 0..3u32 {
        let mut tx = CallFrames::new(CALL);
        let s = secret(u8::try_from(10 + generation).unwrap());
        tx.set_own_key(&s, 2, generation).unwrap();
        rx.add_peer_key(2, generation, &s).unwrap();
        sent.push(tx.encrypt(FrameKind::Audio, &frame(50)).unwrap());
    }
    assert!(
        rx.decrypt(2, FrameKind::Audio, &sent[0]).is_err(),
        "generation 0 dropped after two newer ones"
    );
    assert!(
        rx.decrypt(2, FrameKind::Audio, &sent[1]).is_ok(),
        "frames in flight during rotation"
    );
    assert!(rx.decrypt(2, FrameKind::Audio, &sent[2]).is_ok());
    rx.remove_peer(2);
    assert!(
        rx.decrypt(2, FrameKind::Audio, &sent[2]).is_err(),
        "a participant who left is refused"
    );
}

#[test]
fn sessions_rotate_and_change_membership() {
    let (a, b, c) = ([1u8; 32], [2u8; 32], [3u8; 32]);
    let mut caller = CallSession::start(&b, &[a, c], false, NOW).unwrap();
    assert_eq!(caller.sender_index, 1);
    assert_eq!(call_sender_index(&caller.participants, &a), Some(0));
    let offer = caller.signal(pb::call_signal::Kind::OfferSdp("v=0".into()));
    assert_eq!(offer.frame_secret.len(), 32);
    let joined = CallSession::join(&a, &offer, false, NOW).unwrap();
    assert_eq!((joined.call_id, joined.sender_index), (caller.call_id, 0));
    assert_ne!(
        joined.own_secret().expose_secret(),
        caller.own_secret().expose_secret(),
        "each sender has its own key"
    );
    assert!(
        CallSession::join(&[9; 32], &offer, false, NOW).is_err(),
        "only listed participants can join"
    );
    let ice = caller.signal(pb::call_signal::Kind::IceCandidate("candidate".into()));
    assert!(
        ice.frame_secret.is_empty(),
        "keys travel only with offer, answer and rekey"
    );

    assert!(!caller.needs_rotation(NOW + 599));
    assert!(caller.needs_rotation(NOW + 600));
    let old = *caller.own_secret().expose_secret();
    caller.rotate(NOW + 600).unwrap();
    assert_eq!(caller.generation, 1);
    assert_ne!(*caller.own_secret().expose_secret(), old);

    // c leaves: new list, new generation, new secret; frames under it do not decrypt with
    // anything c had.
    let before = *caller.own_secret().expose_secret();
    caller.set_participants(&b, vec![a, b], NOW + 700).unwrap();
    assert_eq!((caller.generation, caller.participants.len()), (2, 2));
    assert_ne!(*caller.own_secret().expose_secret(), before);
    let mut tx = CallFrames::new(caller.call_id);
    tx.set_own_key(caller.own_secret(), caller.sender_index, caller.generation)
        .unwrap();
    let mut c_side = CallFrames::new(caller.call_id);
    c_side
        .add_peer_key(1, 1, &SecretBytes::new(before))
        .unwrap();
    let enc = tx.encrypt(FrameKind::Audio, &frame(40)).unwrap();
    assert!(
        c_side
            .decrypt(caller.sender_index, FrameKind::Audio, &enc)
            .is_err()
    );

    // Limits: at most 6 participants, at least 2.
    let many: Vec<[u8; 32]> = (10..16u8).map(|i| [i; 32]).collect();
    assert!(
        CallSession::start(&a, &many, false, NOW).is_err(),
        "7 participants"
    );
    assert!(
        CallSession::start(&a, &many[..5], false, NOW).is_ok(),
        "6 participants"
    );
    assert!(CallSession::start(&a, &[], false, NOW).is_err());
}
