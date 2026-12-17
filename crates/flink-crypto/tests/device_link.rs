// Device linking: both devices derive the same match code and link key; any change to the
// exchanged messages changes the code (the person sees a mismatch) or fails.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use flink_crypto::{DeviceLinkInitiator, answer_device_link};
use flink_types::{decode_limited, encode_canonical, pb};

#[test]
fn both_sides_agree_and_messages_round_trip() {
    let new_device = DeviceLinkInitiator::create();
    let offer: pb::DeviceLinkOffer = decode_limited(&encode_canonical(new_device.offer())).unwrap();
    let (answer, existing) = answer_device_link(&offer).unwrap();
    let answer: pb::DeviceLinkAnswer = decode_limited(&encode_canonical(&answer)).unwrap();
    let ours = new_device.finish(&answer).unwrap();
    assert_eq!(ours.match_code(), existing.match_code());
    assert_eq!(ours.match_code().len(), 6);
    assert!(ours.match_code().bytes().all(|b| b.is_ascii_digit()));
    let sealed = existing.seal(b"certificate").unwrap();
    assert_eq!(ours.open(&sealed).unwrap(), b"certificate");
    // A different exchange gives a different key.
    let other = DeviceLinkInitiator::create();
    let (_, stranger) = answer_device_link(other.offer()).unwrap();
    assert!(stranger.open(&sealed).is_err());
}

#[test]
fn tampered_offer_or_answer_changes_the_code() {
    let new_device = DeviceLinkInitiator::create();
    let (answer, existing) = answer_device_link(new_device.offer()).unwrap();
    let bytes = encode_canonical(&answer);
    // Every byte of the answer (the attacker sits between the devices).
    for i in 0..bytes.len() {
        let mut m = bytes.clone();
        m[i] ^= 0x01;
        let Ok(a) = decode_limited::<pb::DeviceLinkAnswer>(&m) else {
            continue;
        };
        if let Ok(s) = new_device.finish(&a) {
            assert_ne!(s.match_code(), existing.match_code(), "byte {i}");
            assert!(s.open(&existing.seal(b"x").unwrap()).is_err(), "byte {i}");
        }
    }
    // A replaced offer (man in the middle) gives the existing device another code.
    let mitm = DeviceLinkInitiator::create();
    let (_, with_mitm) = answer_device_link(mitm.offer()).unwrap();
    assert_ne!(with_mitm.match_code(), existing.match_code());
}
