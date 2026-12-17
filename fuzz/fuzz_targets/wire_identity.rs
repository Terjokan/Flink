// Signed objects, device certificates, revocations, invites, signed payloads.
#![no_main]
use flink_types::{decode_canonical, decode_limited, pb};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((sel, rest)) = data.split_first() else { return };
    match sel % 6 {
        0 => { let _ = decode_limited::<pb::SignedObject>(rest); }
        1 => { let _ = decode_canonical::<pb::DeviceCertificate>(rest); }
        2 => { let _ = decode_canonical::<pb::DeviceRevocation>(rest); }
        3 => { let _ = decode_limited::<pb::Invite>(rest); }
        4 => { let _ = decode_canonical::<pb::SignedPayload>(rest); let _ = decode_canonical::<pb::PrekeyBundle>(rest); let _ = decode_limited::<pb::PublishedPrekeys>(rest); }
        _ => { let _ = decode_limited::<pb::HybridPublicKey>(rest); }
    }
});
