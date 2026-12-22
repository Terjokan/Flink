// Envelope frames, envelopes inside frames and libp2p protocol ids.
#![no_main]
use flink_types::{decode_canonical, decode_limited, pb, try_parse_protocol_id, unpad_frame};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(inner) = unpad_frame(data) {
        let _ = decode_limited::<pb::Envelope>(inner);
    }
    let _ = decode_limited::<pb::Envelope>(data);
    let _ = decode_limited::<pb::HandshakeHello>(data);
    let _ = decode_limited::<pb::HandshakeReply>(data);
    let _ = decode_canonical::<pb::HandshakeTranscript>(data);
    let _ = decode_limited::<pb::DirectDelivery>(data);
    let _ = decode_limited::<pb::PresenceRecord>(data);
    let _ = decode_limited::<pb::OnionKey>(data);
    let _ = decode_limited::<pb::OnionRequest>(data);
    let _ = decode_limited::<pb::OnionAnswer>(data);
    if let Ok(s) = std::str::from_utf8(data) {
        let _ = try_parse_protocol_id(s);
    }
});
