// End-to-end plaintext: chat content, group state, sealed content.
#![no_main]
use flink_types::{decode_canonical, decode_limited, pb};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((sel, rest)) = data.split_first() else { return };
    match sel % 3 {
        0 => { let _ = decode_limited::<pb::ChatContent>(rest); }
        1 => { let _ = decode_canonical::<pb::GroupState>(rest); }
        _ => { let _ = decode_limited::<pb::SealedContent>(rest); }
    }
});
