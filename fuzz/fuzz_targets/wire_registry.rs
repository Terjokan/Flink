// Registry messages: name claims, epoch roots, lookups and audits.
#![no_main]
use flink_types::{decode_canonical, decode_limited, pb};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((sel, rest)) = data.split_first() else { return };
    match sel % 7 {
        0 => { let _ = decode_canonical::<pb::NameClaim>(rest); }
        1 => { let _ = decode_canonical::<pb::EpochRoot>(rest); }
        2 => { let _ = decode_limited::<pb::SignedEpochRoot>(rest); }
        3 => { let _ = decode_limited::<pb::LookupRequest>(rest); }
        4 => { let _ = decode_limited::<pb::LookupResponse>(rest); }
        5 => { let _ = decode_limited::<pb::AuditRequest>(rest); }
        _ => { let _ = decode_limited::<pb::AuditResponse>(rest); }
    }
});
