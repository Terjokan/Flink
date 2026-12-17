// Mailbox requests, responses and signed mailbox authorisations.
#![no_main]
use flink_types::{decode_canonical, decode_limited, pb};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((sel, rest)) = data.split_first() else { return };
    match sel % 3 {
        0 => { let _ = decode_limited::<pb::MailboxRequest>(rest); }
        1 => { let _ = decode_limited::<pb::MailboxResponse>(rest); }
        _ => { let _ = decode_canonical::<pb::MailboxAuth>(rest); }
    }
});
