// Holder request handling: any bytes from the network into the mailbox state machine.
#![no_main]
use flink_mailbox::{HolderConfig, MailboxHolder};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let mut cfg = HolderConfig::new(b"fuzz-holder".to_vec(), 1 << 20);
    cfg.mailbox_pow_bits = 0;
    cfg.contact_pow_bits = 0;
    let mut holder = MailboxHolder::new(cfg);
    // Feed the input as a sequence of length-prefixed requests, so state carries over.
    let mut rest = data;
    while let Some((len, tail)) = rest.split_first() {
        let n = usize::from(*len).min(tail.len());
        let (req, next) = tail.split_at(n);
        let _ = holder.handle_request(req, 1_800_000_000, 1);
        holder.expire(1_800_000_000);
        rest = next;
    }
    let _ = holder.put(data, 1_800_000_000);
});
