// Messenger input paths: invite links, display text, and whole incoming envelope frames as a
// mailbox or a direct delivery would hand them to the messenger.
#![no_main]
use std::sync::{Mutex, OnceLock};

use flink_chat::{Messenger, decode_invite_link, sanitize_display_name, strip_unsafe_chars};
use flink_crypto::SecretBytes;
use flink_store::SqlStore;
use libfuzzer_sys::fuzz_target;

fn messenger() -> &'static Mutex<Messenger<SqlStore>> {
    static M: OnceLock<Mutex<Messenger<SqlStore>>> = OnceLock::new();
    M.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("flink-fuzz-chat-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        let store = SqlStore::open(&dir.join("db"), &SecretBytes::new([3; 32])).expect("store");
        let m = futures::executor::block_on(Box::pin(Messenger::create(store, "Fuzz", "", 1_800_000_000)))
            .expect("messenger");
        Mutex::new(m)
    })
}

fuzz_target!(|data: &[u8]| {
    let Some((sel, rest)) = data.split_first() else { return };
    match sel % 3 {
        0 => {
            let _ = decode_invite_link(&String::from_utf8_lossy(rest));
        }
        1 => {
            let s = String::from_utf8_lossy(rest);
            let a = strip_unsafe_chars(&s, true);
            let b = sanitize_display_name(&s);
            assert!(!a.chars().chain(b.chars()).any(|c| matches!(c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{0}')));
        }
        _ => {
            let mut m = messenger().lock().expect("lock");
            let _ = futures::executor::block_on(Box::pin(m.process_frame(rest, 1_800_000_000)));
        }
    }
});
