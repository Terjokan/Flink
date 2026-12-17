// Browser store: records survive a sealed snapshot, the snapshot holds no plaintext, a wrong
// passphrase and tampered snapshots are refused.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use flink_store::{BrowserStore, Store, StoreError, Table};
use futures_executor::block_on;

#[test]
fn snapshot_round_trip_and_refusals() {
    block_on(async {
        let s = BrowserStore::create("correct horse").unwrap();
        s.put(Table::Contacts, b"alice", b"secret record one")
            .await
            .unwrap();
        s.put(Table::Contacts, b"alicf", b"two").await.unwrap();
        s.put(Table::Settings, b"lang", b"de").await.unwrap();
        assert!(s.is_dirty());
        let snap = s.snapshot().unwrap();
        assert!(!s.is_dirty());
        assert!(!snap.windows(6).any(|w| w == b"secret"));
        assert!(!snap.windows(5).any(|w| w == b"alice"));

        let t = BrowserStore::open(&snap, "correct horse").unwrap();
        assert_eq!(
            &*t.get(Table::Contacts, b"alice").await.unwrap().unwrap(),
            b"secret record one"
        );
        assert_eq!(t.list(Table::Contacts, b"ali", 10).await.unwrap().len(), 2);
        assert_eq!(t.list(Table::Settings, b"", 10).await.unwrap().len(), 1);
        assert!(t.delete(Table::Contacts, b"alicf").await.unwrap());
        assert!(t.is_dirty());

        assert_eq!(
            BrowserStore::open(&snap, "wrong").err(),
            Some(StoreError::WrongKey)
        );
        // Header, salt, wrapped key, record box and tag: each flipped byte is refused.
        for at in [0, 5, 20, 21 + 30, 21 + 72 + 30, snap.len() - 1] {
            let mut bad = snap.clone();
            bad[at] ^= 1;
            assert!(
                BrowserStore::open(&bad, "correct horse").is_err(),
                "byte {at}"
            );
        }
        assert!(BrowserStore::open(&snap[..40], "correct horse").is_err());
    });
}
