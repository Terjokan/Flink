// The app lock: password, duress code, and what the key file gives away.
#![allow(clippy::unwrap_used)]

use flink_store::{
    KeyProtection, Opened, StoreError, change_password, create_database_key, create_lock, has_lock,
    open_lock, replace_after_duress, set_duress_code,
};

fn dir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("flink-lock-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn main_key(d: &std::path::Path, code: &str) -> Option<[u8; 32]> {
    match open_lock(d, Some(code)) {
        Ok(Opened::Main(k)) => Some(*k.expose_secret()),
        _ => None,
    }
}

#[test]
fn password_and_duress_code() {
    let d = dir("both");
    let key = *create_lock(&d, "right password").unwrap().expose_secret();
    let size = std::fs::metadata(d.join("flink.key")).unwrap().len();
    assert!(has_lock(&d));
    assert_eq!(main_key(&d, "right password"), Some(key));
    assert_eq!(
        open_lock(&d, Some("wrong")).err(),
        Some(StoreError::WrongKey)
    );
    assert_eq!(
        open_lock(&d, None).err(),
        Some(StoreError::PassphraseRequired)
    );

    assert_eq!(
        set_duress_code(&d, "wrong", Some("other code"), "Sam").err(),
        Some(StoreError::WrongKey)
    );
    assert_eq!(
        set_duress_code(&d, "right password", Some("right password"), "Sam").err(),
        Some(StoreError::SameCode)
    );
    set_duress_code(&d, "right password", Some("other code"), "Sam").unwrap();
    assert_eq!(
        std::fs::metadata(d.join("flink.key")).unwrap().len(),
        size,
        "the file looks the same with a duress code"
    );
    assert_eq!(main_key(&d, "right password"), Some(key));
    assert!(
        matches!(open_lock(&d, Some("other code")), Ok(Opened::Duress { name }) if name == "Sam")
    );

    // The duress code cannot be used to change anything, and survives a password change.
    assert_eq!(
        change_password(&d, Some("other code"), "x").err(),
        Some(StoreError::WrongKey)
    );
    assert_eq!(
        change_password(&d, Some("right password"), "other code").err(),
        Some(StoreError::SameCode)
    );
    change_password(&d, Some("right password"), "new password").unwrap();
    assert_eq!(main_key(&d, "right password"), None);
    assert_eq!(main_key(&d, "new password"), Some(key));
    assert!(matches!(
        open_lock(&d, Some("other code")),
        Ok(Opened::Duress { .. })
    ));

    // Used: the old key is gone for both codes, and the typed code opens the new account.
    let fresh = *replace_after_duress(&d, "other code")
        .unwrap()
        .expose_secret();
    assert_ne!(fresh, key);
    assert_eq!(main_key(&d, "new password"), None);
    assert_eq!(main_key(&d, "other code"), Some(fresh));
    assert_eq!(std::fs::metadata(d.join("flink.key")).unwrap().len(), size);

    set_duress_code(&d, "other code", Some("third code"), "").unwrap();
    set_duress_code(&d, "other code", None, "").unwrap();
    assert!(open_lock(&d, Some("third code")).is_err());
    std::fs::remove_dir_all(&d).unwrap();
}

#[test]
fn older_key_files_are_converted() {
    let d = dir("old");
    let key = *create_database_key(&d, KeyProtection::PassphraseOnly, Some("old password"))
        .unwrap()
        .expose_secret();
    assert!(has_lock(&d));
    assert!(open_lock(&d, Some("wrong")).is_err());
    assert_eq!(main_key(&d, "old password"), Some(key));
    assert!(
        std::fs::read(d.join("flink.key"))
            .unwrap()
            .starts_with(b"FLKK2")
    );
    assert_eq!(main_key(&d, "old password"), Some(key));
    std::fs::remove_dir_all(&d).unwrap();
}
