// The key ceremony with the real binary: nine holders run keygen, the coordinator builds the
// set, a manifest is made from JSON, five holders sign, the signatures are combined and the
// result verifies; four signatures do not; a wrong passphrase signs nothing.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::too_many_lines
)]

use std::path::{Path, PathBuf};
use std::process::Command;

const PASS: &str = "holder passphrase for the test";

fn run(dir: &Path, args: &[&str], pass: &str) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_ceremony"))
        .args(args)
        .current_dir(dir)
        .env("FLINK_CEREMONY_PASSPHRASE", pass)
        .env("FLINK_CEREMONY_YES", "1")
        .output()
        .unwrap();
    (
        out.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

fn ok(dir: &Path, args: &[&str]) -> String {
    let (good, text) = run(dir, args, PASS);
    assert!(good, "{args:?}: {text}");
    text
}

#[test]
fn ceremony_end_to_end() {
    let dir: PathBuf = std::env::temp_dir().join(format!("flink-ceremony-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    assert!(
        !run(&dir, &["keygen", "short"], "too short").0,
        "short passphrases are refused"
    );
    let mut pubs = Vec::new();
    for i in 0..9 {
        ok(&dir, &["keygen", &format!("holder{i}")]);
        pubs.push(format!("holder{i}/master.pub.json"));
    }
    assert!(
        !run(&dir, &["keygen", "holder0"], PASS).0,
        "never overwrites a key"
    );
    let mut args = vec!["make-set", "0", "keys.json"];
    args.extend(pubs.iter().map(String::as_str));
    ok(&dir, &args);

    std::fs::write(dir.join("app.bin"), b"release artifact bytes").unwrap();
    std::fs::write(
        dir.join("manifest.json"),
        r#"{ "manifest_counter": 1, "created_at": 1800000000, "expires_at": 1900000000, "app_version": "0.1.0",
             "master_set_id": 0,
             "artifacts": [{ "platform": "linux-x86_64", "urls": ["https://example.invalid/app.bin"], "file": "app.bin" }] }"#,
    )
    .unwrap();
    let summary = ok(&dir, &["make-manifest", "manifest.json", "manifest.pb"]);
    assert!(summary.contains("sha256"), "{summary}");

    for i in 0..5 {
        ok(
            &dir,
            &[
                "sign-manifest",
                &format!("holder{i}/master.key"),
                "keys.json",
                "manifest.pb",
                &format!("sig{i}"),
            ],
        );
    }
    let (bad, text) = run(
        &dir,
        &[
            "sign-manifest",
            "holder5/master.key",
            "keys.json",
            "manifest.pb",
            "sig5",
        ],
        "wrong passphrase!!",
    );
    assert!(!bad && text.contains("wrong passphrase"), "{text}");
    assert!(!dir.join("sig5").exists());

    ok(
        &dir,
        &[
            "combine",
            "manifest",
            "manifest.pb",
            "four.signed",
            "sig0",
            "sig1",
            "sig2",
            "sig3",
        ],
    );
    let (valid, text) = run(&dir, &["verify-manifest", "keys.json", "four.signed"], PASS);
    assert!(!valid && text.contains("INVALID"), "{text}");
    ok(
        &dir,
        &[
            "combine",
            "manifest",
            "manifest.pb",
            "five.signed",
            "sig0",
            "sig1",
            "sig2",
            "sig3",
            "sig4",
        ],
    );
    let text = ok(&dir, &["verify-manifest", "keys.json", "five.signed"]);
    assert!(text.starts_with("VALID"), "{text}");
    // The same signature five times counts once.
    ok(
        &dir,
        &[
            "combine",
            "manifest",
            "manifest.pb",
            "dup.signed",
            "sig0",
            "sig0",
            "sig0",
            "sig0",
            "sig0",
        ],
    );
    assert!(!run(&dir, &["verify-manifest", "keys.json", "dup.signed"], PASS).0);

    // A key from another set cannot sign for this one.
    ok(&dir, &["keygen", "outsider"]);
    let (signed, text) = run(
        &dir,
        &[
            "sign-manifest",
            "outsider/master.key",
            "keys.json",
            "manifest.pb",
            "sigx",
        ],
        PASS,
    );
    assert!(
        !signed && text.contains("not in the given master set"),
        "{text}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
