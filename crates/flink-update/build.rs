// Pins the production master set (master/keys.json, or FLINK_MASTER_KEYS_FILE) into the build
// and refuses a release build whose set contains any key of the test set in testdata/ (spec
// section 6, "Test keys"). Debug builds may use the test set (tests).
use std::path::PathBuf;

fn keys_of(json: &str) -> Vec<String> {
    // Every 64+ hex-digit string in the file is key material (ed25519 and ml_dsa_65 fields).
    let mut out = Vec::new();
    let mut cur = String::new();
    for c in json.chars() {
        if c.is_ascii_hexdigit() {
            cur.push(c.to_ascii_lowercase());
        } else {
            if cur.len() >= 64 {
                out.push(std::mem::take(&mut cur));
            }
            cur.clear();
        }
    }
    out
}

fn main() {
    let root = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap_or_default()).join("../..");
    let keys_file = std::env::var("FLINK_MASTER_KEYS_FILE")
        .map_or_else(|_| root.join("master/keys.json"), PathBuf::from);
    let test_file = root.join("testdata/master_test_keys.json");
    println!("cargo::rerun-if-env-changed=FLINK_MASTER_KEYS_FILE");
    println!("cargo::rerun-if-changed={}", keys_file.display());
    println!("cargo::rerun-if-changed={}", test_file.display());
    let Ok(pinned) = std::fs::read_to_string(&keys_file) else {
        println!(
            "cargo::error=cannot read the master key set {}",
            keys_file.display()
        );
        return;
    };
    let release = std::env::var("PROFILE").is_ok_and(|p| p == "release");
    if release {
        let test_keys = std::fs::read_to_string(&test_file)
            .map(|t| keys_of(&t))
            .unwrap_or_default();
        let pinned_keys = keys_of(&pinned);
        if pinned_keys.iter().any(|k| test_keys.contains(k)) {
            println!(
                "cargo::error=release build refused: the pinned master set contains keys of the test set in testdata/"
            );
            return;
        }
        if pinned_keys.is_empty() {
            println!(
                "cargo::warning=the pinned master set is empty (no key ceremony yet): this build accepts no manifest"
            );
        }
    }
    let out = PathBuf::from(std::env::var("OUT_DIR").unwrap_or_default()).join("master_keys.json");
    if std::fs::write(&out, pinned).is_err() {
        println!("cargo::error=cannot write {}", out.display());
    }
}
