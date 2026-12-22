//! Links the libvpx that `scripts/vpx.sh` built.
use std::path::PathBuf;

fn main() {
    println!("cargo::rerun-if-env-changed=FLINK_VPX_DIR");
    let system = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let dir = std::env::var_os("FLINK_VPX_DIR").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("../../../target/vpx/{system}")),
        PathBuf::from,
    );
    println!("cargo::rerun-if-changed={}", dir.join("done").display());
    assert!(
        dir.join("done").exists(),
        "libvpx is not built yet: run scripts/vpx.sh {system}"
    );
    println!("cargo::rustc-link-search=native={}", dir.display());
    println!("cargo::rustc-link-lib=static=vpx");
    if system == "linux" {
        println!("cargo::rustc-link-lib=m");
    }
}
