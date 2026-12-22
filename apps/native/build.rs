//! Puts the icon into the Windows program, and keeps it starting where parts of Windows are
//! missing.
fn main() {
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        embed_resource::compile("flink.rc", embed_resource::NONE)
            .manifest_optional()
            .expect("flink.rc");
        // Windows N comes without Media Foundation: loaded with the first camera, not at the start
        // (`flink-calls` looks for it before).
        for dll in ["mf.dll", "mfplat.dll", "mfreadwrite.dll"] {
            println!("cargo::rustc-link-arg-bins=/DELAYLOAD:{dll}");
        }
        println!("cargo::rustc-link-arg-bins=delayimp.lib");
    }
}
