//! Puts the icon into the Windows program.
fn main() {
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        embed_resource::compile("flink.rc", embed_resource::NONE)
            .manifest_optional()
            .expect("flink.rc");
    }
}
