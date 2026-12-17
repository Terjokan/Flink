// Generates Rust types from proto/*.proto with prost-build (needs protoc, see docs/DEPENDENCIES.md).
fn main() -> std::io::Result<()> {
    let protos = [
        "proto/identity.proto",
        "proto/envelope.proto",
        "proto/mailbox.proto",
        "proto/release.proto",
        "proto/registry.proto",
        "proto/chat.proto",
        "proto/net.proto",
        "proto/local.proto",
    ];
    for p in &protos {
        println!("cargo:rerun-if-changed={p}");
    }
    // Plain Vec<u8> for bytes; no maps anywhere (canonical encoding).
    prost_build::Config::new().compile_protos(&protos, &["proto"])
}
