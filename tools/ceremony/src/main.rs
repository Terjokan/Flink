//! ceremony: the offline key ceremony tool (spec section 6). No network code is compiled in
//! (scripts/check_release_keys.sh checks the dependency tree). See docs/KEY_HOLDER_GUIDE.md.
//!
//!   ceremony keygen <out dir>                         new master key: master.pub.json, master.key
//!   ceremony make-set <set id> <out keys.json> <master.pub.json>...  the nine public keys
//!   ceremony make-manifest <manifest.json> <out manifest.pb>
//!   ceremony sign-manifest <master.key> <keys.json> <manifest.pb> <out .sig>
//!   ceremony make-rotation <keys.json> <new keys.json> <created_at> <out rotation.pb>
//!   ceremony rotate <master.key> <keys.json> <rotation.pb> <out .sig>
//!   ceremony combine <manifest|rotation> <body .pb> <out .signed> <.sig>...
//!   ceremony verify-manifest <keys.json> <.signed>
//!
//! The passphrase of a master.key file is read from standard input (or from
//! FLINK_CEREMONY_PASSPHRASE for scripted test runs). Signing asks for confirmation unless
//! FLINK_CEREMONY_YES=1.
#![forbid(unsafe_code)]

mod ceremony_commands;
mod manifest_input;
mod master_key_file;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match ceremony_commands::run(&args) {
        Ok(msg) => println!("{msg}"),
        Err(e) => {
            eprintln!("ceremony: {e}");
            std::process::exit(1);
        }
    }
}
