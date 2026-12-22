// The webview may call exactly one app command (core_call) and no plugin or core API.
fn main() {
    let manifest = tauri_build::AppManifest::new().commands(&["core_call"]);
    if let Err(e) = tauri_build::try_build(tauri_build::Attributes::new().app_manifest(manifest)) {
        println!("cargo::error={e}");
    }
}
