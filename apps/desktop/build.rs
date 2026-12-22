// The webview may call exactly one app command (core_call) and no plugin or core API.
fn main() {
    #[cfg(feature = "webview")]
    {
        let manifest = tauri_build::AppManifest::new().commands(&["core_call"]);
        let attributes = tauri_build::Attributes::new().app_manifest(manifest);
        if let Err(e) = tauri_build::try_build(attributes) {
            println!("cargo::error={e}");
        }
    }
}
