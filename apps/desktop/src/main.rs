//! Flink desktop: a Tauri 2 window around the shared core. The webview gets one IPC command
//! (`core_call`), no plugins, no devtools in release builds; all secrets stay in Rust.
#![forbid(unsafe_code)]
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use flink_desktop::{Computer, Desktop};
use tauri::Manager;

/// Freed memory is overwritten, so closed chats and used keys do not linger in it (D-067).
#[global_allocator]
static MEMORY: zeroizing_alloc::ZeroAlloc<std::alloc::System> =
    zeroizing_alloc::ZeroAlloc(std::alloc::System);

#[tauri::command]
async fn core_call(
    state: tauri::State<'_, Desktop>,
    cmd: String,
    req: serde_json::Value,
) -> Result<serde_json::Value, String> {
    state.call(cmd, req).await
}

fn main() {
    flink_desktop::protect_memory();
    let result = tauri::Builder::default()
        .setup(|app| {
            let data = app.path().app_data_dir()?;
            let downloads = app
                .path()
                .download_dir()
                .unwrap_or_else(|_| data.join("downloads"))
                .join("Flink");
            app.manage(Desktop::start(data, downloads, Computer)?);
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![core_call])
        .run(tauri::generate_context!());
    if let Err(e) = result {
        tracing::error!(event = "desktop.start_failed", error = %e);
        std::process::exit(1);
    }
}
