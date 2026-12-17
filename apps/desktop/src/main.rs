//! Flink desktop: a Tauri 2 window around the shared core. The webview gets one IPC command
//! (`core_call`), no plugins, no devtools in release builds; all secrets stay in Rust.
#![forbid(unsafe_code)]
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use flink_desktop::{Desktop, Job};
use tauri::Manager;

#[tauri::command]
async fn core_call(
    state: tauri::State<'_, Desktop>,
    cmd: String,
    req: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let (reply, answer) = tokio::sync::oneshot::channel();
    let failed = || flink_ui_bridge::UiError::Failed.code().to_owned();
    state
        .jobs
        .send(Job { cmd, req, reply })
        .await
        .map_err(|_| failed())?;
    answer
        .await
        .map_err(|_| failed())?
        .map_err(|e| e.code().to_owned())
}

fn main() {
    let result = tauri::Builder::default()
        .setup(|app| {
            let data = app.path().app_data_dir()?;
            let downloads = app
                .path()
                .download_dir()
                .unwrap_or_else(|_| data.join("downloads"))
                .join("Flink");
            app.manage(Desktop::start(data, downloads)?);
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![core_call])
        .run(tauri::generate_context!());
    if let Err(e) = result {
        tracing::error!(event = "desktop.start_failed", error = %e);
        std::process::exit(1);
    }
}
