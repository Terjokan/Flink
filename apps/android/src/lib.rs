//! Flink for Android: the core, commands and UI of the desktop app in an Android window. The
//! webview gets the same single command; what only Android can do is in `DevicePlugin.kt`.
use std::path::{Path, PathBuf};

use flink_desktop::{Choices, Desktop, Device, Notice, NoticeKind};
use serde_json::{Value, json};
use tauri::Manager;

/// Freed memory is overwritten, as on the desktop (D-067).
#[global_allocator]
static MEMORY: zeroizing_alloc::ZeroAlloc<std::alloc::System> =
    zeroizing_alloc::ZeroAlloc(std::alloc::System);

#[tauri::command]
async fn core_call(
    state: tauri::State<'_, Desktop>,
    cmd: String,
    req: Value,
) -> Result<Value, String> {
    state.call(cmd, req).await
}

#[cfg(target_os = "android")]
type Handle = tauri::plugin::PluginHandle<tauri::Wry>;

/// Calls into `DevicePlugin.kt`. The webview has no permission to call it.
struct Phone {
    #[cfg(target_os = "android")]
    plugin: Handle,
}

impl Phone {
    #[cfg(target_os = "android")]
    fn ask(&self, what: &str, args: Value) -> Option<Value> {
        self.plugin
            .run_mobile_plugin(what, args)
            .inspect_err(|e| tracing::warn!(event = "android.call_failed", what, error = %e))
            .ok()
    }

    #[cfg(not(target_os = "android"))]
    #[allow(clippy::unused_self)]
    fn ask(&self, _: &str, _: Value) -> Option<Value> {
        None
    }
}

impl Device for Phone {
    fn is_phone(&self) -> bool {
        true
    }

    fn notify(&self, n: &Notice) {
        let kind = match n.kind {
            NoticeKind::Message => "message",
            NoticeKind::Request => "request",
            NoticeKind::Call => "call",
        };
        self.ask("notify", json!({ "kind": kind, "name": n.name }));
    }

    fn apply(&self, c: &Choices) {
        let wanted = json!({
            "notify": c.notify,
            "background": c.background,
            "blockCapture": c.block_capture,
        });
        self.ask("apply", wanted);
    }

    /// The installed APK. Android keeps it unchanged, so it can be passed on to others.
    fn installed(&self) -> Option<PathBuf> {
        let answer = self.ask("program", json!({}))?;
        Some(PathBuf::from(answer.get("path")?.as_str()?)).filter(|p| p.is_file())
    }

    fn open_url(&self, url: &str) -> bool {
        self.ask("openUrl", json!({ "target": url })).is_some()
    }

    fn open_file(&self, path: &Path) -> bool {
        self.ask("openFile", json!({ "target": path })).is_some()
    }

    fn install(&self, update: &Path) -> Option<bool> {
        Some(self.ask("install", json!({ "target": update })).is_some())
    }
}

fn plugin() -> tauri::plugin::TauriPlugin<tauri::Wry> {
    tauri::plugin::Builder::new("device")
        .setup(|app, api| {
            #[cfg(target_os = "android")]
            let phone = Phone {
                plugin: api.register_android_plugin("org.flink.app", "DevicePlugin")?,
            };
            #[cfg(not(target_os = "android"))]
            let phone = {
                let _ = api;
                Phone {}
            };
            let data = app.path().app_data_dir()?;
            let downloads = app
                .path()
                .download_dir()
                .unwrap_or_else(|_| data.join("downloads"))
                .join("Flink");
            app.manage(Desktop::start(data, downloads, phone)?);
            Ok(())
        })
        .build()
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    #[cfg(target_os = "android")]
    flink_ring::link();
    let result = tauri::Builder::default()
        .plugin(plugin())
        .invoke_handler(tauri::generate_handler![core_call])
        .run(tauri::generate_context!());
    if let Err(e) = result {
        tracing::error!(event = "android.start_failed", error = %e);
    }
}
