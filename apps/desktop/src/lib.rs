//! The desktop shell's core host and command layer, as a library so the command paths can be
//! tested without a window (tests/desktop_flow.rs). The Tauri window lives in main.rs.
#![forbid(unsafe_code)]

pub mod autostart;
mod desktop_calls;
pub mod desktop_commands;
mod desktop_keys;
mod desktop_network;
mod desktop_release;
pub mod desktop_session;
mod desktop_update;
mod desktop_watch;
pub mod instance;
mod os_open;

pub use desktop_session::{Desktop, Host, Job};
pub use desktop_update::UpdateConfig;
pub use desktop_watch::check as check_for_messages;
pub use desktop_watch::is_set as rings_while_locked;
pub use os_open::{Choices, Computer, Device, Notice, NoticeKind};

/// No crash dumps, and other programs of the same user cannot read this process's memory.
pub fn protect_memory() {
    #[cfg(target_os = "linux")]
    {
        use rustix::process::{DumpableBehavior, set_dumpable_behavior};
        if set_dumpable_behavior(DumpableBehavior::NotDumpable).is_err() {
            tracing::warn!(event = "desktop.memory_not_protected");
        }
    }
}
