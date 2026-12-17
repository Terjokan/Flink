//! The desktop shell's core host and command layer, as a library so the command paths can be
//! tested without a window (tests/desktop_flow.rs). The Tauri window lives in main.rs.
#![forbid(unsafe_code)]

mod desktop_calls;
pub mod desktop_commands;
pub mod desktop_session;
mod desktop_update;
mod os_open;

pub use desktop_session::{Desktop, Host, Job};
