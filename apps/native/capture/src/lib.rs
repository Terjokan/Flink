//! One call to Windows that has no safe wrapper, in a crate of its own: the app itself forbids
//! unsafe code.
#![cfg(windows)]

use raw_window_handle::{HasWindowHandle, RawWindowHandle};
use windows_sys::Win32::UI::WindowsAndMessaging::{
    SetWindowDisplayAffinity, WDA_EXCLUDEFROMCAPTURE, WDA_MONITOR, WDA_NONE,
};

/// Whether screenshots, recordings and shared screens leave the window out.
pub fn block(window: &impl HasWindowHandle, on: bool) -> bool {
    let Ok(handle) = window.window_handle() else {
        return false;
    };
    let RawWindowHandle::Win32(h) = handle.as_raw() else {
        return false;
    };
    // SAFETY: the handle is borrowed from a living window; the call only sets a flag of it.
    let set = |how| unsafe { SetWindowDisplayAffinity(h.hwnd.get() as _, how) != 0 };
    match on {
        // Windows before 2004 cannot leave it out, but shows it black.
        true => set(WDA_EXCLUDEFROMCAPTURE) || set(WDA_MONITOR),
        false => set(WDA_NONE),
    }
}
