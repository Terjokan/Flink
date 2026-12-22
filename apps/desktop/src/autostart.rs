//! Starting with the computer, for this user only: a file in the autostart folder on Linux, a
//! value under `Run` in the registry on Windows. Flink then starts without a window.
use std::path::Path;

/// Given to the program when the system starts it.
pub const HIDDEN: &str = "--hidden";

#[cfg(windows)]
mod system {
    use super::{HIDDEN, Path};
    use std::os::windows::process::CommandExt;
    use std::process::Command;

    const KEY: &str = r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run";
    const NO_CONSOLE: u32 = 0x0800_0000;

    fn reg(args: &[&str]) -> bool {
        Command::new("reg.exe")
            .args(args)
            .creation_flags(NO_CONSOLE)
            .output()
            .is_ok_and(|o| o.status.success())
    }

    pub fn is_on() -> bool {
        reg(&["query", KEY, "/v", "Flink"])
    }

    pub fn set(program: Option<&Path>) -> bool {
        match program {
            Some(p) => {
                let line = format!("\"{}\" {HIDDEN}", p.display());
                reg(&["add", KEY, "/v", "Flink", "/t", "REG_SZ", "/d", &line, "/f"])
            }
            None => !is_on() || reg(&["delete", KEY, "/v", "Flink", "/f"]),
        }
    }
}

#[cfg(not(windows))]
mod system {
    use super::{Path, desktop_entry};
    use std::path::PathBuf;

    fn file() -> Option<PathBuf> {
        let config = std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute());
        let config = config.or_else(|| Some(std::env::home_dir()?.join(".config")))?;
        Some(config.join("autostart/org.flink.desktop.desktop"))
    }

    pub fn is_on() -> bool {
        file().is_some_and(|f| f.exists())
    }

    pub fn set(program: Option<&Path>) -> bool {
        let Some(file) = file() else { return false };
        let Some(program) = program else {
            return !file.exists() || std::fs::remove_file(file).is_ok();
        };
        let (Some(dir), Some(text)) = (file.parent(), desktop_entry(program)) else {
            return false;
        };
        std::fs::create_dir_all(dir).is_ok() && std::fs::write(&file, text).is_ok()
    }
}

pub use system::{is_on, set};

/// `None` for a path the format cannot carry.
#[cfg(any(not(windows), test))]
fn desktop_entry(program: &Path) -> Option<String> {
    let path = program.to_str().filter(|p| !p.contains(['\n', '\r']))?;
    let mut quoted = String::new();
    for c in path.chars() {
        match c {
            // Escaped for the quoted argument, and the backslash once more for the file.
            '"' | '`' | '$' => quoted.push_str("\\\\"),
            '\\' => quoted.push_str("\\\\\\"),
            '%' => quoted.push('%'),
            _ => {}
        }
        quoted.push(c);
    }
    Some(format!(
        "[Desktop Entry]\nType=Application\nName=Flink\nExec=\"{quoted}\" {HIDDEN}\nTerminal=false\n"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_are_quoted() {
        let line = |p: &str| {
            let text = desktop_entry(Path::new(p)).unwrap_or_default();
            text.lines()
                .find(|l| l.starts_with("Exec="))
                .map(str::to_owned)
        };
        assert_eq!(
            line("/a b/F.AppImage").as_deref(),
            Some("Exec=\"/a b/F.AppImage\" --hidden")
        );
        assert_eq!(
            line("/100%/$x").as_deref(),
            Some("Exec=\"/100%%/\\\\$x\" --hidden")
        );
        assert_eq!(line("/a\nExec=evil"), None);
    }
}
