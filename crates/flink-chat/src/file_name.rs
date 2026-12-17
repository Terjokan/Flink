use crate::strip_unsafe_chars;

/// File names on disk are at most this many characters (spec section 7).
pub const MAX_SAVED_NAME_CHARS: usize = 120;

const RESERVED: [&str; 22] = [
    "con", "prn", "aux", "nul", "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8",
    "com9", "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9",
];

const RISKY: [&str; 24] = [
    "exe", "msi", "bat", "cmd", "ps1", "sh", "app", "dmg", "jar", "js", "vbs", "scr", "lnk",
    "desktop", "com", "pif", "reg", "hta", "wsf", "cpl", "msc", "command", "run", "appimage",
];

/// A received file name made safe to save (spec section 7): no path separators or drive
/// colons, no bidirectional or control characters, no leading dots, no reserved device names,
/// no trailing dots or spaces, at most 120 characters (the extension is kept).
pub fn sanitize_file_name(name: &str) -> String {
    let cleaned: String = strip_unsafe_chars(name, false)
        .chars()
        .map(|c| {
            if matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
                '_'
            } else {
                c
            }
        })
        .collect();
    let trimmed = cleaned
        .trim()
        .trim_start_matches('.')
        .trim_end_matches(['.', ' '])
        .to_owned();
    let (stem, ext) = match trimmed.rsplit_once('.') {
        Some((s, e)) if !s.is_empty() && !e.is_empty() && e.chars().count() <= 16 => {
            (s.to_owned(), Some(e.to_owned()))
        }
        _ => (trimmed.clone(), None),
    };
    let reserved = RESERVED.contains(&stem.to_ascii_lowercase().as_str());
    let stem = if stem.is_empty() {
        "file".to_owned()
    } else if reserved {
        format!("_{stem}")
    } else {
        stem
    };
    let ext_len = ext
        .as_ref()
        .map_or(0, |e| e.chars().count().saturating_add(1));
    let stem: String = stem
        .chars()
        .take(MAX_SAVED_NAME_CHARS.saturating_sub(ext_len))
        .collect();
    match ext {
        Some(e) => format!("{stem}.{e}"),
        None => stem,
    }
}

/// Executable or script types: the UI warns before opening them (spec section 7).
pub fn is_risky_file_type(name: &str) -> bool {
    name.rsplit_once('.')
        .is_some_and(|(_, e)| RISKY.contains(&e.to_ascii_lowercase().as_str()))
}

#[cfg(test)]
#[allow(clippy::case_sensitive_file_extension_comparisons)]
mod tests {
    use super::*;

    #[test]
    fn hostile_names() {
        assert_eq!(sanitize_file_name("../../etc/passwd"), "_.._etc_passwd");
        assert_eq!(
            sanitize_file_name("..\\..\\Windows\\system32\\x.dll"),
            "_.._Windows_system32_x.dll"
        );
        assert_eq!(sanitize_file_name("C:\\boot.ini"), "C__boot.ini");
        assert_eq!(
            sanitize_file_name("invoice\u{202E}gpj.exe"),
            "invoicegpj.exe"
        );
        assert!(is_risky_file_type(&sanitize_file_name(
            "invoice\u{202E}gpj.exe"
        )));
        assert_eq!(sanitize_file_name("CON.txt"), "_CON.txt");
        assert_eq!(sanitize_file_name("nul"), "_nul");
        assert_eq!(sanitize_file_name(".bashrc"), "bashrc");
        assert_eq!(sanitize_file_name("trailing. . ."), "trailing");
        assert_eq!(sanitize_file_name(""), "file");
        assert_eq!(sanitize_file_name("\u{0000}\u{0007}"), "file");
        let long = format!("{}.pdf", "a".repeat(500));
        let s = sanitize_file_name(&long);
        assert_eq!(s.chars().count(), MAX_SAVED_NAME_CHARS);
        assert!(s.ends_with(".pdf"));
        assert!(!is_risky_file_type("photo.jpg"));
        assert!(is_risky_file_type("setup.MSI"));
    }
}
