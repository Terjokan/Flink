/// Removes characters that can disguise text: Unicode bidirectional controls, other control
/// and format characters, and line breaks. Used for display names and file names (spec
/// section 7). Message bodies keep line breaks but lose the rest.
pub fn strip_unsafe_chars(text: &str, keep_newlines: bool) -> String {
    text.chars()
        .filter(|c| {
            if keep_newlines && *c == '\n' {
                return true;
            }
            let bidi = matches!(*c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{200E}' | '\u{200F}' | '\u{061C}');
            let format = matches!(*c, '\u{200B}'..='\u{200D}' | '\u{2060}'..='\u{2064}' | '\u{FEFF}' | '\u{FFF9}'..='\u{FFFB}');
            !(c.is_control() || bidi || format)
        })
        .collect()
}

/// Display names: unsafe characters removed, whitespace collapsed, at most 64 characters.
pub fn sanitize_display_name(name: &str) -> String {
    let cleaned = strip_unsafe_chars(name, false);
    let collapsed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    let short: String = collapsed.chars().take(64).collect();
    if short.is_empty() {
        "?".to_owned()
    } else {
        short
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bidi_and_controls_removed() {
        assert_eq!(
            sanitize_display_name("al\u{202E}ice\u{0007}  bob\n"),
            "alice bob"
        );
        assert_eq!(strip_unsafe_chars("a\u{2066}b\u{200B}c\nd", true), "abc\nd");
        assert_eq!(sanitize_display_name("\u{202E}\u{202E}"), "?");
        assert_eq!(sanitize_display_name(&"x".repeat(100)).chars().count(), 64);
    }
}
