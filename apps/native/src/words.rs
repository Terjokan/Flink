//! The texts and icons of the browser UI, built into the program: one source for both.
use std::collections::HashMap;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

type Words = HashMap<String, String>;
static GERMAN: AtomicBool = AtomicBool::new(false);

fn words(german: bool) -> &'static Words {
    static EN: OnceLock<Words> = OnceLock::new();
    static DE: OnceLock<Words> = OnceLock::new();
    let read = |s: &str| serde_json::from_str(s).unwrap_or_default();
    if german {
        DE.get_or_init(|| read(include_str!("../../../ui/i18n/de.json")))
    } else {
        EN.get_or_init(|| read(include_str!("../../../ui/i18n/en.json")))
    }
}

/// `saved` is the setting; empty means the language of the system.
pub fn set_lang(saved: &str) {
    let system = || {
        ["LC_ALL", "LC_MESSAGES", "LANG"]
            .iter()
            .find_map(|k| std::env::var(k).ok().filter(|v| !v.is_empty()))
            .is_some_and(|v| v.to_lowercase().starts_with("de"))
    };
    let german = match saved {
        "de" => true,
        "en" => false,
        _ => system(),
    };
    GERMAN.store(german, Ordering::Relaxed);
}

pub fn is_german() -> bool {
    GERMAN.load(Ordering::Relaxed)
}

pub fn t(key: &str) -> String {
    words(is_german())
        .get(key)
        .or_else(|| words(false).get(key))
        .cloned()
        .unwrap_or_else(|| key.to_owned())
}

/// Fills `{name}` places in one pass, so a value that looks like a place stays as it is.
pub fn tf(key: &str, vars: &[(&str, &str)]) -> String {
    let text = t(key);
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_str();
    while let Some(start) = rest.find('{') {
        let (before, tail) = rest.split_at(start);
        out.push_str(before);
        let Some(end) = tail.find('}') else {
            rest = tail;
            break;
        };
        match vars.iter().find(|(k, _)| *k == &tail[1..end]) {
            Some((_, v)) => out.push_str(v),
            None => out.push_str(&tail[..=end]),
        }
        rest = &tail[end + 1..];
    }
    out.push_str(rest);
    out
}

/// The SVG of an icon from the browser UI's `index.html`.
pub fn icon_svg(name: &str) -> &'static [u8] {
    static ICONS: OnceLock<HashMap<String, Vec<u8>>> = OnceLock::new();
    ICONS
        .get_or_init(|| {
            include_str!("../../../ui/index.html")
                .lines()
                .filter_map(|line| {
                    let (_, rest) = line.split_once("<svg id=\"icon-")?;
                    let (name, rest) = rest.split_once('"')?;
                    let (_, body) = rest.split_once('>')?;
                    let svg = format!(
                        "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 24 24\" \
                         fill=\"none\" stroke=\"#000\" stroke-width=\"1.8\" \
                         stroke-linecap=\"round\" stroke-linejoin=\"round\">{}",
                        body.replace("currentColor", "#000")
                    );
                    Some((name.to_owned(), svg.into_bytes()))
                })
                .collect()
        })
        .get(name)
        .map_or(&[], Vec::as_slice)
}

/// Removes invisible control characters that could turn or hide text from other people.
pub fn clean(s: &str) -> String {
    s.chars()
        .filter(|c| {
            !matches!(c, '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
                && (!c.is_control() || matches!(c, '\n' | '\t'))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[core::prelude::v1::test]
    fn values_are_not_filled_again() {
        assert_eq!(tf("list.you", &[("text", "{text}")]).matches("{text}").count(), 1);
    }

    #[core::prelude::v1::test]
    fn every_icon_is_complete() {
        for name in ["flink", "users", "send", "gear", "lock"] {
            let svg = String::from_utf8_lossy(icon_svg(name)).into_owned();
            assert!(svg.trim_end().ends_with("</svg>"), "{name}");
        }
    }

    #[core::prelude::v1::test]
    fn hidden_characters_go() {
        assert_eq!(clean("a\u{202e}b\nc\u{0}"), "ab\nc");
    }
}
