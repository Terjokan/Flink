//! Versions are `major.minor.patch` numbers; anything else is never newer.

fn parse(v: &str) -> Option<[u32; 3]> {
    let mut parts = v.split('.').map(|p| {
        let digits = !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit());
        digits.then(|| p.parse::<u32>().ok()).flatten()
    });
    let out = [parts.next()??, parts.next()??, parts.next()??];
    parts.next().is_none().then_some(out)
}

/// Whether `offered` is a later version than `installed`.
pub fn is_newer_version(offered: &str, installed: &str) -> bool {
    matches!((parse(offered), parse(installed)), (Some(o), Some(i)) if o > i)
}

#[cfg(test)]
mod tests {
    use super::is_newer_version;

    #[test]
    fn versions() {
        for (offered, installed, newer) in [
            ("0.2.0", "0.1.0", true),
            ("0.10.0", "0.9.9", true),
            ("1.0.0", "0.9.9", true),
            ("0.1.0", "0.1.0", false),
            ("0.0.9", "0.1.0", false),
            ("0.2", "0.1.0", false),
            ("0.2.0-rc1", "0.1.0", false),
            ("+1.2.3", "0.1.0", false),
            ("0.2.0.1", "0.1.0", false),
        ] {
            assert_eq!(is_newer_version(offered, installed), newer, "{offered}");
        }
    }
}
