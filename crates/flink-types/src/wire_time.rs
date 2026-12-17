const SECS_PER_HOUR: u64 = 3600;

/// Rounds a Unix timestamp up to the next full hour and returns it in hours since the epoch.
/// Relays only ever see this coarse value.
pub fn round_up_to_hour(unix_secs: u64) -> u64 {
    unix_secs.div_ceil(SECS_PER_HOUR)
}

/// Hour-of-week bucket 0..168 for a Unix timestamp (Thursday 1970-01-01 00:00 UTC is bucket 72).
pub fn hour_of_unix(unix_secs: u64) -> usize {
    // 1970-01-01 was a Thursday; buckets start on Monday 00:00 UTC.
    let hours = unix_secs / SECS_PER_HOUR;
    let shifted = hours.saturating_add(72);
    usize::try_from(shifted % 168).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounding() {
        assert_eq!(round_up_to_hour(0), 0);
        assert_eq!(round_up_to_hour(1), 1);
        assert_eq!(round_up_to_hour(3600), 1);
        assert_eq!(round_up_to_hour(3601), 2);
    }

    #[test]
    fn hour_of_week() {
        assert_eq!(hour_of_unix(0), 72);
        // Monday 1970-01-05 00:00 UTC
        assert_eq!(hour_of_unix(4 * 86_400), 0);
        assert_eq!(hour_of_unix(4 * 86_400 + 167 * 3600), 167);
    }
}
