use flink_types::hour_of_unix;

use crate::AvailabilityModel;

const BUCKETS: usize = 168;
const ALPHA: f64 = 0.2;

/// 168 hour-of-week buckets, each an exponential moving average of the fraction of time online.
#[derive(Debug, Clone)]
pub struct AvailabilityTable {
    buckets: [f64; BUCKETS],
    seen: [bool; BUCKETS],
}

impl Default for AvailabilityTable {
    fn default() -> Self {
        // Unknown hours count as offline until observed.
        Self {
            buckets: [0.0; BUCKETS],
            seen: [false; BUCKETS],
        }
    }
}

impl AvailabilityTable {
    pub fn mean(&self) -> f64 {
        self.buckets.iter().sum::<f64>() / 168.0
    }
}

/// Coarse level from an online fraction.
pub fn level_of(fraction: f64) -> u8 {
    match fraction {
        f if f >= 0.8 => 3,
        f if f >= 0.5 => 2,
        f if f >= 0.2 => 1,
        _ => 0,
    }
}

impl AvailabilityModel for AvailabilityTable {
    fn observe(&mut self, unix_secs: u64, online: bool) {
        let i = hour_of_unix(unix_secs);
        let sample = if online { 1.0 } else { 0.0 };
        let (Some(b), Some(seen)) = (self.buckets.get_mut(i), self.seen.get_mut(i)) else {
            return;
        };
        // The first observation of an hour initialises it; later ones are averaged.
        *b = if *seen {
            *b * (1.0 - ALPHA) + ALPHA * sample
        } else {
            sample
        };
        *seen = true;
    }

    fn online_probability(&self, hour_of_week: usize) -> f64 {
        self.buckets.get(hour_of_week).copied().unwrap_or(0.0)
    }

    fn level(&self) -> u8 {
        level_of(self.mean())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn learns_daily_pattern() {
        let mut t = AvailabilityTable::default();
        // Online 09:00-17:00 UTC every day for 8 weeks.
        for h in 0..(8 * 168u64) {
            let hod = h % 24;
            t.observe(h * 3600, (9..17).contains(&hod));
        }
        // Monday 10:00 is bucket 10, Monday 03:00 is bucket 3.
        assert!(t.online_probability(10) > 0.8);
        assert!(t.online_probability(3) < 0.05);
        assert_eq!(t.level(), 1);
    }
}
