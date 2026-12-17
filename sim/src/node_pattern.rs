use rand::Rng;
use rand::rngs::StdRng;

/// Daily online pattern of one simulated node, with day-to-day variation.
#[derive(Debug, Clone)]
pub struct NodePattern {
    start_minute: u32,
    duration_minutes: u32,
    /// Per-day jitter and absence, drawn once per day.
    day_shift: Vec<(i32, i32, bool)>,
}

pub const MINUTES_PER_DAY: u32 = 24 * 60;

impl NodePattern {
    /// `short`: online less than 4 hours a day (30% of nodes in the spec scenario).
    pub fn create(rng: &mut StdRng, short: bool, always_on: bool, days: usize) -> Self {
        let duration_minutes = if always_on {
            MINUTES_PER_DAY
        } else if short {
            rng.random_range(30..240)
        } else {
            rng.random_range(240..(22 * 60))
        };
        let start_minute = rng.random_range(0..MINUTES_PER_DAY);
        let day_shift = (0..days)
            .map(|_| {
                if always_on {
                    (0, 0, false)
                } else {
                    // +-60 min start, +-60 min duration, 5% of days fully offline.
                    (
                        rng.random_range(-60..=60),
                        rng.random_range(-60..=60),
                        rng.random_bool(0.05),
                    )
                }
            })
            .collect();
        Self {
            start_minute,
            duration_minutes,
            day_shift,
        }
    }

    pub fn online(&self, minute: u64) -> bool {
        let day = usize::try_from(minute / u64::from(MINUTES_PER_DAY)).unwrap_or(usize::MAX);
        let mod_min = i64::try_from(minute % u64::from(MINUTES_PER_DAY)).unwrap_or(0);
        let check = |d: usize, offset: i64| -> bool {
            let Some((ds, dd, absent)) = self.day_shift.get(d) else {
                return false;
            };
            if *absent {
                return false;
            }
            let start = i64::from(self.start_minute) + i64::from(*ds);
            let dur = (i64::from(self.duration_minutes) + i64::from(*dd))
                .clamp(10, i64::from(MINUTES_PER_DAY));
            let t = mod_min + offset;
            t >= start && t < start + dur
        };
        // A window can start on the previous day and run past midnight.
        check(day, 0) || (day > 0 && check(day - 1, i64::from(MINUTES_PER_DAY)))
    }

    pub fn nominal_hours_per_day(&self) -> f64 {
        f64::from(self.duration_minutes) / 60.0
    }
}
