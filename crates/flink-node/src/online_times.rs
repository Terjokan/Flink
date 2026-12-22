//! When this node is usually online, hour by hour of the week. Senders learn only a coarse
//! level from it and store more copies where members come and go (D-025, D-028).
use std::path::{Path, PathBuf};

use flink_mailbox::{AvailabilityModel as _, AvailabilityTable};

const HOUR: u64 = 3600;
const WEEK_HOURS: usize = 168;

pub(crate) struct OnlineTimes {
    table: AvailabilityTable,
    last_hour: u64,
    file: Option<PathBuf>,
}

impl OnlineTimes {
    /// `mailboxes`: the folder of the mailboxes; the table lies beside it.
    pub fn open(mailboxes: Option<&Path>) -> Self {
        let file = mailboxes.map(|m| m.with_file_name("online-times"));
        let bytes = file.as_ref().and_then(|f| std::fs::read(f).ok());
        let kept = bytes.as_ref().and_then(|b| b.split_first_chunk::<8>());
        let (last_hour, table) = kept
            .and_then(|(h, t)| Some((u64::from_le_bytes(*h), AvailabilityTable::from_bytes(t)?)))
            .unwrap_or_default();
        Self {
            table,
            last_hour,
            file,
        }
    }

    pub fn level(&self) -> u32 {
        self.table.level().into()
    }

    /// Online now; the hours since the last call were spent offline.
    pub fn observe(&mut self, now: u64) {
        let hour = now / HOUR;
        if hour <= self.last_hour {
            return;
        }
        if self.last_hour > 0 {
            let missed = self.last_hour.saturating_add(1)..hour;
            for h in missed.rev().take(WEEK_HOURS) {
                self.table.observe(h.saturating_mul(HOUR), false);
            }
        }
        self.table.observe(now, true);
        self.last_hour = hour;
        if let Some(f) = &self.file {
            let bytes = [&hour.to_le_bytes()[..], &self.table.to_bytes()].concat();
            if let Err(e) = std::fs::write(f, bytes) {
                tracing::warn!(event = "node.online_times_failed", error = %e);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hours_offline_count_after_a_restart() {
        let dir = std::env::temp_dir().join(format!("flink-times-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let mailboxes = dir.join("mailboxes");
        // Two weeks without a break, then one hour a day for twelve weeks.
        let mut t = OnlineTimes::open(Some(&mailboxes));
        for h in 1000..1336 {
            t.observe(h * HOUR);
        }
        assert_eq!(t.level(), 3);
        for day in 0..84 {
            OnlineTimes::open(Some(&mailboxes)).observe((1336 + day * 24) * HOUR);
        }
        assert_eq!(OnlineTimes::open(Some(&mailboxes)).level(), 0);
        let _ = std::fs::remove_dir_all(dir);
    }
}
