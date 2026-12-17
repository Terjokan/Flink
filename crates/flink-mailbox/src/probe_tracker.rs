use std::collections::HashMap;
use std::hash::Hash;

use crate::availability_table::level_of;

const PING_ALPHA: f64 = 0.02;

/// What other nodes measured about a holder. A node's reputation is measured by probes,
/// never by what it claims (spec section 7).
#[derive(Debug, Clone, Copy)]
struct ProbeRecord {
    claimed: u8,
    success: f64,
    probes: u32,
    failed_challenge: bool,
}

/// Effective availability levels of other nodes, from pings and storage challenges.
#[derive(Debug, Default)]
pub struct ProbeTracker<N: Eq + Hash> {
    records: HashMap<N, ProbeRecord>,
}

impl<N: Eq + Hash + Clone> ProbeTracker<N> {
    pub fn new() -> Self {
        Self {
            records: HashMap::new(),
        }
    }

    pub fn set_claimed(&mut self, node: &N, level: u8) {
        let r = self.records.entry(node.clone()).or_insert(ProbeRecord {
            claimed: level,
            success: 0.5,
            probes: 0,
            failed_challenge: false,
        });
        r.claimed = level.min(3);
    }

    /// A ping answered (`true`) or not.
    pub fn record_ping(&mut self, node: &N, answered: bool) {
        let r = self.records.entry(node.clone()).or_insert(ProbeRecord {
            claimed: 0,
            success: 0.5,
            probes: 0,
            failed_challenge: false,
        });
        // Slow average (about two days of hourly pings), so the level reflects availability
        // over the day, not the time of the last few probes.
        r.success = r.success * (1.0 - PING_ALPHA) + if answered { PING_ALPHA } else { 0.0 };
        r.probes = r.probes.saturating_add(1);
    }

    /// The node was online but could not prove it stores an envelope it accepted.
    pub fn record_failed_challenge(&mut self, node: &N) {
        let r = self.records.entry(node.clone()).or_insert(ProbeRecord {
            claimed: 0,
            success: 0.0,
            probes: 0,
            failed_challenge: false,
        });
        r.failed_challenge = true;
    }

    /// Level used for holder selection: the claim, lowered by measured availability; zero
    /// after a failed storage challenge.
    pub fn effective_level(&self, node: &N) -> u8 {
        let Some(r) = self.records.get(node) else {
            return 0;
        };
        if r.failed_challenge {
            return 0;
        }
        if r.probes < 5 {
            return r.claimed.min(1);
        }
        r.claimed.min(level_of(r.success))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lies_are_capped_by_probes() {
        let mut t = ProbeTracker::new();
        t.set_claimed(&1u32, 3);
        for _ in 0..300 {
            t.record_ping(&1, false);
        }
        assert_eq!(t.effective_level(&1), 0);
        t.set_claimed(&2u32, 3);
        for _ in 0..300 {
            t.record_ping(&2, true);
        }
        assert_eq!(t.effective_level(&2), 3);
        t.record_failed_challenge(&2);
        assert_eq!(t.effective_level(&2), 0);
    }
}
