use std::collections::HashMap;
use std::hash::Hash;
use std::time::Instant;

use libp2p::PeerId;

/// Token bucket per peer (or per address), with a bounded number of tracked ones.
pub struct PeerRateLimiter<K = PeerId> {
    capacity: f64,
    refill_per_sec: f64,
    max_peers: usize,
    buckets: HashMap<K, (f64, Instant)>,
}

impl<K: Copy + Eq + Hash> PeerRateLimiter<K> {
    pub fn new(capacity: u32, refill_per_sec: u32, max_peers: usize) -> Self {
        Self {
            capacity: f64::from(capacity),
            refill_per_sec: f64::from(refill_per_sec),
            max_peers,
            buckets: HashMap::new(),
        }
    }

    pub fn try_take(&mut self, peer: K, now: Instant) -> bool {
        if !self.buckets.contains_key(&peer) && self.buckets.len() >= self.max_peers {
            // Forget the stalest peer; bounded memory beats perfect fairness.
            if let Some(oldest) = self
                .buckets
                .iter()
                .min_by_key(|(_, (_, t))| *t)
                .map(|(p, _)| *p)
            {
                self.buckets.remove(&oldest);
            }
        }
        let (tokens, last) = self.buckets.entry(peer).or_insert((self.capacity, now));
        let elapsed = now.saturating_duration_since(*last).as_secs_f64();
        *tokens = (*tokens + elapsed * self.refill_per_sec).min(self.capacity);
        *last = now;
        if *tokens >= 1.0 {
            *tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn bucket_refills() {
        let mut l = PeerRateLimiter::new(3, 1, 10);
        let p = PeerId::random();
        let t = Instant::now();
        assert!(l.try_take(p, t) && l.try_take(p, t) && l.try_take(p, t));
        assert!(!l.try_take(p, t));
        assert!(l.try_take(p, t + Duration::from_secs(1)));
    }
}
