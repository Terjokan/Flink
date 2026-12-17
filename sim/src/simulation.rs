use std::collections::HashMap;

use flink_mailbox::{AvailabilityModel, AvailabilityTable, ProbeTracker, select_holders};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::node_pattern::{MINUTES_PER_DAY, NodePattern};

const TICK: u64 = 10;
const BUCKETS: [u64; 5] = [256, 1024, 4096, 16_384, 65_536];
const CANDIDATES: usize = 160;

/// Parameters of one simulation run.
#[derive(Debug, Clone)]
pub struct SimConfig {
    pub nodes: usize,
    pub messages: usize,
    pub malicious_fraction: f64,
    pub short_fraction: f64,
    pub always_on_fraction: f64,
    /// Permanent departures per day (fraction of nodes), replaced by new nodes.
    pub departures_per_day: f64,
    /// Force this many copies (spec scenario "20% malicious, 9 copies"); None = adaptive 5..9.
    pub forced_copies: Option<usize>,
    pub node_quota: u64,
    pub seed: u64,
}

/// What the run measured.
#[derive(Debug, Clone, Default)]
pub struct SimReport {
    pub lost_no_honest_copy: usize,
    pub lost_no_overlap: usize,
    pub messages: usize,
    pub delivered: usize,
    pub lost: usize,
    pub max_storage_ratio: f64,
    pub quota_refusals: usize,
    pub repairs: usize,
    pub replacements: usize,
    pub repairs_within_hour: usize,
    pub repair_minutes_p50: u64,
    pub repair_minutes_p95: u64,
    pub mean_copies: f64,
    pub short_node_fraction: f64,
}

struct SimNode {
    id: u64,
    pattern: NodePattern,
    malicious: bool,
    joined: u64,
    dead_at: Option<u64>,
    table: AvailabilityTable,
    stored: u64,
    quota: u64,
}

#[derive(Clone)]
#[allow(clippy::struct_excessive_bools, reason = "simulation state flags")]
struct Holder {
    node: usize,
    has_copy: bool,
    pending: bool,
    /// Minute the holder disappeared, until a replacement copy exists.
    lost_since: Option<u64>,
    missed: u32,
    replaced: bool,
    ever_copy: bool,
}

struct Message {
    sender: usize,
    mailbox: u64,
    recipient: usize,
    size: u64,
    send_at: u64,
    expires: u64,
    holders: Vec<Holder>,
    target: usize,
    /// Start of a period with fewer than 5 live copies after a holder disappeared.
    under_since: Option<u64>,
    delivered: bool,
    sent: bool,
    done: bool,
}

pub struct Simulation {
    cfg: SimConfig,
    rng: StdRng,
    nodes: Vec<SimNode>,
    online: Vec<bool>,
    tracker: ProbeTracker<usize>,
    sorted: Vec<(u64, usize)>,
    messages: Vec<Message>,
    report: SimReport,
    repair_times: Vec<u64>,
    copies_total: usize,
    repairs_done: usize,
}

impl Simulation {
    pub fn create(cfg: SimConfig) -> Self {
        let mut rng = StdRng::seed_from_u64(cfg.seed);
        let total_days = 7 + 7 + 15;
        let nodes: Vec<SimNode> = (0..cfg.nodes)
            .map(|_| Self::new_node(&mut rng, &cfg, 0, total_days))
            .collect();
        let mut sim = Self {
            online: vec![false; nodes.len()],
            nodes,
            tracker: ProbeTracker::new(),
            sorted: Vec::new(),
            messages: Vec::new(),
            report: SimReport::default(),
            repair_times: Vec::new(),
            copies_total: 0,
            repairs_done: 0,
            rng,
            cfg,
        };
        sim.rebuild_sorted(0);
        sim
    }

    fn new_node(rng: &mut StdRng, cfg: &SimConfig, now: u64, days: usize) -> SimNode {
        let r: f64 = rng.random();
        let always = r < cfg.always_on_fraction;
        let short = !always && r < cfg.always_on_fraction + cfg.short_fraction;
        let malicious = rng.random_bool(cfg.malicious_fraction);
        // A third of nodes run with a small quota, so quota limits are exercised.
        let quota = if rng.random_bool(0.33) {
            1 << 20
        } else {
            cfg.node_quota
        };
        SimNode {
            id: rng.random(),
            pattern: NodePattern::create(rng, short, always, days),
            malicious,
            joined: now,
            dead_at: None,
            table: AvailabilityTable::default(),
            stored: 0,
            quota,
        }
    }

    fn rebuild_sorted(&mut self, now: u64) {
        self.sorted = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(_, n)| n.dead_at.is_none_or(|d| d > now))
            .map(|(i, n)| (n.id, i))
            .collect();
        self.sorted.sort_unstable();
    }

    fn alive(&self, i: usize, now: u64) -> bool {
        self.nodes[i].dead_at.is_none_or(|d| d > now) && self.nodes[i].joined <= now
    }

    /// Alive nodes closest to `key` by XOR, from a numeric neighbourhood (close in XOR means
    /// sharing the high bits, which are also close numerically).
    fn candidates(&self, key: u64) -> Vec<usize> {
        let pos = self.sorted.partition_point(|(id, _)| *id < key);
        let lo = pos.saturating_sub(4 * CANDIDATES);
        let hi = (pos + 4 * CANDIDATES).min(self.sorted.len());
        let mut near: Vec<(u64, usize)> = self.sorted[lo..hi]
            .iter()
            .map(|(id, i)| (id ^ key, *i))
            .collect();
        near.sort_unstable();
        near.into_iter().take(CANDIDATES).map(|(_, i)| i).collect()
    }

    fn levels(&self, cands: &[usize]) -> Vec<u8> {
        cands
            .iter()
            .map(|c| self.tracker.effective_level(c))
            .collect()
    }

    fn try_store(&mut self, node: usize, size: u64) -> bool {
        let n = &mut self.nodes[node];
        if n.stored + size > n.quota {
            self.report.quota_refusals += 1;
            return false;
        }
        n.stored += size;
        let ratio = n.stored as f64 / n.quota as f64;
        if ratio > self.report.max_storage_ratio {
            self.report.max_storage_ratio = ratio;
        }
        true
    }

    fn free(&mut self, node: usize, size: u64) {
        self.nodes[node].stored = self.nodes[node].stored.saturating_sub(size);
    }

    fn schedule_messages(&mut self) {
        let window_start = 7 * u64::from(MINUTES_PER_DAY);
        let window = 7 * u64::from(MINUTES_PER_DAY);
        let ttl = 14 * u64::from(MINUTES_PER_DAY);
        let mut tries = 0;
        while self.messages.len() < self.cfg.messages && tries < self.cfg.messages * 20 {
            tries += 1;
            let recipient = self.rng.random_range(0..self.nodes.len());
            let send_at = window_start + self.rng.random_range(0..window) / TICK * TICK;
            // Spec: recipients come online at least once within 14 days (and stay in the network).
            let comes_online =
                (0..ttl / 60).any(|h| self.nodes[recipient].pattern.online(send_at + h * 60 + 30));
            if !comes_online {
                continue;
            }
            let size = BUCKETS[self.rng.random_range(0..BUCKETS.len())];
            self.messages.push(Message {
                sender: usize::MAX,
                mailbox: self.rng.random(),
                recipient,
                size,
                send_at,
                expires: send_at + ttl,
                holders: Vec::new(),
                target: 0,
                under_since: None,
                delivered: false,
                sent: false,
                done: false,
            });
        }
        // Recipients are people's devices that stay; holders can leave.
        for m in &self.messages {
            self.nodes[m.recipient].dead_at = None;
        }
    }

    pub fn run(mut self) -> SimReport {
        let total_minutes = 29 * u64::from(MINUTES_PER_DAY);
        self.schedule_messages();
        let recipients: std::collections::HashSet<usize> =
            self.messages.iter().map(|m| m.recipient).collect();
        let mut t = 0u64;
        while t < total_minutes {
            if t.is_multiple_of(u64::from(MINUTES_PER_DAY)) && t > 0 {
                self.churn(t, &recipients);
            }
            for i in 0..self.nodes.len() {
                self.online[i] = self.alive(i, t) && self.nodes[i].pattern.online(t);
            }
            if t.is_multiple_of(60) {
                self.hourly_observation(t);
            }
            self.step_messages(t);
            t += TICK;
        }
        self.finish()
    }

    fn churn(&mut self, now: u64, keep: &std::collections::HashSet<usize>) {
        let leaving = (self.nodes.len() as f64 * self.cfg.departures_per_day) as usize;
        for _ in 0..leaving {
            let i = self.rng.random_range(0..self.nodes.len());
            if keep.contains(&i) || self.nodes[i].dead_at.is_some() {
                continue;
            }
            // Leaves at a random time during the day.
            self.nodes[i].dead_at =
                Some(now + self.rng.random_range(0..u64::from(MINUTES_PER_DAY)) / TICK * TICK);
            let cfg = self.cfg.clone();
            let newcomer = Self::new_node(&mut self.rng, &cfg, now, 30);
            self.nodes.push(newcomer);
            self.online.push(false);
        }
        self.rebuild_sorted(now);
    }

    fn hourly_observation(&mut self, now: u64) {
        for i in 0..self.nodes.len() {
            if !self.alive(i, now) {
                continue;
            }
            let on = self.online[i];
            self.nodes[i].table.observe(now * 60, on);
            // Honest nodes publish their real level; malicious nodes always claim the best.
            let claimed = if self.nodes[i].malicious {
                3
            } else {
                self.nodes[i].table.level()
            };
            self.tracker.set_claimed(&i, claimed);
            // Two random peers ping each node every hour.
            self.tracker.record_ping(&i, on);
            self.tracker.record_ping(&i, on);
        }
    }

    fn step_messages(&mut self, now: u64) {
        for mi in 0..self.messages.len() {
            if self.messages[mi].done {
                continue;
            }
            if !self.messages[mi].sent {
                if self.messages[mi].send_at == now {
                    self.send(mi, now);
                }
                continue;
            }
            self.replicate(mi, now);
            self.deliver(mi, now);
            if self.messages[mi].done {
                continue;
            }
            self.challenge_and_repair(mi, now);
            self.measure_copies(mi, now);
            if now >= self.messages[mi].expires {
                self.expire(mi);
            }
        }
    }

    #[allow(
        clippy::too_many_lines,
        reason = "one linear send procedure of the simulator"
    )]
    fn send(&mut self, mi: usize, _now: u64) {
        // The sender is a device that is online now.
        let online_nodes: Vec<usize> = (0..self.nodes.len()).filter(|i| self.online[*i]).collect();
        if online_nodes.is_empty() {
            self.messages[mi].send_at += TICK;
            return;
        }
        self.messages[mi].sender = online_nodes[self.rng.random_range(0..online_nodes.len())];
        let key = self.messages[mi].mailbox;
        let size = self.messages[mi].size;
        let cands = self.candidates(key);
        let levels = self.levels(&cands);
        let picked: Vec<usize> = match self.cfg.forced_copies {
            Some(n) => cands
                .iter()
                .zip(&levels)
                .filter(|(_, l)| **l > 0)
                .map(|(c, _)| *c)
                .take(n)
                .collect(),
            None => select_holders(&levels)
                .into_iter()
                .map(|i| cands[i])
                .collect(),
        };
        // If fewer than 3 chosen holders are online now, add the next closest online
        // candidates, so the envelope does not wait in a sender's outbox (flink-mailbox
        // MIN_ONLINE_AT_SEND).
        let mut picked = picked;
        let online_picked = picked.iter().filter(|n| self.online[**n]).count();
        let extra: Vec<usize> = cands
            .iter()
            .zip(&levels)
            .filter(|(c, l)| **l > 0 && self.online[**c] && !picked.contains(c))
            .map(|(c, _)| *c)
            .take(flink_mailbox::MIN_ONLINE_AT_SEND.saturating_sub(online_picked))
            .collect();
        picked.extend(extra);
        let mut holders = Vec::new();
        let mut queue: std::collections::VecDeque<usize> = picked.into();
        let mut spare = cands
            .iter()
            .zip(&levels)
            .filter(|(_, l)| **l > 0)
            .map(|(c, _)| *c)
            .collect::<Vec<_>>()
            .into_iter();
        let mut tried: Vec<usize> = Vec::new();
        while let Some(node) = queue.pop_front() {
            tried.push(node);
            if self.online[node] {
                // Malicious holders say yes and drop the data; the sender's storage challenge
                // right after the put exposes them, and the next candidate takes their place.
                if self.nodes[node].malicious {
                    self.tracker.record_failed_challenge(&node);
                    if let Some(next) = spare
                        .by_ref()
                        .find(|c| !tried.contains(c) && !queue.contains(c))
                    {
                        queue.push_back(next);
                    }
                    continue;
                }
                let has_copy = self.try_store(node, size);
                if !has_copy {
                    if let Some(next) = spare
                        .by_ref()
                        .find(|c| !tried.contains(c) && !queue.contains(c))
                    {
                        queue.push_back(next);
                    }
                    continue; // refused (quota): the sender moves on
                }
                holders.push(Holder {
                    node,
                    has_copy,
                    pending: false,
                    lost_since: None,
                    missed: 0,
                    replaced: false,
                    ever_copy: has_copy,
                });
            } else {
                holders.push(Holder {
                    node,
                    has_copy: false,
                    pending: true,
                    lost_since: None,
                    missed: 0,
                    replaced: false,
                    ever_copy: false,
                });
            }
        }
        let m = &mut self.messages[mi];
        m.target = holders.len();
        self.copies_total += holders.len();
        m.holders = holders;
        m.sent = true;
    }

    fn any_copy_online(&self, mi: usize) -> bool {
        self.messages[mi]
            .holders
            .iter()
            .any(|h| h.has_copy && self.online[h.node])
    }

    /// A copy can be made when a holder with the copy, or the sender's outbox, is online.
    fn source_online(&self, mi: usize) -> bool {
        let sender = self.messages[mi].sender;
        self.any_copy_online(mi) || self.online.get(sender).copied().unwrap_or(false)
    }

    fn replicate(&mut self, mi: usize, _now: u64) {
        if !self.source_online(mi) {
            return;
        }
        let size = self.messages[mi].size;
        for hi in 0..self.messages[mi].holders.len() {
            let h = self.messages[mi].holders[hi].clone();
            if h.pending && self.online[h.node] {
                if self.nodes[h.node].malicious {
                    // Challenged right after the copy: replaced by the next candidate.
                    self.tracker.record_failed_challenge(&h.node);
                    let key = self.messages[mi].mailbox;
                    let current: Vec<usize> =
                        self.messages[mi].holders.iter().map(|h| h.node).collect();
                    let next = self
                        .candidates(key)
                        .into_iter()
                        .find(|c| !current.contains(c) && self.tracker.effective_level(c) > 0);
                    let entry = &mut self.messages[mi].holders[hi];
                    entry.pending = false;
                    entry.replaced = true;
                    if let Some(n) = next {
                        self.messages[mi].holders.push(Holder {
                            node: n,
                            has_copy: false,
                            pending: true,
                            lost_since: None,
                            missed: 0,
                            replaced: false,
                            ever_copy: false,
                        });
                    }
                    continue;
                }
                let ok = !self.nodes[h.node].malicious && self.try_store(h.node, size);
                let entry = &mut self.messages[mi].holders[hi];
                entry.pending = false;
                entry.has_copy = ok;
                entry.ever_copy |= ok;
            }
        }
    }

    fn deliver(&mut self, mi: usize, _now: u64) {
        let m = &self.messages[mi];
        // From a holder, or directly from the sender when both devices are online.
        if !self.online[m.recipient] || !self.source_online(mi) {
            return;
        }
        // Fetched; the acknowledgement deletes the envelope at every holder (offline holders
        // apply it when they return, which frees nothing earlier than modelled here).
        let size = m.size;
        let holders: Vec<Holder> = m.holders.clone();
        for h in holders {
            if h.has_copy {
                self.free(h.node, size);
            }
        }
        let m = &mut self.messages[mi];
        m.delivered = true;
        m.done = true;
    }

    fn challenge_and_repair(&mut self, mi: usize, now: u64) {
        let size = self.messages[mi].size;
        let copy_online = self.any_copy_online(mi);
        for hi in 0..self.messages[mi].holders.len() {
            let h = self.messages[mi].holders[hi].clone();
            if h.replaced {
                continue;
            }
            let dead = !self.alive(h.node, now);
            // Storage challenge by an honest copy holder while the holder is online.
            let failed_challenge = copy_online && self.online[h.node] && !h.pending && !h.has_copy;
            if failed_challenge {
                self.tracker.record_failed_challenge(&h.node);
            }
            let mut lost_since = h.lost_since;
            if dead {
                // Detected after two missed pings during hours its table predicts online,
                // which co-holders check every tick.
                let hour = ((now * 60) / 3600 + 72) % 168;
                let expected = self.nodes[h.node].table.online_probability(hour as usize) >= 0.5;
                let entry = &mut self.messages[mi].holders[hi];
                if expected {
                    entry.missed += 1;
                }
                if entry.missed < 2 && !failed_challenge {
                    continue;
                }
                let died = self.nodes[h.node].dead_at.unwrap_or(now);
                lost_since = Some(lost_since.unwrap_or(died));
            } else if failed_challenge {
                lost_since = Some(lost_since.unwrap_or(now));
            } else {
                continue;
            }
            self.messages[mi].holders[hi].lost_since = lost_since;
            if h.has_copy && !dead {
                continue;
            }
            // Repair: copy to the next closest suitable node, now, if a copy holder and the
            // new holder are online.
            if !copy_online {
                continue;
            }
            let key = self.messages[mi].mailbox;
            let current: Vec<usize> = self.messages[mi].holders.iter().map(|h| h.node).collect();
            let cands = self.candidates(key);
            let replacement = cands.into_iter().find(|c| {
                !current.contains(c) && self.online[*c] && self.tracker.effective_level(c) > 0
            });
            let Some(new_node) = replacement else {
                continue;
            };
            let ok = !self.nodes[new_node].malicious && self.try_store(new_node, size);
            if !ok && !self.nodes[new_node].malicious {
                continue;
            }
            self.repairs_done += 1;
            if h.has_copy {
                self.free(h.node, size);
            }
            let _ = lost_since;
            let entry = &mut self.messages[mi].holders[hi];
            entry.replaced = true;
            entry.has_copy = false;
            self.messages[mi].holders.push(Holder {
                node: new_node,
                has_copy: ok,
                pending: false,
                lost_since: None,
                missed: 0,
                replaced: false,
                ever_copy: ok,
            });
        }
    }

    /// Spec metric: after a holder disappears, time until the message is back to 5 live copies.
    fn measure_copies(&mut self, mi: usize, now: u64) {
        let live = self.messages[mi]
            .holders
            .iter()
            .filter(|h| h.has_copy && !h.replaced && self.alive(h.node, now))
            .count();
        let lost_one = self.messages[mi].holders.iter().any(|h| {
            h.has_copy && !self.alive(h.node, now) && self.nodes[h.node].dead_at == Some(now)
        });
        let m = &mut self.messages[mi];
        let needed = 5.min(m.target.max(1));
        match m.under_since {
            None if lost_one && live < needed => m.under_since = Some(now),
            Some(start) if live >= needed => {
                self.repair_times.push(now - start);
                m.under_since = None;
            }
            _ => {}
        }
        if lost_one && live >= needed {
            self.repair_times.push(0);
        }
    }

    fn expire(&mut self, mi: usize) {
        let size = self.messages[mi].size;
        let holders = self.messages[mi].holders.clone();
        for h in holders {
            if h.has_copy {
                self.free(h.node, size);
            }
        }
        self.messages[mi].done = true;
    }

    fn finish(mut self) -> SimReport {
        let total = self.messages.len();
        self.report.messages = total;
        self.report.delivered = self.messages.iter().filter(|m| m.delivered).count();
        self.report.lost = total - self.report.delivered;
        for m in self.messages.iter().filter(|m| !m.delivered) {
            if std::env::var("FLINK_SIM_DEBUG").is_ok() {
                eprintln!(
                    "lost: sent {} send_at {} target {} holders {:?}",
                    m.sent,
                    m.send_at,
                    m.target,
                    m.holders
                        .iter()
                        .map(|h| (
                            h.node,
                            h.has_copy,
                            h.pending,
                            h.ever_copy,
                            self.nodes[h.node].malicious
                        ))
                        .collect::<Vec<_>>()
                );
            }
            if m.holders.iter().any(|h| h.ever_copy) {
                self.report.lost_no_overlap += 1;
            } else {
                self.report.lost_no_honest_copy += 1;
            }
        }
        self.report.repairs = self.repair_times.len();
        self.report.replacements = self.repairs_done;
        self.report.repairs_within_hour = self.repair_times.iter().filter(|t| **t <= 60).count();
        self.repair_times.sort_unstable();
        let pct = |p: f64, v: &Vec<u64>| -> u64 {
            if v.is_empty() {
                0
            } else {
                v[((v.len() - 1) as f64 * p) as usize]
            }
        };
        self.report.repair_minutes_p50 = pct(0.5, &self.repair_times);
        self.report.repair_minutes_p95 = pct(0.95, &self.repair_times);
        self.report.mean_copies = if total == 0 {
            0.0
        } else {
            self.copies_total as f64 / total as f64
        };
        let short = self
            .nodes
            .iter()
            .filter(|n| n.pattern.nominal_hours_per_day() < 4.0)
            .count();
        self.report.short_node_fraction = short as f64 / self.nodes.len() as f64;
        let _ = HashMap::<u8, u8>::new();
        self.report
    }
}
