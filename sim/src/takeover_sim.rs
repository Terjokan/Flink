//! What somebody gets who runs a large part of the network (docs/THREAT_MODEL.md, "Takeover").
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const HOPS: usize = 3;
const ENTRIES: usize = 2;
const NEIGHBOURS: usize = 20;
const PER_NETWORK: usize = 3;
/// Copies at members that are online all the time, after which a sender is content.
const GOOD: usize = 5;

/// Shares of the attacker's success, 0 to 1.
#[derive(Debug, Clone, Copy, Default)]
pub struct Takeover {
    /// Packets where the first and the last station both belong to the attacker.
    pub packets_linked: f64,
    /// People who had such a packet at least once in a year (one fetch every 15 s).
    pub people_linked: f64,
    /// The same if every packet chose its first station anew, as a comparison.
    pub people_linked_without_entries: f64,
    /// Messages of which no honest member got a copy, ids of the attacker being random.
    pub messages_lost: f64,
    /// The same when the attacker made ids next to the mailbox, in `networks` networks.
    pub targeted_lost: f64,
    /// And without the limit per network.
    pub targeted_lost_without_limit: f64,
}

/// `bad`: share of members the attacker runs. `networks`: /16 networks the attacker has
/// addresses in, for the attack on one mailbox.
pub fn takeover(bad: f64, networks: usize, people: usize, seed: u64) -> Takeover {
    let mut rng = StdRng::seed_from_u64(seed);
    let share = |n: usize| n as f64 / people as f64;
    let mut out = Takeover::default();
    let (mut packets, mut linked, mut lost) = (0usize, 0usize, 0usize);
    let (mut targeted, mut unlimited) = (0usize, 0usize);
    for _ in 0..people {
        let entries: Vec<bool> = (0..ENTRIES).map(|_| rng.random_bool(bad)).collect();
        for _ in 0..50 {
            let way: [bool; HOPS] = [
                entries[rng.random_range(0..ENTRIES)],
                rng.random_bool(bad),
                rng.random_bool(bad),
            ];
            packets += usize::from(way[0] && way[HOPS - 1]);
        }
        linked += usize::from(entries.iter().any(|b| *b));
        // Random ids: the holders are a random sample. Members that lie about a copy are found
        // out (storage proof), so the sender goes on to the next ones.
        let honest = (0..NEIGHBOURS).filter(|_| !rng.random_bool(bad)).count();
        lost += usize::from(honest == 0);
        // Ids made to fit are closer than every honest one. Those who prove a copy and then
        // delete it count as good, so the sender can stop after GOOD of them.
        let taken = |limit: usize| {
            // (rank in its network, honest), closest first; honest ones all come from
            // different networks here.
            let mut near: Vec<(usize, bool)> = (0..networks)
                .flat_map(|_| (0..limit).map(|rank| (rank, false)))
                .take(NEIGHBOURS)
                .collect();
            near.resize(NEIGHBOURS + GOOD, (0, true));
            if limit <= PER_NETWORK {
                near.sort_by_key(|(rank, _)| *rank);
            }
            near.iter().take(GOOD).all(|(_, honest)| !honest)
        };
        targeted += usize::from(taken(PER_NETWORK));
        unlimited += usize::from(taken(NEIGHBOURS));
    }
    out.packets_linked = packets as f64 / (people * 50) as f64;
    out.people_linked = share(linked);
    // One minus a number that is zero for every share worth talking about.
    let year = 365.0 * 86_400.0 / 15.0;
    out.people_linked_without_entries = 1.0 - (1.0 - bad * bad).powf(year);
    out.messages_lost = share(lost);
    out.targeted_lost = share(targeted);
    out.targeted_lost_without_limit = share(unlimited);
    out
}
