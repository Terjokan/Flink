use std::collections::HashSet;

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const K: usize = 20;
const ALPHA: usize = 3;

/// Kademlia-style routing tables over random 64-bit ids, and iterative lookups (alpha = 3,
/// k = 20). Returns the mean and maximum number of rounds until the closest node is found.
pub fn lookup_rounds(n: usize, lookups: usize, seed: u64) -> (f64, usize, f64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut ids: Vec<u64> = (0..n).map(|_| rng.random()).collect();
    ids.sort_unstable();
    ids.dedup();
    let n = ids.len();
    // Bucket i of node x holds up to K random nodes whose XOR distance to x has its top bit at i.
    // Such nodes form one contiguous range in the sorted id list.
    let tables: Vec<Vec<u32>> = ids
        .iter()
        .map(|&x| {
            let mut entries = Vec::new();
            for i in 0..64u32 {
                let flipped = x ^ (1u64 << i);
                let mask = if i == 63 { 0 } else { !((1u64 << (i + 1)) - 1) };
                let lo = (flipped & mask) | (flipped & (1u64 << i));
                let hi = lo | ((1u64 << i) - 1);
                let a = ids.partition_point(|v| *v < lo);
                let b = ids.partition_point(|v| *v <= hi);
                let span = b - a;
                if span == 0 {
                    continue;
                }
                for _ in 0..K.min(span) {
                    entries.push(u32::try_from(a + rng.random_range(0..span)).unwrap_or(0));
                }
            }
            entries.sort_unstable();
            entries.dedup();
            entries
        })
        .collect();
    let mut total = 0usize;
    let mut max = 0usize;
    let mut found = 0usize;
    for _ in 0..lookups {
        let target: u64 = rng.random();
        let start = rng.random_range(0..n);
        let true_closest = ids.iter().copied().min_by_key(|v| v ^ target).unwrap_or(0);
        let mut shortlist: Vec<u32> = tables[start].clone();
        let mut queried: HashSet<u32> = HashSet::new();
        let mut rounds = 0;
        loop {
            shortlist.sort_unstable_by_key(|i| ids[*i as usize] ^ target);
            shortlist.dedup();
            shortlist.truncate(K);
            let next: Vec<u32> = shortlist
                .iter()
                .copied()
                .filter(|i| !queried.contains(i))
                .take(ALPHA)
                .collect();
            if next.is_empty() {
                break;
            }
            rounds += 1;
            let best_before = shortlist.first().map(|i| ids[*i as usize] ^ target);
            for q in next {
                queried.insert(q);
                shortlist.extend(tables[q as usize].iter().copied());
            }
            shortlist.sort_unstable_by_key(|i| ids[*i as usize] ^ target);
            let best_after = shortlist.first().map(|i| ids[*i as usize] ^ target);
            // Stop when a round brings nothing closer and the k closest were all queried.
            if best_after == best_before && shortlist.iter().take(K).all(|i| queried.contains(i)) {
                break;
            }
        }
        if shortlist.first().map(|i| ids[*i as usize]) == Some(true_closest) {
            found += 1;
        }
        total += rounds;
        max = max.max(rounds);
    }
    (
        total as f64 / lookups as f64,
        max,
        found as f64 / lookups as f64,
    )
}
