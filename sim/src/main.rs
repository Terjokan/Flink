//! Deterministic Flink network simulator (spec section 10).
//! `flink-sim all` runs every scenario and prints a report; `flink-sim quick` a small one.
#![forbid(unsafe_code)]
#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::indexing_slicing
)]

mod lookup_sim;
mod node_pattern;
mod simulation;
mod takeover_sim;

use simulation::{SimConfig, SimReport, Simulation};

fn spec_config(
    nodes: usize,
    messages: usize,
    malicious: f64,
    forced: Option<usize>,
    seed: u64,
) -> SimConfig {
    SimConfig {
        nodes,
        messages,
        malicious_fraction: malicious,
        short_fraction: 0.30,
        always_on_fraction: 0.10,
        departures_per_day: 0.01,
        forced_copies: forced,
        node_quota: 64 << 20,
        seed,
    }
}

fn print(name: &str, r: &SimReport) {
    let pct = |a: usize, b: usize| {
        if b == 0 {
            100.0
        } else {
            100.0 * a as f64 / b as f64
        }
    };
    println!("scenario {name}");
    println!(
        "  messages {} delivered {} lost {} -> {:.3}% delivered",
        r.messages,
        r.delivered,
        r.lost,
        pct(r.delivered, r.messages)
    );
    println!(
        "  lost without any honest copy {}, lost with copies but no overlap {}",
        r.lost_no_honest_copy, r.lost_no_overlap
    );
    println!(
        "  mean copies {:.2}, nodes online <4h/day {:.1}%",
        r.mean_copies,
        100.0 * r.short_node_fraction
    );
    println!(
        "  max storage / quota {:.3} (quota refusals {})",
        r.max_storage_ratio, r.quota_refusals
    );
    println!(
        "  holder departures {} back to 5 live copies within 1 h {} ({:.1}%), p50 {} min, p95 {} min; replacements made {}",
        r.repairs,
        r.repairs_within_hour,
        pct(r.repairs_within_hour, r.repairs),
        r.repair_minutes_p50,
        r.repair_minutes_p95,
        r.replacements
    );
}

fn main() {
    let mode = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "quick".to_owned());
    let seed: u64 = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(7);
    match mode.as_str() {
        "quick" => print(
            "quick (1000 nodes, 2000 messages, 5% malicious)",
            &Simulation::create(spec_config(1000, 2000, 0.05, None, 1)).run(),
        ),
        "spec" => print(
            &format!(
                "spec seed {seed} (10000 nodes, 20000 messages, 5% malicious, adaptive copies)"
            ),
            &Simulation::create(spec_config(10_000, 20_000, 0.05, None, seed)).run(),
        ),
        "malicious20" => print(
            &format!("seed {seed}: 20% malicious, 9 copies"),
            &Simulation::create(spec_config(10_000, 20_000, 0.20, Some(9), seed)).run(),
        ),
        "lookup" => {
            for n in [1000usize, 10_000, 100_000] {
                let (mean, max, found) = lookup_rounds_report(n);
                println!(
                    "lookup n={n}: log2(n)={:.1}, mean rounds {mean:.2}, max {max}, found true closest {:.1}%",
                    (n as f64).log2(),
                    100.0 * found
                );
            }
        }
        "takeover" => {
            for bad in [0.05, 0.1, 0.2, 0.33, 0.5, 0.8] {
                let t = takeover_sim::takeover(bad, 2, 20_000, seed);
                println!(
                    "attacker runs {:.0}%: packets with both ends {:.1}%, people ever {:.1}% (without fixed entries {:.1}%), messages lost {:.4}%",
                    100.0 * bad,
                    100.0 * t.packets_linked,
                    100.0 * t.people_linked,
                    100.0 * t.people_linked_without_entries,
                    100.0 * t.messages_lost
                );
            }
            for networks in 1..=6 {
                let t = takeover_sim::takeover(0.05, networks, 2000, seed);
                println!(
                    "one mailbox surrounded from {networks} networks: lost {:.0}% (without the limit {:.0}%)",
                    100.0 * t.targeted_lost,
                    100.0 * t.targeted_lost_without_limit
                );
            }
        }
        _ => {
            eprintln!("usage: flink-sim quick|spec|malicious20|lookup|takeover");
            std::process::exit(2);
        }
    }
}

fn lookup_rounds_report(n: usize) -> (f64, usize, f64) {
    lookup_sim::lookup_rounds(n, 1000, 42)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_run_delivers_and_respects_quota() {
        let r = Simulation::create(spec_config(400, 300, 0.05, None, 3)).run();
        assert_eq!(r.messages, 300);
        assert!(r.max_storage_ratio <= 1.0);
        assert!(r.delivered as f64 / r.messages as f64 > 0.95, "{r:?}");
    }

    #[test]
    fn fixed_entries_protect_most_people() {
        let t = takeover_sim::takeover(0.1, 2, 5000, 1);
        assert!(t.people_linked < 0.25 && t.people_linked_without_entries > 0.99);
        assert!(t.messages_lost < 0.001);
        assert!(t.targeted_lost < 0.01 && t.targeted_lost_without_limit > 0.99);
    }

    #[test]
    fn lookup_rounds_grow_slowly() {
        let (small, _, f1) = lookup_sim::lookup_rounds(500, 200, 1);
        let (big, _, f2) = lookup_sim::lookup_rounds(8000, 200, 1);
        assert!(f1 > 0.9 && f2 > 0.9);
        assert!(big < small * 3.0, "{small} -> {big}");
    }
}
