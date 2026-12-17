use crate::{DEFAULT_COPIES, MAX_COPIES};

/// At least one holder must be online in every hour of the TTL with this probability.
pub const SELECTION_TARGET: f64 = 0.999;

/// Assumed online probability per published level (conservative ends of each band).
pub fn level_probability(level: u8) -> f64 {
    match level {
        3 => 0.8,
        2 => 0.5,
        1 => 0.2,
        _ => 0.05,
    }
}

/// Chooses holders from candidates ordered by XOR distance to the mailbox id (closest first),
/// each with its effective level (claimed level lowered by probes). Candidates at level 0 do
/// not pass the availability check. Takes the 5 closest that pass, then adds more (up to 9)
/// until P(at least one online) >= 99.9% assuming independence. Returns candidate indices.
pub fn select_holders(levels_in_distance_order: &[u8]) -> Vec<usize> {
    let mut chosen = Vec::new();
    let mut p_all_offline = 1.0f64;
    for (i, level) in levels_in_distance_order.iter().enumerate() {
        if *level == 0 {
            continue;
        }
        chosen.push(i);
        p_all_offline *= 1.0 - level_probability(*level);
        let enough = chosen.len() >= DEFAULT_COPIES && 1.0 - p_all_offline >= SELECTION_TARGET;
        if enough || chosen.len() >= MAX_COPIES {
            break;
        }
    }
    chosen
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn five_good_holders_suffice() {
        assert_eq!(select_holders(&[3, 3, 3, 3, 3, 3, 3]).len(), 5);
    }

    #[test]
    fn weak_holders_raise_the_count_to_nine() {
        assert_eq!(select_holders(&[1; 20]).len(), 9);
        let mixed = select_holders(&[0, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2]);
        assert_eq!(mixed.first(), Some(&1));
        assert!(mixed.len() > 5 && mixed.len() <= 9);
    }

    #[test]
    fn level_zero_is_skipped() {
        assert_eq!(select_holders(&[0, 0, 3, 3, 3, 3, 3]), vec![2, 3, 4, 5, 6]);
    }
}
