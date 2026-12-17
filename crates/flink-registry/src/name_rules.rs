/// A new epoch every 15 minutes (spec section 4).
pub const EPOCH_SECS: u64 = 15 * 60;
/// A claim becomes active 24 hours after it entered the log; until then it is visible only.
pub const WAITING_PERIOD_SECS: u64 = 24 * 3600;
/// One rename per 30 days.
pub const RENAME_INTERVAL_SECS: u64 = 30 * 86_400;
/// A released name stays reserved (nobody else can claim it) for 30 days (D-036).
pub const NAME_RESERVED_SECS: u64 = 30 * 86_400;
/// Proof of work for a name claim: about 4 million BLAKE3 hashes (D-036).
pub const CLAIM_POW_BITS: u32 = 22;
/// A claim's timestamp must be within 10 minutes of the registry clock.
pub const CLAIM_CLOCK_SKEW_SECS: u64 = 600;
/// Name squatting limit per network source (peer id and IP range) and hour (D-036).
pub const CLAIMS_PER_SOURCE_PER_HOUR: u32 = 3;

/// Registry names are ASCII only (spec section 7): 3 to 32 of `a-z`, `0-9` and `_`, starting
/// with a letter. No case folding: the claim must already be in this form (D-036).
pub fn is_valid_name(name: &str) -> bool {
    let len_ok = (3..=32).contains(&name.len());
    let first_ok = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase());
    len_ok
        && first_ok
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// What the claim's proof of work covers: name, account id and claim time.
pub fn claim_pow_subject(name: &str, account_id: &[u8; 32], claimed_at: u64) -> Vec<u8> {
    [
        name.as_bytes(),
        b"\0",
        account_id,
        &claimed_at.to_be_bytes(),
    ]
    .concat()
}

#[cfg(test)]
mod tests {
    use super::is_valid_name;

    #[test]
    fn names() {
        for ok in ["alice", "bob_42", "abc", "a2345678901234567890123456789012"] {
            assert!(is_valid_name(ok), "{ok}");
        }
        for bad in [
            "",
            "ab",
            "Alice",
            "1abc",
            "_abc",
            "al ice",
            "alice\u{202e}",
            "äbc",
            "a234567890123456789012345678901233",
            "ali-ce",
            "alice.",
        ] {
            assert!(!is_valid_name(bad), "{bad}");
        }
    }
}
