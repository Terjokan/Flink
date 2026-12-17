use crate::Context;

/// Hash-based proof of work: BLAKE3 (derive-key mode, per-purpose context) over
/// `subject || nonce` must start with `bits` zero bits. Used for node ids, mailbox creation,
/// contact requests and name claims. Not a security primitive of its own: it only makes
/// creating many identities expensive.
pub fn pow_valid(context: Context, subject: &[u8], nonce: &[u8], bits: u32) -> bool {
    let mut h = blake3::Hasher::new_derive_key(context.as_str());
    h.update(subject);
    h.update(nonce);
    leading_zero_bits(h.finalize().as_bytes()) >= bits
}

/// Finds a nonce (8-byte counter) that satisfies [`pow_valid`].
pub fn pow_solve(context: Context, subject: &[u8], bits: u32) -> Vec<u8> {
    let mut counter: u64 = 0;
    loop {
        let nonce = counter.to_be_bytes();
        if pow_valid(context, subject, &nonce, bits) {
            return nonce.to_vec();
        }
        counter = counter.wrapping_add(1);
    }
}

fn leading_zero_bits(bytes: &[u8]) -> u32 {
    let mut n = 0;
    for b in bytes {
        if *b == 0 {
            n += 8;
        } else {
            return n + b.leading_zeros();
        }
    }
    n
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn solve_then_verify() {
        let nonce = pow_solve(Context::NodePow, b"peer", 10);
        assert!(pow_valid(Context::NodePow, b"peer", &nonce, 10));
        assert_eq!(leading_zero_bits(&[0, 0x10]), 11);
    }
}
