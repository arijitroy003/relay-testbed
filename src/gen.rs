//! Deterministic synthetic message generation.
//!
//! The relay is meant to measure itself, so the workload must be identical from
//! run to run. We avoid `rand` and drive everything from a small seeded xorshift
//! generator; given the same seed the byte-for-byte payload stream is stable
//! across platforms.

/// A tiny, fast, fully deterministic PRNG (xorshift64*).
///
/// This is not cryptographic and not meant to be. It only needs to spread
/// values evenly enough that the synthetic corpus looks like a real log stream.
pub struct Rng {
    state: u64,
}

impl Rng {
    /// Seed the generator. A zero seed is remapped so the stream never
    /// collapses to all-zeroes.
    pub fn new(seed: u64) -> Self {
        let state = if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        };
        Self { state }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    #[inline]
    fn below(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }
}

const LEVELS: [&str; 4] = ["INFO", "WARN", "ERROR", "DEBUG"];
const CODES: [u16; 6] = [200, 201, 400, 404, 500, 503];
const WORDS: [&str; 12] = [
    "connection",
    "retry",
    "timeout",
    "flush",
    "commit",
    "handshake",
    "backoff",
    "resolve",
    "dispatch",
    "drain",
    "settle",
    "reap",
];

/// Render one synthetic log line in `key=value;...` form.
///
/// The shape mirrors a structured application log so the parse stage has real
/// work to do: a timestamp, level, service id, status code, a reported latency
/// and a short free-text message.
pub fn message(rng: &mut Rng, seq: u64) -> String {
    let level = LEVELS[rng.below(LEVELS.len() as u64) as usize];
    let service = rng.below(16);
    let code = CODES[rng.below(CODES.len() as u64) as usize];
    let reported = rng.below(500);
    let w0 = WORDS[rng.below(WORDS.len() as u64) as usize];
    let w1 = WORDS[rng.below(WORDS.len() as u64) as usize];
    let w2 = WORDS[rng.below(WORDS.len() as u64) as usize];
    format!(
        "ts={seq};level={level};service=svc-{service};code={code};latency={reported};msg={w0} {w1} {w2}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_is_deterministic() {
        let mut a = Rng::new(42);
        let mut b = Rng::new(42);
        for seq in 0..1000 {
            assert_eq!(message(&mut a, seq), message(&mut b, seq));
        }
    }

    #[test]
    fn different_seeds_diverge() {
        let mut a = Rng::new(1);
        let mut b = Rng::new(2);
        // Extremely unlikely to collide across a whole batch.
        let same = (0..256).all(|seq| message(&mut a, seq) == message(&mut b, seq));
        assert!(!same);
    }

    #[test]
    fn message_has_expected_shape() {
        let mut rng = Rng::new(7);
        let m = message(&mut rng, 123);
        assert!(m.starts_with("ts=123;"));
        assert!(m.contains(";level="));
        assert!(m.contains(";service=svc-"));
        assert!(m.contains(";code="));
        assert!(m.contains(";msg="));
    }
}
