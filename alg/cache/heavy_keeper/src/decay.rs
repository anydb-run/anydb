//! Compile-time exponential decay table and deterministic PRNG.

/// Decay probability table for base `b = 1.08` scaled to `[0, u32::MAX]`.
///
/// Entry `c` approximates `floor(1.08^(-c) * u32::MAX)` using exact `25 / 27`
/// fixed-point arithmetic in Q64 precision with zero floating-point operations.
pub(crate) const DECAY_PROB_LI: [u32; 256] = build_decay_table();

const fn build_decay_table() -> [u32; 256] {
  let mut table = [0u32; 256];
  // Scale `u32::MAX` into Q64 so repeated integer division by 27 has no drift.
  let mut scaled = (u32::MAX as u128) << 64;
  let mut i = 0;
  while i < table.len() {
    table[i] = ((scaled + (1u128 << 63)) >> 64) as u32;
    scaled = (scaled * 25 + 13) / 27;
    i += 1;
  }
  table
}

/// Deterministic `xorshift64*` generator for probabilistic bucket decay.
#[derive(Clone, Debug)]
pub(crate) struct Rng {
  state: u64,
}

impl Rng {
  const DEFAULT_SEED: u64 = 0x9E37_79B9_7F4A_7C15;

  #[inline(always)]
  pub(crate) const fn new(seed: u64) -> Self {
    Self {
      state: if seed == 0 { Self::DEFAULT_SEED } else { seed },
    }
  }

  #[inline(always)]
  pub(crate) fn reset(&mut self) {
    self.state = Self::DEFAULT_SEED;
  }

  #[inline(always)]
  fn next_u32(&mut self) -> u32 {
    let mut x = self.state;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    self.state = x;
    (x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 32) as u32
  }

  #[inline(always)]
  pub(crate) fn should_decay(&mut self, count: u32) -> bool {
    let idx = count as usize;
    if idx >= DECAY_PROB_LI.len() {
      return false;
    }
    self.next_u32() < DECAY_PROB_LI[idx]
  }
}
