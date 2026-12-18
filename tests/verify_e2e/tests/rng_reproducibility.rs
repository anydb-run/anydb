//! Reproducibility contract of the deterministic verification RNG.

use anydb_verify_e2e::DeterministicRng;

#[test]
fn rng_is_reproducible_and_seed_zero_is_remapped() {
  let mut left = DeterministicRng::new(7);
  let mut right = DeterministicRng::new(7);
  for _ in 0..64 {
    assert_eq!(left.next_u64(), right.next_u64());
  }
  assert_ne!(DeterministicRng::new(0).next_u64(), 0);
  assert_eq!(DeterministicRng::new(0).seed(), 0);
  assert_eq!(DeterministicRng::new(1).below(0), 0);
}
