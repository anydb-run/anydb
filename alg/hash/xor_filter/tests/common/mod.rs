//! Shared deterministic helpers for xor_filter integration tests.

/// SplitMix64 mixing function: a bijection over `u64` values.
fn mix64(mut z: u64) -> u64 {
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

/// Generate `n` unique, uniform, deterministic hashes derived from `seed`.
///
/// Applying the SplitMix64 bijection to consecutive values keeps hashes
/// distinct (distinct inputs map to distinct outputs) while staying cheap in
/// debug builds compared to hashing every index through `ihash::hash64`.
/// The result is sorted and deduplicated as before.
pub(crate) fn make_hash_li(n: usize, seed: u64) -> Vec<u64> {
  let base = mix64(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
  let mut hash_li: Vec<u64> = (0..n as u64).map(|i| mix64(base.wrapping_add(i))).collect();
  hash_li.sort_unstable();
  hash_li.dedup();
  hash_li
}

fn contains(set: &[u64], key: u64) -> bool {
  set.binary_search(&key).is_ok()
}

pub(crate) fn fpr(filter: &impl Fn(u64) -> bool, key_li: &[u64], probe_li: &[u64]) -> (f64, usize) {
  let mut fp = 0usize;
  let mut tested = 0usize;
  for &probe in probe_li {
    if !contains(key_li, probe) {
      tested += 1;
      fp += filter(probe) as usize;
    }
  }
  (fp as f64 / tested as f64, tested)
}
