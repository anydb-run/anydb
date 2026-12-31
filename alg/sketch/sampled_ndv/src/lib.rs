//! Adaptive distinct counting over uniformly distributed, stable 64-bit hashes.

mod error;

pub use error::Error;
use ihash::{HashSet, HashSetExt};

const INITIAL_CAP: usize = 1_000;

/// Exact on hash values until the first thinning. All inputs and merged
/// partitions must share a hash function, seed and canonical key encoding.
/// The sample may be empty after thinning, particularly with very small CAP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sketch<const CAP: usize = 1000> {
  mask: u64,
  sample: HashSet<u64>,
}

impl<const CAP: usize> Default for Sketch<CAP> {
  fn default() -> Self {
    // Leave room for the hash that triggers thinning.
    Self::empty(0, CAP.saturating_add(1))
  }
}

impl<const CAP: usize> Sketch<CAP> {
  fn empty(mask: u64, reserve: usize) -> Self {
    const { assert!(CAP > 0) };
    Self {
      mask,
      sample: HashSet::with_capacity(reserve.min(INITIAL_CAP)),
    }
  }

  /// Add an already hashed key. Rejected hashes never touch the table.
  #[inline]
  pub fn insert(&mut self, hash: u64) {
    if hash & self.mask == 0 && self.sample.insert(hash) && self.sample.len() > CAP {
      self.thin();
    }
  }

  #[cold]
  fn thin(&mut self) {
    // Jump over empty levels when every retained hash shares low zero bits.
    // At least two distinct hashes are present, so at least one bit is set.
    // Once the next bit is set, scanning more hashes cannot reduce the jump.
    let next_bit = self.mask + 1;
    let mut bits = 0;
    for &hash in &self.sample {
      bits |= hash;
      if bits & next_bit != 0 {
        break;
      }
    }
    self.mask = bits ^ (bits - 1);
    self.sample.retain(|v| v & self.mask == 0);
  }

  /// Union with another partition. Both samples are aligned to the stricter mask.
  pub fn merge(&mut self, other: &Self) {
    // An empty sample can still carry a stricter mask after thinning.
    if self.sample.is_empty() && self.mask <= other.mask {
      self.mask = other.mask;
      self.sample.clone_from(&other.sample);
      return;
    }
    if self.mask < other.mask {
      self.mask = other.mask;
      self.sample.retain(|v| v & self.mask == 0);
    }
    for &hash in &other.sample {
      self.insert(hash);
    }
  }

  /// Estimated distinct count, capped at u64::MAX.
  #[inline]
  pub fn ndv(&self) -> u64 {
    self
      .mask
      .saturating_add(1)
      .saturating_mul(self.sample.len() as u64)
  }

  /// Low-bit rejection mask for snapshotting.
  pub fn mask(&self) -> u64 {
    self.mask
  }

  /// Retained hashes in unspecified order.
  pub fn sample(&self) -> impl ExactSizeIterator<Item = u64> + '_ {
    self.sample.iter().copied()
  }

  /// Restore a snapshot with the same capacity, rejecting malformed states.
  pub fn restore(mask: u64, sample: impl IntoIterator<Item = u64>) -> Result<Self, Error> {
    if mask & mask.wrapping_add(1) != 0 {
      return Err(Error::Mask);
    }
    let iter = sample.into_iter();
    // Size hints can be unbounded. Check each hash even for unsized streams.
    let mut result = Self::empty(mask, iter.size_hint().0.min(CAP));
    for hash in iter {
      if result.sample.len() == CAP {
        return Err(Error::Capacity);
      }
      if hash & mask != 0 || !result.sample.insert(hash) {
        return Err(Error::Hash);
      }
    }
    Ok(result)
  }
}
