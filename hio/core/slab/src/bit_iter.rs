//! Iterator over the set bits of one `u64` occupancy mask.

/// Yields the index of every set bit in a mask, lowest first.
///
/// Each step clears the lowest set bit, so a full page costs one
/// `trailing_zeros` per live slot instead of a scan over every bit.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BitIter(u64);

impl BitIter {
  /// Iterates the set bits of `bits`.
  #[inline]
  pub(crate) const fn new(bits: u64) -> Self {
    Self(bits)
  }
}

impl Iterator for BitIter {
  type Item = usize;

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.0 == 0 {
      return None;
    }
    let idx = self.0.trailing_zeros() as usize;
    self.0 &= self.0 - 1;
    Some(idx)
  }
}
