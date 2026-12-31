//! A mergeable Count-Min sketch. Each row uses a disjoint slice of a uniform hash.

use ihash::hash64;

/// Row-major saturating counters, with no stored keys.
///
/// Width must be a power of two greater than one. All row indices must
/// fit into one 64-bit hash. The layout is checked at compile time.
/// Estimates can overcount collisions and saturate at `u32::MAX`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sketch<const WIDTH: usize, const DEPTH: usize> {
  cell: Box<[u32]>,
  total: u64,
}

impl<const W: usize, const D: usize> Default for Sketch<W, D> {
  fn default() -> Self {
    const {
      assert!(W > 1 && W.is_power_of_two());
      assert!(D > 0 && D <= 64 / W.trailing_zeros() as usize);
      assert!(W <= isize::MAX as usize / size_of::<u32>() / D);
    }
    Self {
      cell: vec![0; W * D].into_boxed_slice(),
      total: 0,
    }
  }
}

impl<const W: usize, const D: usize> Sketch<W, D> {
  /// Append a portable counter snapshot. The caller must keep the dimensions,
  /// key encoding and hash function identical for readers and writers.
  pub fn write(&self, out: &mut Vec<u8>) {
    out.extend_from_slice(&self.total.to_le_bytes());
    let max = self.cell.iter().copied().max().unwrap_or(0);
    let width = (32 - max.leading_zeros()).div_ceil(8).max(1) as usize;
    out.push(width as u8);
    for chunk in self.cell.chunks(8) {
      let pos = out.len();
      out.push(0);
      for (i, &n) in chunk.iter().enumerate() {
        if n != 0 {
          out[pos] |= 1 << i;
          out.extend_from_slice(&n.to_le_bytes()[..width]);
        }
      }
    }
  }

  /// Read one complete snapshot. Check framing and each row's weight, taking
  /// saturated counters into account.
  pub fn read(mut raw: &[u8]) -> Option<Self> {
    let total = u64::from_le_bytes(raw.split_off(..8)?.try_into().ok()?);
    let width = usize::from(*raw.split_off_first()?);
    if !(1..=4).contains(&width) || raw.len() < (W * D).div_ceil(8) {
      return None;
    }
    let mut result = Self {
      total,
      ..Self::default()
    };
    for chunk in result.cell.chunks_mut(8) {
      let mut mask = *raw.split_off_first()?;
      while mask != 0 {
        let i = mask.trailing_zeros() as usize;
        let mut bytes = [0; 4];
        bytes[..width].copy_from_slice(raw.split_off(..width)?);
        *chunk.get_mut(i)? = u32::from_le_bytes(bytes);
        mask &= mask - 1;
      }
    }
    if !raw.is_empty() {
      return None;
    }
    for row in result.cell.as_chunks::<W>().0 {
      let sum = row
        .iter()
        .fold(0u64, |n, &x| n.saturating_add(u64::from(x)));
      if sum > total || (sum < total && !row.contains(&u32::MAX)) {
        return None;
      }
    }
    Some(result)
  }

  /// Total inserted weight, saturating at `u64::MAX`.
  pub fn total(&self) -> u64 {
    self.total
  }

  /// Add a weighted byte key.
  #[inline]
  pub fn add(&mut self, key: &[u8], weight: u64) {
    self.add_hash(hash64(key), weight);
  }

  /// Add a prehashed key. Use the same uniform hash for every update and lookup.
  #[inline]
  pub fn add_hash(&mut self, hash: u64, weight: u64) {
    self.total = self.total.saturating_add(weight);
    let inc = weight.min(u64::from(u32::MAX)) as u32;
    for pos in Self::position(hash) {
      self.cell[pos] = self.cell[pos].saturating_add(inc);
    }
  }

  /// Estimate a byte key's frequency.
  #[inline]
  pub fn estimate(&self, key: &[u8]) -> u32 {
    self.estimate_hash(hash64(key))
  }

  /// Estimate a prehashed key's frequency.
  #[inline]
  pub fn estimate_hash(&self, hash: u64) -> u32 {
    Self::position(hash).fold(u32::MAX, |min, pos| min.min(self.cell[pos]))
  }

  #[inline]
  fn position(hash: u64) -> impl Iterator<Item = usize> {
    (0..D).map(move |row| {
      let column = (hash >> (row * W.trailing_zeros() as usize)) as usize & (W - 1);
      row * W + column
    })
  }

  /// Combine disjoint streams using the same key encoding and hash.
  pub fn merge(&mut self, other: &Self) {
    self.total = self.total.saturating_add(other.total);
    for (dest, &src) in self.cell.iter_mut().zip(&other.cell) {
      *dest = dest.saturating_add(src);
    }
  }
}
