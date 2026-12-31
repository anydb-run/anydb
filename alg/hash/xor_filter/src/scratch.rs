//! Reusable construction scratch space.

use alloc::vec::Vec;
use core::mem::size_of;

/// Ensures `$buf` has `$len` elements, reusing capacity when possible.
///
/// A fresh allocation uses `vec![0; len]`, which the allocator may satisfy with
/// zero pages; a warm buffer is resized in place. Buffers that are fully
/// overwritten before being read use this and skip clearing on reuse.
macro_rules! fit {
  ($buf:expr, $len:expr) => {{
    let buf = &mut $buf;
    let len = $len;
    if buf.capacity() < len {
      *buf = alloc::vec![0; len];
    } else {
      buf.resize(len, 0);
    }
  }};
}

/// Like [`fit!`], but also zeroes reused elements.
///
/// Counters and occupancy flags must start from zero on every attempt, so a
/// warm buffer pays one sequential memset. A growing allocation still takes the
/// zero-page path instead of allocating and filling twice.
macro_rules! reset {
  ($buf:expr, $len:expr) => {{
    let buf = &mut $buf;
    let len = $len;
    if buf.capacity() < len {
      *buf = alloc::vec![0; len];
    } else {
      buf.clear();
      buf.resize(len, 0);
    }
  }};
}

/// `start_pos` reservation hint in [`Scratch::with_capacity`]; `prepare`
/// grows it for layouts whose block count exceeds this.
const START_POS_HINT: usize = 256;

/// Reusable buffers for filter construction.
///
/// The buffers are not serialized. Reuse one `Scratch` across partitions to
/// keep the build peak bounded; the fingerprint array itself is allocated per
/// filter because [`Filter`](crate::Filter) takes ownership of it.
#[derive(Debug, Default)]
pub struct Scratch {
  pub(crate) alone: Vec<u32>,
  pub(crate) t2count: Vec<u8>,
  pub(crate) t2hash: Vec<u64>,
  pub(crate) used: Vec<u8>,
  pub(crate) reverse_h: Vec<u8>,
  pub(crate) reverse_order: Vec<u64>,
  pub(crate) start_pos: Vec<usize>,
  pub(crate) hash_li: Vec<u64>,
  pub(crate) ribbon_pivot_li: Vec<u64>,
  pub(crate) ribbon_rhs_li: Vec<u8>,
}

impl Scratch {
  /// Creates empty scratch space.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Creates scratch space with capacity for about `key_n` keys.
  pub fn with_capacity(key_n: usize) -> Self {
    let mut scratch = Self::new();
    let fp_len = key_n.saturating_add(key_n / 4).saturating_add(64);
    let key_len = key_n.saturating_add(1);
    scratch.alone.reserve(fp_len);
    scratch.t2count.reserve(fp_len);
    scratch.t2hash.reserve(fp_len);
    scratch.used.reserve(key_len);
    scratch.reverse_h.reserve(key_n);
    scratch.reverse_order.reserve(key_len);
    scratch.start_pos.reserve(START_POS_HINT);
    scratch.hash_li.reserve(key_n);
    scratch
  }

  /// Bytes reserved by the scratch buffers.
  pub fn bytes(&self) -> usize {
    self.alone.capacity() * size_of::<u32>()
      + self.t2count.capacity()
      + self.t2hash.capacity() * size_of::<u64>()
      + self.used.capacity()
      + self.reverse_h.capacity()
      + self.reverse_order.capacity() * size_of::<u64>()
      + self.start_pos.capacity() * size_of::<usize>()
      + self.hash_li.capacity() * size_of::<u64>()
      + self.ribbon_pivot_li.capacity() * size_of::<u64>()
      + self.ribbon_rhs_li.capacity()
  }

  pub(crate) fn prepare_ribbon(&mut self, col_n: usize) {
    reset!(self.ribbon_pivot_li, col_n);
    reset!(self.ribbon_rhs_li, col_n);
  }

  pub(crate) fn prepare(&mut self, fp_len: usize, key_n: usize, start_pos_len: usize) {
    // `alone` and `reverse_h` are written before they are read, so they only
    // need their length; `start_pos` is fully overwritten for the active range.
    fit!(self.alone, fp_len);
    fit!(self.reverse_h, key_n);
    fit!(self.start_pos, start_pos_len);
    // Counters, hash_li and occupancy flags must be zeroed before each build.
    reset!(self.t2count, fp_len);
    reset!(self.t2hash, fp_len);
    reset!(self.used, key_n + 1);
    self.used[key_n] = 1;
    // `reverse_order` holds one hash per key and is fully overwritten by the
    // placement pass before it is read, so stale entries are harmless.
    fit!(self.reverse_order, key_n + 1);
  }
}
