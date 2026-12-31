//! Constant-memory HeavyKeeper top-K hot-key tracker with `fearless_simd` decay.
//!
//! Uses a structure-of-arrays bucket layout (`fp_li` and `count_li`), a
//! compile-time exponential decay probability table (`b = 1.08`), a built-in
//! `xorshift64*` PRNG, and a bounded min-heap that avoids allocation for cold keys.

#![no_std]

extern crate alloc;

mod decay;
mod heap;
mod simd;

use alloc::{boxed::Box, vec, vec::Vec};
use core::mem::size_of;

use decay::Rng;
use heap::TopHeap;
use simd::{
  Table, decay_half_scalar, decay_half_simd, estimate_batch_simd, estimate_one, mix_hash,
};

const DEFAULT_DEPTH: usize = 4;
const DEFAULT_WIDTH: usize = 1024;
const MAX_DEPTH: usize = 64;
const MAX_TABLE_SLOT: usize = 1 << 26;

/// Constant-memory exponential-decay HeavyKeeper tracker.
#[derive(Clone, Debug)]
pub struct HeavyKeeper {
  fp_li: Box<[u32]>,
  count_li: Box<[u32]>,
  width: usize,
  width_mask: usize,
  depth: usize,
  rng: Rng,
  heap: TopHeap,
}

impl HeavyKeeper {
  /// Creates a tracker keeping up to `k` hot keys across `depth` rows of `width` buckets.
  ///
  /// `depth` and `width` are clamped to safe non-zero bounds; `width` is rounded to a
  /// power of two so column indexing uses a bitmask.
  pub fn new(k: usize, width: usize, depth: usize) -> Self {
    let depth = depth.clamp(1, MAX_DEPTH);
    let max_width = (MAX_TABLE_SLOT / depth).max(1);
    let clamped = width.clamp(1, max_width);
    let width = if clamped.is_power_of_two() {
      clamped
    } else {
      match clamped.checked_next_power_of_two() {
        Some(next) if next <= max_width => next,
        _ => 1usize << (usize::BITS - 1 - max_width.leading_zeros()),
      }
    };
    let slot_count = depth * width;
    Self {
      fp_li: vec![0u32; slot_count].into_boxed_slice(),
      count_li: vec![0u32; slot_count].into_boxed_slice(),
      width,
      width_mask: width - 1,
      depth,
      rng: Rng::new(0),
      heap: TopHeap::new(k),
    }
  }

  /// Creates a tracker with the default L1-resident table (`depth = 4`, `width = 1024`).
  pub fn with_k(k: usize) -> Self {
    Self::new(k, DEFAULT_WIDTH, DEFAULT_DEPTH)
  }

  /// Records one occurrence of `key` and returns its estimated frequency.
  #[inline]
  pub fn record(&mut self, key: &[u8]) -> u32 {
    let hash = ihash::hash64(key);
    self.record_with_hash(hash, key)
  }

  /// Records one occurrence of `key` using a precomputed 64-bit hash.
  ///
  /// Never allocates when `key` cannot enter the top-K min-heap.
  #[inline]
  pub fn record_with_hash(&mut self, hash: u64, key: &[u8]) -> u32 {
    let count = self.record_hash(hash);
    if self.heap.should_consider(count) {
      self.heap.upsert(hash, count, key);
    }
    count
  }

  /// Updates bucket counters for a precomputed 64-bit hash without touching the top-K heap.
  #[inline]
  pub fn record_hash(&mut self, hash: u64) -> u32 {
    let (mut cur_h, step, fp) = mix_hash(hash);
    let mut max_count = 0u32;
    let width = self.width;
    let mask = self.width_mask;

    for row in 0..self.depth {
      let idx = row * width + (cur_h as usize & mask);
      cur_h = cur_h.wrapping_add(step);

      let bucket_count = self.count_li[idx];
      if bucket_count == 0 {
        self.fp_li[idx] = fp;
        self.count_li[idx] = 1;
        max_count = max_count.max(1);
      } else if self.fp_li[idx] == fp {
        let next = bucket_count.saturating_add(1);
        self.count_li[idx] = next;
        max_count = max_count.max(next);
      } else if self.rng.should_decay(bucket_count) {
        let next = bucket_count - 1;
        if next == 0 {
          self.fp_li[idx] = fp;
          self.count_li[idx] = 1;
          max_count = max_count.max(1);
        } else {
          self.count_li[idx] = next;
        }
      }
    }

    max_count
  }

  /// Estimates the current frequency of `key`.
  #[inline]
  pub fn estimate(&self, key: &[u8]) -> u32 {
    self.estimate_hash(ihash::hash64(key))
  }

  #[inline(always)]
  fn table(&self) -> Table<'_> {
    Table {
      fp_li: &self.fp_li,
      count_li: &self.count_li,
      width: self.width,
      depth: self.depth,
      width_mask: self.width_mask,
    }
  }

  /// Estimates the current frequency for a precomputed 64-bit hash.
  #[inline]
  pub fn estimate_hash(&self, hash: u64) -> u32 {
    estimate_one(self.table(), hash)
  }

  /// Estimates frequencies for `hash_li` into `out` across the overlapping prefix.
  #[inline]
  pub fn estimate_batch(&self, hash_li: &[u64], out: &mut [u32]) {
    estimate_batch_simd(self.table(), hash_li, out);
  }

  /// Halves all bucket and top-K counts using portable SIMD (`u32x8`).
  #[inline]
  pub fn decay_all(&mut self) {
    decay_half_simd(&mut self.count_li);
    self.heap.decay_half();
  }

  /// Halves all bucket and top-K counts using the scalar reference loop.
  #[inline]
  pub fn decay_all_scalar(&mut self) {
    decay_half_scalar(&mut self.count_li);
    self.heap.decay_half();
  }

  /// Returns tracked hot keys sorted descending by estimated count.
  pub fn top_li(&self) -> Vec<(&[u8], u32)> {
    self.heap.top_li()
  }

  /// Returns the minimum count in a full top-K heap, or `0` if not yet full.
  #[inline]
  pub fn min_top_count(&self) -> u32 {
    self.heap.min_count()
  }

  /// Resets all bucket counters, fingerprints, top-K entries, and PRNG state.
  pub fn clear(&mut self) {
    self.fp_li.fill(0);
    self.count_li.fill(0);
    self.rng.reset();
    self.heap.clear();
  }

  /// Returns the fixed byte capacity of the bucket table and top-K slot storage.
  ///
  /// Excludes variable-length key byte payloads owned by the at-most-`k` top-K entries.
  #[inline]
  pub fn memory_bytes(&self) -> usize {
    (self.fp_li.len() + self.count_li.len()) * size_of::<u32>() + self.heap.capacity_byte()
  }
}
