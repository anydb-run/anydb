//! Constant-memory TinyLFU frequency admission filter (Einziger et al., ACM TOS 2017).
//!
//! Combines a 4-row 4-bit Count-Min Sketch, a 1-bit Doorkeeper Bloom filter,
//! and periodic halving resets accelerated by `fearless_simd`.

#![no_std]

extern crate alloc;

mod doorkeeper;
mod hash;
mod simd;
mod sketch;

use doorkeeper::Doorkeeper;
use hash::{key_hash, mix64};
#[doc(hidden)]
pub use simd::{halve_nibbles_scalar, halve_nibbles_simd};
use sketch::{MAX_COUNT, MIN_SKETCH_WIDTH, Sketch};

/// Constant-memory TinyLFU admission filter.
///
/// Tracks approximate item frequencies over a sliding window using a 1-bit
/// Doorkeeper Bloom filter to absorb one-hit wonders and a 4-row 4-bit
/// saturating Count-Min Sketch (max value 15).
#[derive(Clone, Debug)]
pub struct TinyLfu {
  sketch: Sketch,
  doorkeeper: Doorkeeper,
  sample_n: u64,
  reset_threshold: u64,
}

impl TinyLfu {
  /// Creates a filter sized for `expected_item_n` distinct hot items.
  ///
  /// Uses a power-of-two sketch width covering `expected_item_n`, an 8x larger
  /// Doorkeeper bitset, and an automatic halving window of `10 * expected_item_n`.
  #[must_use]
  pub fn new(expected_item_n: usize) -> Self {
    let base = expected_item_n.max(MIN_SKETCH_WIDTH);
    let sketch_width = base
      .checked_next_power_of_two()
      .unwrap_or(1 << (usize::BITS - 2));
    let doorkeeper_bit_n = sketch_width.saturating_mul(8);
    let reset_threshold = (base as u64).saturating_mul(10);
    Self::with_params(sketch_width, doorkeeper_bit_n, reset_threshold)
  }

  /// Creates a filter with explicit parameters.
  ///
  /// Widths are safely rounded up to powers of two:
  /// - `sketch_width == 0` is clamped to the minimum supported width.
  /// - `doorkeeper_bit_n == 0` disables the Doorkeeper filter.
  /// - `reset_threshold == 0` disables automatic halving resets (manual [`Self::reset`] still works).
  #[must_use]
  pub fn with_params(sketch_width: usize, doorkeeper_bit_n: usize, reset_threshold: u64) -> Self {
    let threshold = if reset_threshold == 0 {
      u64::MAX
    } else {
      reset_threshold
    };
    Self {
      sketch: Sketch::new(sketch_width),
      doorkeeper: Doorkeeper::new(doorkeeper_bit_n),
      sample_n: 0,
      reset_threshold: threshold,
    }
  }

  /// Records a single access by pre-hashed 64-bit key and returns its updated estimate (`<= 15`).
  #[inline]
  pub fn record_hash(&mut self, hash: u64) -> u8 {
    let mixed = mix64(hash);
    let dk_probe = self.doorkeeper.prepare_probe(mixed);
    let sk_probe = self.sketch.prepare_probe(mixed);

    let est = if self.doorkeeper.test_and_set_probe(dk_probe) {
      let base = self.sketch.increment_probe(sk_probe);
      let extra = u8::from(self.doorkeeper.is_enabled());
      base.saturating_add(extra).min(MAX_COUNT)
    } else {
      self
        .sketch
        .estimate_probe(sk_probe)
        .saturating_add(1)
        .min(MAX_COUNT)
    };

    self.sample_n = self.sample_n.saturating_add(1);
    if self.sample_n >= self.reset_threshold {
      self.reset();
    }
    est
  }

  /// Records a single access by raw byte key and returns its updated estimate (`<= 15`).
  #[inline]
  pub fn record_key(&mut self, key: &[u8]) -> u8 {
    self.record_hash(key_hash(key))
  }

  /// Records a batch of pre-hashed keys with a 4-way interleaved fast path.
  pub fn record_batch(&mut self, hash_li: &[u64]) {
    if hash_li.is_empty() {
      return;
    }
    let batch_len = hash_li.len() as u64;
    if self.sample_n.saturating_add(batch_len) >= self.reset_threshold {
      for &h in hash_li {
        self.record_hash(h);
      }
      return;
    }

    let (chunk_li, tail) = hash_li.as_chunks::<4>();
    if self.doorkeeper.is_enabled() {
      for chunk in chunk_li {
        let m0 = mix64(chunk[0]);
        let m1 = mix64(chunk[1]);
        let m2 = mix64(chunk[2]);
        let m3 = mix64(chunk[3]);
        self.record_mixed_no_reset(m0);
        self.record_mixed_no_reset(m1);
        self.record_mixed_no_reset(m2);
        self.record_mixed_no_reset(m3);
      }
      for &h in tail {
        self.record_mixed_no_reset(mix64(h));
      }
    } else {
      for chunk in chunk_li {
        let p0 = self.sketch.prepare_probe(mix64(chunk[0]));
        let p1 = self.sketch.prepare_probe(mix64(chunk[1]));
        let p2 = self.sketch.prepare_probe(mix64(chunk[2]));
        let p3 = self.sketch.prepare_probe(mix64(chunk[3]));
        self.sketch.increment_probe(p0);
        self.sketch.increment_probe(p1);
        self.sketch.increment_probe(p2);
        self.sketch.increment_probe(p3);
      }
      for &h in tail {
        let p = self.sketch.prepare_probe(mix64(h));
        self.sketch.increment_probe(p);
      }
    }
    self.sample_n = self.sample_n.saturating_add(batch_len);
  }

  #[inline(always)]
  fn record_mixed_no_reset(&mut self, mixed: u64) {
    let dk_probe = self.doorkeeper.prepare_probe(mixed);
    if self.doorkeeper.test_and_set_probe(dk_probe) {
      let sk_probe = self.sketch.prepare_probe(mixed);
      self.sketch.increment_probe(sk_probe);
    }
  }

  /// Estimates the current frequency (`0..=15`) of a pre-hashed 64-bit key.
  #[inline]
  #[must_use]
  pub fn estimate_hash(&self, hash: u64) -> u8 {
    let mixed = mix64(hash);
    let dk_probe = self.doorkeeper.prepare_probe(mixed);
    let sk_probe = self.sketch.prepare_probe(mixed);
    let base = self.sketch.estimate_probe(sk_probe);
    let extra = u8::from(self.doorkeeper.contains_probe(dk_probe));
    base.saturating_add(extra).min(MAX_COUNT)
  }

  /// Estimates the current frequency (`0..=15`) of a raw byte key.
  #[inline]
  #[must_use]
  pub fn estimate_key(&self, key: &[u8]) -> u8 {
    self.estimate_hash(key_hash(key))
  }

  /// Estimates frequencies for the overlapping prefix of `hash_li` and `out`.
  ///
  /// Uses a 4-way interleaved loop to overlap independent memory loads.
  pub fn estimate_batch(&self, hash_li: &[u64], out: &mut [u8]) {
    let n = hash_li.len().min(out.len());
    let (in_chunk_li, in_tail) = hash_li[..n].as_chunks::<4>();
    let (out_chunk_li, out_tail) = out[..n].as_chunks_mut::<4>();

    if self.doorkeeper.is_enabled() {
      for (src, dst) in in_chunk_li.iter().zip(out_chunk_li) {
        let m0 = mix64(src[0]);
        let m1 = mix64(src[1]);
        let m2 = mix64(src[2]);
        let m3 = mix64(src[3]);

        let d0 = self.doorkeeper.prepare_probe(m0);
        let d1 = self.doorkeeper.prepare_probe(m1);
        let d2 = self.doorkeeper.prepare_probe(m2);
        let d3 = self.doorkeeper.prepare_probe(m3);

        let s0 = self.sketch.prepare_probe(m0);
        let s1 = self.sketch.prepare_probe(m1);
        let s2 = self.sketch.prepare_probe(m2);
        let s3 = self.sketch.prepare_probe(m3);

        let b0 = self.sketch.estimate_probe(s0);
        let b1 = self.sketch.estimate_probe(s1);
        let b2 = self.sketch.estimate_probe(s2);
        let b3 = self.sketch.estimate_probe(s3);

        let e0 = u8::from(self.doorkeeper.contains_probe(d0));
        let e1 = u8::from(self.doorkeeper.contains_probe(d1));
        let e2 = u8::from(self.doorkeeper.contains_probe(d2));
        let e3 = u8::from(self.doorkeeper.contains_probe(d3));

        dst[0] = b0.saturating_add(e0).min(MAX_COUNT);
        dst[1] = b1.saturating_add(e1).min(MAX_COUNT);
        dst[2] = b2.saturating_add(e2).min(MAX_COUNT);
        dst[3] = b3.saturating_add(e3).min(MAX_COUNT);
      }
    } else {
      for (src, dst) in in_chunk_li.iter().zip(out_chunk_li) {
        let s0 = self.sketch.prepare_probe(mix64(src[0]));
        let s1 = self.sketch.prepare_probe(mix64(src[1]));
        let s2 = self.sketch.prepare_probe(mix64(src[2]));
        let s3 = self.sketch.prepare_probe(mix64(src[3]));

        dst[0] = self.sketch.estimate_probe(s0);
        dst[1] = self.sketch.estimate_probe(s1);
        dst[2] = self.sketch.estimate_probe(s2);
        dst[3] = self.sketch.estimate_probe(s3);
      }
    }

    for (&h, dst) in in_tail.iter().zip(out_tail) {
      *dst = self.estimate_hash(h);
    }
  }

  /// Returns `true` when `candidate_hash` has strictly higher estimated frequency than `victim_hash`.
  #[inline]
  #[must_use]
  pub fn admit_hash(&self, candidate_hash: u64, victim_hash: u64) -> bool {
    self.estimate_hash(candidate_hash) > self.estimate_hash(victim_hash)
  }

  /// Returns `true` when `candidate` has strictly higher estimated frequency than `victim`.
  #[inline]
  #[must_use]
  pub fn admit_key(&self, candidate: &[u8], victim: &[u8]) -> bool {
    self.admit_hash(key_hash(candidate), key_hash(victim))
  }

  /// Halves all sketch counters with `fearless_simd`, clears the Doorkeeper, and halves `sample_n`.
  #[inline]
  pub fn reset(&mut self) {
    self.sketch.halve();
    self.doorkeeper.clear();
    self.sample_n >>= 1;
  }

  /// Scalar reference implementation of [`Self::reset`] for parity tests and benchmarks.
  #[doc(hidden)]
  #[inline]
  pub fn reset_scalar(&mut self) {
    self.sketch.halve_scalar();
    self.doorkeeper.clear_scalar();
    self.sample_n >>= 1;
  }

  /// Zeroes all sketch counters, clears the Doorkeeper, and resets the sample counter.
  #[inline]
  pub fn clear(&mut self) {
    self.sketch.clear();
    self.doorkeeper.clear();
    self.sample_n = 0;
  }

  /// Returns the total heap memory in bytes occupied by the sketch and Doorkeeper buffers.
  #[inline]
  #[must_use]
  pub fn memory_bytes(&self) -> usize {
    self.sketch.memory_bytes() + self.doorkeeper.memory_bytes()
  }
}
