//! `Vf8` and `Vf16` Vacuum Filter implementations.

use alloc::{vec, vec::Vec};
use core::mem::size_of;

use fearless_simd::{Simd, dispatch};

use crate::{
  Error,
  hash::{SLOT_PER_BUCKET, alt_bucket, fp8, fp16, layout, primary_bucket},
  simd::{
    ProbeU8, contains_pair_u8, contains_pair_u8_with, contains_pair_u16, contains_pair_u16_with,
    contains_two_pair_u8_with, find_empty_u8_with, find_empty_u16_with, match_pair_u8_with,
    match_pair_u16_with, simd_level,
  },
};

const MAX_KICK: usize = 500;
const INIT_RNG: u64 = 0x9e37_79b9_7f4a_7c15;

trait SlotSpec: Copy + PartialEq {
  const EMPTY: Self;

  fn from_hash(hash: u64) -> Self;
  fn into_u16(self) -> u16;
  fn match_pair_with<S: Simd>(simd: S, b1: [Self; 4], b2: [Self; 4], needle: Self) -> u8;
  fn find_empty_with<S: Simd>(simd: S, bucket: [Self; 4]) -> Option<usize>;
}

impl SlotSpec for u8 {
  const EMPTY: Self = 0;

  #[inline(always)]
  fn from_hash(hash: u64) -> Self {
    fp8(hash)
  }

  #[inline(always)]
  fn into_u16(self) -> u16 {
    u16::from(self)
  }

  #[inline(always)]
  fn match_pair_with<S: Simd>(simd: S, b1: [Self; 4], b2: [Self; 4], needle: Self) -> u8 {
    match_pair_u8_with(simd, b1, b2, needle)
  }

  #[inline(always)]
  fn find_empty_with<S: Simd>(simd: S, bucket: [Self; 4]) -> Option<usize> {
    find_empty_u8_with(simd, bucket)
  }
}

impl SlotSpec for u16 {
  const EMPTY: Self = 0;

  #[inline(always)]
  fn from_hash(hash: u64) -> Self {
    fp16(hash)
  }

  #[inline(always)]
  fn into_u16(self) -> u16 {
    self
  }

  #[inline(always)]
  fn match_pair_with<S: Simd>(simd: S, b1: [Self; 4], b2: [Self; 4], needle: Self) -> u8 {
    match_pair_u16_with(simd, b1, b2, needle)
  }

  #[inline(always)]
  fn find_empty_with<S: Simd>(simd: S, bucket: [Self; 4]) -> Option<usize> {
    find_empty_u16_with(simd, bucket)
  }
}

#[inline(always)]
fn next_slot(rng: &mut u64) -> usize {
  let mut x = *rng;
  x ^= x << 13;
  x ^= x >> 7;
  x ^= x << 17;
  *rng = x;
  (x as usize) & (SLOT_PER_BUCKET - 1)
}

#[inline(always)]
fn probe_pair<T: SlotSpec>(bucket_li: &[[T; 4]], ar_mask: usize, hash: u64) -> (T, usize, usize) {
  let bucket_n = bucket_li.len();
  let fp = T::from_hash(hash);
  let i1 = primary_bucket(hash, bucket_n);
  let i2 = alt_bucket(i1, fp.into_u16(), bucket_n, ar_mask);
  (fp, i1, i2)
}

#[inline]
fn try_insert<T: SlotSpec>(
  bucket_li: &mut [[T; 4]],
  ar_mask: usize,
  rng: &mut u64,
  hash: u64,
) -> Result<(), Error> {
  if bucket_li.is_empty() {
    return Err(Error::Full);
  }
  let level = simd_level();
  dispatch!(level, simd => try_insert_with(simd, bucket_li, ar_mask, rng, hash))
}

#[inline]
fn try_insert_with<S: Simd, T: SlotSpec>(
  simd: S,
  bucket_li: &mut [[T; 4]],
  ar_mask: usize,
  rng: &mut u64,
  hash: u64,
) -> Result<(), Error> {
  let bucket_n = bucket_li.len();
  let (fp, i1, i2) = probe_pair(bucket_li, ar_mask, hash);
  let empty_mask = T::match_pair_with(simd, bucket_li[i1], bucket_li[i2], T::EMPTY);
  if empty_mask != 0 {
    let idx = empty_mask.trailing_zeros() as usize;
    if idx < SLOT_PER_BUCKET {
      bucket_li[i1][idx] = fp;
    } else {
      bucket_li[i2][idx - SLOT_PER_BUCKET] = fp;
    }
    return Ok(());
  }

  let mut cur_fp = fp;
  let mut cur_bucket = if next_slot(rng) & 1 == 0 { i1 } else { i2 };
  let mut trail_bucket_li = [0usize; MAX_KICK];
  let mut trail_slot_li = [0u8; MAX_KICK];
  let mut trail_prev_li = [T::EMPTY; MAX_KICK];

  for step in 0..MAX_KICK {
    let slot = next_slot(rng);
    let evicted = bucket_li[cur_bucket][slot];
    trail_bucket_li[step] = cur_bucket;
    trail_slot_li[step] = slot as u8;
    trail_prev_li[step] = evicted;
    bucket_li[cur_bucket][slot] = cur_fp;

    let next_bucket = alt_bucket(cur_bucket, evicted.into_u16(), bucket_n, ar_mask);
    if let Some(empty_slot) = T::find_empty_with(simd, bucket_li[next_bucket]) {
      bucket_li[next_bucket][empty_slot] = evicted;
      return Ok(());
    }
    cur_fp = evicted;
    cur_bucket = next_bucket;
  }

  // Strictly restore every displaced slot in reverse order so zero existing keys are lost.
  for step in (0..MAX_KICK).rev() {
    let b = trail_bucket_li[step];
    let s = trail_slot_li[step] as usize;
    bucket_li[b][s] = trail_prev_li[step];
  }
  Err(Error::Full)
}

#[inline]
fn try_delete<T: SlotSpec>(bucket_li: &mut [[T; 4]], ar_mask: usize, hash: u64) -> bool {
  if bucket_li.is_empty() {
    return false;
  }
  let level = simd_level();
  dispatch!(level, simd => {
    let (fp, i1, i2) = probe_pair(bucket_li, ar_mask, hash);
    let mask = T::match_pair_with(simd, bucket_li[i1], bucket_li[i2], fp);
    if mask == 0 {
      return false;
    }
    let idx = mask.trailing_zeros() as usize;
    if idx < SLOT_PER_BUCKET {
      bucket_li[i1][idx] = T::EMPTY;
    } else {
      bucket_li[i2][idx - SLOT_PER_BUCKET] = T::EMPTY;
    }
    true
  })
}

/// Dynamic 8-bit fingerprint Vacuum Filter (`u8` slots, ~3% false positive rate at ~90% load).
#[derive(Debug, Clone)]
pub struct Vf8 {
  bucket_li: Vec<[u8; SLOT_PER_BUCKET]>,
  ar_mask: usize,
  len: usize,
  rng: u64,
}

impl Vf8 {
  /// Creates an empty filter sized for approximately `item_n` items at ~90%+ usable load factor.
  pub fn with_capacity(item_n: usize) -> Self {
    let (bucket_n, ar_mask) = layout(item_n);
    Self {
      bucket_li: vec![[0; SLOT_PER_BUCKET]; bucket_n],
      ar_mask,
      len: 0,
      rng: INIT_RNG,
    }
  }

  /// Inserts a pre-hashed 64-bit value, returning `Err(Error::Full)` with full rollback on overflow.
  pub fn insert_hash(&mut self, hash: u64) -> Result<(), Error> {
    try_insert(&mut self.bucket_li, self.ar_mask, &mut self.rng, hash)?;
    self.len += 1;
    Ok(())
  }

  /// Hashes `key` with `ihash::hash64` and inserts it into the filter.
  #[inline]
  pub fn insert_key(&mut self, key: &[u8]) -> Result<(), Error> {
    self.insert_hash(ihash::hash64(key))
  }

  /// Queries a pre-hashed 64-bit value using SIMD bucket matching.
  #[inline]
  pub fn contains_hash(&self, hash: u64) -> bool {
    if self.bucket_li.is_empty() {
      return false;
    }
    let (fp, i1, i2) = probe_pair(&self.bucket_li, self.ar_mask, hash);
    contains_pair_u8(self.bucket_li[i1], self.bucket_li[i2], fp)
  }

  /// Queries a raw key by hashing it with `ihash::hash64`.
  #[inline]
  pub fn contains_key(&self, key: &[u8]) -> bool {
    self.contains_hash(ihash::hash64(key))
  }

  /// Queries a batch of pre-hashed values into `out` using 4-way interleaving and `u8x16` SIMD.
  ///
  /// Only the overlapping prefix `hash_li.len().min(out.len())` is processed.
  pub fn contains_batch(&self, hash_li: &[u64], out: &mut [bool]) {
    let n = hash_li.len().min(out.len());
    if n == 0 {
      return;
    }
    if self.bucket_li.is_empty() {
      out[..n].fill(false);
      return;
    }
    let bucket_li = self.bucket_li.as_slice();
    let bucket_n = bucket_li.len();
    let ar_mask = self.ar_mask;
    let level = simd_level();
    dispatch!(level, simd => {
      let mut idx = 0;
      while idx + 4 <= n {
        let h0 = hash_li[idx];
        let h1 = hash_li[idx + 1];
        let h2 = hash_li[idx + 2];
        let h3 = hash_li[idx + 3];

        let fp0 = fp8(h0);
        let fp1 = fp8(h1);
        let fp2 = fp8(h2);
        let fp3 = fp8(h3);

        let a0 = primary_bucket(h0, bucket_n);
        let a1 = primary_bucket(h1, bucket_n);
        let a2 = primary_bucket(h2, bucket_n);
        let a3 = primary_bucket(h3, bucket_n);

        let b0 = alt_bucket(a0, u16::from(fp0), bucket_n, ar_mask);
        let b1 = alt_bucket(a1, u16::from(fp1), bucket_n, ar_mask);
        let b2 = alt_bucket(a2, u16::from(fp2), bucket_n, ar_mask);
        let b3 = alt_bucket(a3, u16::from(fp3), bucket_n, ar_mask);

        let (r0, r1) = contains_two_pair_u8_with(
          simd,
          ProbeU8 {
            b1: bucket_li[a0],
            b2: bucket_li[b0],
            fp: fp0,
          },
          ProbeU8 {
            b1: bucket_li[a1],
            b2: bucket_li[b1],
            fp: fp1,
          },
        );
        let (r2, r3) = contains_two_pair_u8_with(
          simd,
          ProbeU8 {
            b1: bucket_li[a2],
            b2: bucket_li[b2],
            fp: fp2,
          },
          ProbeU8 {
            b1: bucket_li[a3],
            b2: bucket_li[b3],
            fp: fp3,
          },
        );
        out[idx] = r0;
        out[idx + 1] = r1;
        out[idx + 2] = r2;
        out[idx + 3] = r3;
        idx += 4;
      }
      while idx < n {
        let (fp, i1, i2) = probe_pair(bucket_li, ar_mask, hash_li[idx]);
        out[idx] = contains_pair_u8_with(simd, bucket_li[i1], bucket_li[i2], fp);
        idx += 1;
      }
    });
  }

  /// Removes one matching copy of a pre-hashed value, returning `true` if removed.
  pub fn delete_hash(&mut self, hash: u64) -> bool {
    let removed = try_delete(&mut self.bucket_li, self.ar_mask, hash);
    if removed {
      self.len -= 1;
    }
    removed
  }

  /// Hashes `key` with `ihash::hash64` and removes one matching copy if present.
  #[inline]
  pub fn delete_key(&mut self, key: &[u8]) -> bool {
    self.delete_hash(ihash::hash64(key))
  }

  /// Returns the number of stored items.
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` if the filter contains no items.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Returns the total number of fingerprint slots in the filter.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.bucket_li.len() * SLOT_PER_BUCKET
  }

  /// Returns the current slot occupancy ratio in `0.0..=1.0`.
  #[inline]
  pub fn load_factor(&self) -> f64 {
    let cap = self.capacity();
    if cap == 0 {
      0.0
    } else {
      self.len as f64 / cap as f64
    }
  }

  /// Returns the fingerprint storage size in bytes.
  #[inline]
  pub fn bytes(&self) -> usize {
    self.bucket_li.len() * size_of::<[u8; SLOT_PER_BUCKET]>()
  }

  /// Removes all stored items while retaining the allocated bucket storage.
  #[inline]
  pub fn clear(&mut self) {
    self.bucket_li.fill([0; SLOT_PER_BUCKET]);
    self.len = 0;
    self.rng = INIT_RNG;
  }
}

/// Dynamic 16-bit fingerprint Vacuum Filter (`u16` slots, ~0.01-0.02% false positive rate at ~90% load).
#[derive(Debug, Clone)]
pub struct Vf16 {
  bucket_li: Vec<[u16; SLOT_PER_BUCKET]>,
  ar_mask: usize,
  len: usize,
  rng: u64,
}

impl Vf16 {
  /// Creates an empty filter sized for approximately `item_n` items at ~90%+ usable load factor.
  pub fn with_capacity(item_n: usize) -> Self {
    let (bucket_n, ar_mask) = layout(item_n);
    Self {
      bucket_li: vec![[0; SLOT_PER_BUCKET]; bucket_n],
      ar_mask,
      len: 0,
      rng: INIT_RNG,
    }
  }

  /// Inserts a pre-hashed 64-bit value, returning `Err(Error::Full)` with full rollback on overflow.
  pub fn insert_hash(&mut self, hash: u64) -> Result<(), Error> {
    try_insert(&mut self.bucket_li, self.ar_mask, &mut self.rng, hash)?;
    self.len += 1;
    Ok(())
  }

  /// Hashes `key` with `ihash::hash64` and inserts it into the filter.
  #[inline]
  pub fn insert_key(&mut self, key: &[u8]) -> Result<(), Error> {
    self.insert_hash(ihash::hash64(key))
  }

  /// Queries a pre-hashed 64-bit value using SIMD bucket matching.
  #[inline]
  pub fn contains_hash(&self, hash: u64) -> bool {
    if self.bucket_li.is_empty() {
      return false;
    }
    let (fp, i1, i2) = probe_pair(&self.bucket_li, self.ar_mask, hash);
    contains_pair_u16(self.bucket_li[i1], self.bucket_li[i2], fp)
  }

  /// Queries a raw key by hashing it with `ihash::hash64`.
  #[inline]
  pub fn contains_key(&self, key: &[u8]) -> bool {
    self.contains_hash(ihash::hash64(key))
  }

  /// Queries a batch of pre-hashed values into `out` using 4-way interleaving and `u16x8` SIMD.
  ///
  /// Only the overlapping prefix `hash_li.len().min(out.len())` is processed.
  pub fn contains_batch(&self, hash_li: &[u64], out: &mut [bool]) {
    let n = hash_li.len().min(out.len());
    if n == 0 {
      return;
    }
    if self.bucket_li.is_empty() {
      out[..n].fill(false);
      return;
    }
    let bucket_li = self.bucket_li.as_slice();
    let bucket_n = bucket_li.len();
    let ar_mask = self.ar_mask;
    let level = simd_level();
    dispatch!(level, simd => {
      let mut idx = 0;
      while idx + 4 <= n {
        let h0 = hash_li[idx];
        let h1 = hash_li[idx + 1];
        let h2 = hash_li[idx + 2];
        let h3 = hash_li[idx + 3];

        let fp0 = fp16(h0);
        let fp1 = fp16(h1);
        let fp2 = fp16(h2);
        let fp3 = fp16(h3);

        let a0 = primary_bucket(h0, bucket_n);
        let a1 = primary_bucket(h1, bucket_n);
        let a2 = primary_bucket(h2, bucket_n);
        let a3 = primary_bucket(h3, bucket_n);

        let b0 = alt_bucket(a0, fp0, bucket_n, ar_mask);
        let b1 = alt_bucket(a1, fp1, bucket_n, ar_mask);
        let b2 = alt_bucket(a2, fp2, bucket_n, ar_mask);
        let b3 = alt_bucket(a3, fp3, bucket_n, ar_mask);

        let r0 = contains_pair_u16_with(simd, bucket_li[a0], bucket_li[b0], fp0);
        let r1 = contains_pair_u16_with(simd, bucket_li[a1], bucket_li[b1], fp1);
        let r2 = contains_pair_u16_with(simd, bucket_li[a2], bucket_li[b2], fp2);
        let r3 = contains_pair_u16_with(simd, bucket_li[a3], bucket_li[b3], fp3);
        out[idx] = r0;
        out[idx + 1] = r1;
        out[idx + 2] = r2;
        out[idx + 3] = r3;
        idx += 4;
      }
      while idx < n {
        let (fp, i1, i2) = probe_pair(bucket_li, ar_mask, hash_li[idx]);
        out[idx] = contains_pair_u16_with(simd, bucket_li[i1], bucket_li[i2], fp);
        idx += 1;
      }
    });
  }

  /// Removes one matching copy of a pre-hashed value, returning `true` if removed.
  pub fn delete_hash(&mut self, hash: u64) -> bool {
    let removed = try_delete(&mut self.bucket_li, self.ar_mask, hash);
    if removed {
      self.len -= 1;
    }
    removed
  }

  /// Hashes `key` with `ihash::hash64` and removes one matching copy if present.
  #[inline]
  pub fn delete_key(&mut self, key: &[u8]) -> bool {
    self.delete_hash(ihash::hash64(key))
  }

  /// Returns the number of stored items.
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` if the filter contains no items.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Returns the total number of fingerprint slots in the filter.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.bucket_li.len() * SLOT_PER_BUCKET
  }

  /// Returns the current slot occupancy ratio in `0.0..=1.0`.
  #[inline]
  pub fn load_factor(&self) -> f64 {
    let cap = self.capacity();
    if cap == 0 {
      0.0
    } else {
      self.len as f64 / cap as f64
    }
  }

  /// Returns the fingerprint storage size in bytes.
  #[inline]
  pub fn bytes(&self) -> usize {
    self.bucket_li.len() * size_of::<[u16; SLOT_PER_BUCKET]>()
  }

  /// Removes all stored items while retaining the allocated bucket storage.
  #[inline]
  pub fn clear(&mut self) {
    self.bucket_li.fill([0; SLOT_PER_BUCKET]);
    self.len = 0;
    self.rng = INIT_RNG;
  }
}

#[cfg(feature = "test-support")]
#[inline(always)]
fn contains_hash_scalar_slots<T: SlotSpec>(
  bucket_li: &[[T; SLOT_PER_BUCKET]],
  ar_mask: usize,
  hash: u64,
) -> bool {
  if bucket_li.is_empty() {
    return false;
  }
  let (fp, i1, i2) = probe_pair(bucket_li, ar_mask, hash);
  bucket_li[i1].contains(&fp) || bucket_li[i2].contains(&fp)
}

/// Scalar reference lookup helpers gated by `test-support` for SIMD parity tests and benchmarks.
#[cfg(feature = "test-support")]
pub trait ScalarProbe {
  /// Queries a pre-hashed 64-bit value using scalar slot comparison.
  fn contains_hash_scalar(&self, hash: u64) -> bool;

  /// Queries a batch of pre-hashed values into `out` using scalar slot comparison.
  fn contains_batch_scalar(&self, hash_li: &[u64], out: &mut [bool]) {
    for (dst, &h) in out.iter_mut().zip(hash_li) {
      *dst = self.contains_hash_scalar(h);
    }
  }
}

#[cfg(feature = "test-support")]
impl ScalarProbe for Vf8 {
  #[inline]
  fn contains_hash_scalar(&self, hash: u64) -> bool {
    contains_hash_scalar_slots(&self.bucket_li, self.ar_mask, hash)
  }
}

#[cfg(feature = "test-support")]
impl ScalarProbe for Vf16 {
  #[inline]
  fn contains_hash_scalar(&self, hash: u64) -> bool {
    contains_hash_scalar_slots(&self.bucket_li, self.ar_mask, hash)
  }
}
