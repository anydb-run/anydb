//! Space-efficient `#![no_std]` UltraLogLog cardinality sketch with FGRA estimator.
//!
//! Implements Otmar Ertl's VLDB 2024 UltraLogLog algorithm using 8-bit registers
//! encoding `(k << 2) | h`, closed-form FGRA estimation (Algorithm 6), and
//! branchless `fearless_simd` register merging.

#![no_std]

extern crate alloc;

mod error;
mod fgra;
mod simd;
mod view;

use alloc::{vec, vec::Vec};

pub use error::Error;
pub use simd::{merge_bytes, merge_bytes_scalar, merge_reg_scalar};
pub use view::UltraLogLogRef;

/// Minimum supported precision parameter (`2^4 = 16` registers).
pub const MIN_PRECISION: u8 = 4;

/// Maximum supported precision parameter (`2^20 = 1,048,576` registers).
pub const MAX_PRECISION: u8 = 20;

/// Serialized header length in bytes (`b"ULL\x01"`, `p`, and 3 zero bytes).
pub const HEADER_LEN: usize = 8;

pub(crate) const MAGIC: [u8; 4] = *b"ULL\x01";

/// Mutable UltraLogLog cardinality sketch backed by `2^p` byte registers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UltraLogLog {
  p: u8,
  shift: u32,
  tail_mask: u64,
  reg_li: Vec<u8>,
}

impl UltraLogLog {
  /// Creates an empty sketch with precision `p` in `4..=20`.
  pub fn new(p: u8) -> Result<Self, Error> {
    if !(MIN_PRECISION..=MAX_PRECISION).contains(&p) {
      return Err(Error::InvalidPrecision);
    }
    let m = 1usize << p;
    Ok(Self {
      p,
      shift: u32::from(64 - p),
      tail_mask: (1u64 << p) - 1,
      reg_li: vec![0u8; m],
    })
  }

  /// Inserts a pre-computed 64-bit hash value into the sketch.
  #[inline]
  pub fn add_hash(&mut self, hash: u64) {
    let idx = (hash >> self.shift) as usize;
    // Set bottom `p` bits to 1 so leading_zeros stops at `64 - p`.
    let rem = (hash << self.p) | self.tail_mask;
    let rank = rem.leading_zeros() as u8 + 1;
    let encoded = rank << 2;
    let cur = &mut self.reg_li[idx];
    *cur = merge_reg_scalar(*cur, encoded);
  }

  /// Hashes an arbitrary byte slice with `ihash::hash64` and inserts it.
  #[inline]
  pub fn add_key(&mut self, key: &[u8]) {
    self.add_hash(ihash::hash64(key));
  }

  /// Inserts a batch of 64-bit hash values using 4-way loop unrolling for ILP.
  #[inline]
  pub fn add_hash_batch(&mut self, hash_li: &[u64]) {
    let shift = self.shift;
    let p = self.p;
    let tail_mask = self.tail_mask;
    let (chunk_li, rem_li) = hash_li.as_chunks::<4>();
    for chunk in chunk_li {
      let i0 = (chunk[0] >> shift) as usize;
      let i1 = (chunk[1] >> shift) as usize;
      let i2 = (chunk[2] >> shift) as usize;
      let i3 = (chunk[3] >> shift) as usize;

      let e0 = (((chunk[0] << p) | tail_mask).leading_zeros() as u8 + 1) << 2;
      let e1 = (((chunk[1] << p) | tail_mask).leading_zeros() as u8 + 1) << 2;
      let e2 = (((chunk[2] << p) | tail_mask).leading_zeros() as u8 + 1) << 2;
      let e3 = (((chunk[3] << p) | tail_mask).leading_zeros() as u8 + 1) << 2;

      self.reg_li[i0] = merge_reg_scalar(self.reg_li[i0], e0);
      self.reg_li[i1] = merge_reg_scalar(self.reg_li[i1], e1);
      self.reg_li[i2] = merge_reg_scalar(self.reg_li[i2], e2);
      self.reg_li[i3] = merge_reg_scalar(self.reg_li[i3], e3);
    }
    for &hash in rem_li {
      self.add_hash(hash);
    }
  }

  /// Merges another sketch of the same precision into `self` using SIMD.
  pub fn merge(&mut self, other: &Self) -> Result<(), Error> {
    if self.p != other.p {
      return Err(Error::PrecisionMismatch);
    }
    merge_bytes(&mut self.reg_li, &other.reg_li);
    Ok(())
  }

  /// Returns the estimated number of distinct elements using the FGRA estimator.
  #[inline]
  pub fn estimate(&self) -> f64 {
    fgra::estimate(&self.reg_li, self.p)
  }

  /// Returns the precision parameter `p` (`4..=20`).
  #[inline]
  pub fn precision(&self) -> u8 {
    self.p
  }

  /// Returns the number of register bytes (`2^p`).
  #[inline]
  pub fn len(&self) -> usize {
    self.reg_li.len()
  }

  /// Returns `true` if all registers are empty (`0`).
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.reg_li.iter().all(|&b| b == 0)
  }

  /// Resets all registers to zero.
  #[inline]
  pub fn clear(&mut self) {
    self.reg_li.fill(0);
  }

  /// Returns the raw register bytes of length `2^p`.
  #[inline]
  pub fn as_bytes(&self) -> &[u8] {
    &self.reg_li
  }

  /// Serializes the sketch with an 8-byte header followed by `2^p` register bytes.
  pub fn to_bytes(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN + self.reg_li.len());
    out.extend_from_slice(&MAGIC);
    out.push(self.p);
    out.extend_from_slice(&[0u8; 3]);
    out.extend_from_slice(&self.reg_li);
    out
  }

  /// Validates and deserializes a sketch produced by [`Self::to_bytes`].
  pub fn from_bytes(buf: &[u8]) -> Result<Self, Error> {
    let (p, reg_li) = view::parse_bytes(buf)?;
    Ok(Self {
      p,
      shift: u32::from(64 - p),
      tail_mask: (1u64 << p) - 1,
      reg_li: reg_li.to_vec(),
    })
  }

  /// Returns a zero-copy read-only view over this sketch's registers.
  #[inline]
  pub fn as_ref(&self) -> UltraLogLogRef<'_> {
    UltraLogLogRef::new_unchecked(self.p, &self.reg_li)
  }
}
