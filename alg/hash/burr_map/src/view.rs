//! Zero-copy borrowed view over serialized `BurrMap` bytes.

use fearless_simd::{Simd, dispatch};

use crate::{
  codec::{RawLayer, lookup_fallback_raw, parse_wire},
  error::Error,
  hash::derive_row,
  layer::{MAX_LAYERS, is_bumped},
  simd::{dot_scalar, dot_simd, simd_level},
};

/// Zero-copy borrowed view of a [`BurrMap`](crate::BurrMap) directly over wire bytes.
///
/// Construction validates the entire wire format without allocating on the heap
/// and requires no alignment beyond `&[u8]`.
#[derive(Debug, Clone, Copy)]
pub struct BurrMapRef<'a> {
  len: u32,
  bits: u8,
  layer_n: u8,
  layer_li: [RawLayer<'a>; MAX_LAYERS],
  fallback_n: u32,
  fallback: &'a [u8],
}

impl<'a> BurrMapRef<'a> {
  /// Validates and borrows a serialized map from `buf`.
  pub fn from_bytes(buf: &'a [u8]) -> Result<Self, Error> {
    let parsed = parse_wire(buf)?;
    Ok(Self {
      len: parsed.len,
      bits: parsed.bits,
      layer_n: parsed.layer_n,
      layer_li: parsed.layer_li,
      fallback_n: parsed.fallback_n,
      fallback: parsed.fallback,
    })
  }

  #[inline]
  pub(crate) fn from_parts(
    len: u32,
    bits: u8,
    layer_n: u8,
    layer_li: [RawLayer<'a>; MAX_LAYERS],
    fallback_n: u32,
    fallback: &'a [u8],
  ) -> Self {
    Self {
      len,
      bits,
      layer_n,
      layer_li,
      fallback_n,
      fallback,
    }
  }

  /// Queries the stored value for a pre-hashed `u64` key.
  ///
  /// Keys absent from the build set return an arbitrary `bits`-wide value.
  #[inline(always)]
  pub fn get_hash(&self, hash: u64) -> u64 {
    if self.len == 0 {
      return 0;
    }
    let level = simd_level();
    if level.is_fallback() {
      return self.get_hash_scalar(hash);
    }
    dispatch!(level, simd => self.get_hash_simd(simd, hash))
  }

  /// Queries the stored value for a raw byte key, hashing with `ihash::hash64`.
  #[inline(always)]
  pub fn get_key(&self, key: &[u8]) -> u64 {
    self.get_hash(ihash::hash64(key))
  }

  /// Batch queries over pre-hashed keys, writing to the common prefix of
  /// `hash_li` and `out`.
  #[inline]
  pub fn get_batch(&self, hash_li: &[u64], out: &mut [u64]) {
    let n = hash_li.len().min(out.len());
    if self.len == 0 {
      out[..n].fill(0);
      return;
    }
    let level = simd_level();
    if level.is_fallback() {
      self.get_batch_scalar(&hash_li[..n], &mut out[..n]);
      return;
    }
    dispatch!(level, simd => {
      let mut i = 0;
      if let Some(first) = self.layer_li.first()
        && self.layer_n > 0
      {
        while i + 4 <= n {
          let h0 = hash_li[i];
          let h1 = hash_li[i + 1];
          let h2 = hash_li[i + 2];
          let h3 = hash_li[i + 3];
          let (s0, c0) = derive_row(h0, first.seed, first.slot_n);
          let (s1, c1) = derive_row(h1, first.seed, first.slot_n);
          let (s2, c2) = derive_row(h2, first.seed, first.slot_n);
          let (s3, c3) = derive_row(h3, first.seed, first.slot_n);
          out[i] = if !is_bumped(first.bump, s0) {
            dot_simd(simd, first.data, s0, self.bits, c0)
          } else {
            self.get_hash_from_layer_simd(simd, h0, 1)
          };
          out[i + 1] = if !is_bumped(first.bump, s1) {
            dot_simd(simd, first.data, s1, self.bits, c1)
          } else {
            self.get_hash_from_layer_simd(simd, h1, 1)
          };
          out[i + 2] = if !is_bumped(first.bump, s2) {
            dot_simd(simd, first.data, s2, self.bits, c2)
          } else {
            self.get_hash_from_layer_simd(simd, h2, 1)
          };
          out[i + 3] = if !is_bumped(first.bump, s3) {
            dot_simd(simd, first.data, s3, self.bits, c3)
          } else {
            self.get_hash_from_layer_simd(simd, h3, 1)
          };
          i += 4;
        }
      }
      while i < n {
        out[i] = self.get_hash_simd(simd, hash_li[i]);
        i += 1;
      }
    });
  }

  /// Scalar single-key query for parity checking and benchmarking.
  #[inline]
  pub fn get_hash_scalar(&self, hash: u64) -> u64 {
    if self.len == 0 {
      return 0;
    }
    for layer in &self.layer_li[..usize::from(self.layer_n)] {
      let (start, coeff) = derive_row(hash, layer.seed, layer.slot_n);
      if !is_bumped(layer.bump, start) {
        return dot_scalar(layer.data, start, self.bits, coeff);
      }
    }
    lookup_fallback_raw(self.fallback, self.fallback_n, self.bits, hash).unwrap_or(0)
  }

  /// Scalar batch query for parity checking and benchmarking.
  #[inline]
  pub fn get_batch_scalar(&self, hash_li: &[u64], out: &mut [u64]) {
    let n = hash_li.len().min(out.len());
    for (&hash, dst) in hash_li[..n].iter().zip(out[..n].iter_mut()) {
      *dst = self.get_hash_scalar(hash);
    }
  }

  #[inline(always)]
  fn get_hash_simd<S: Simd>(&self, simd: S, hash: u64) -> u64 {
    self.get_hash_from_layer_simd(simd, hash, 0)
  }

  #[inline(always)]
  fn get_hash_from_layer_simd<S: Simd>(&self, simd: S, hash: u64, start_layer: usize) -> u64 {
    for layer in &self.layer_li[start_layer..usize::from(self.layer_n)] {
      let (start, coeff) = derive_row(hash, layer.seed, layer.slot_n);
      if !is_bumped(layer.bump, start) {
        return dot_simd(simd, layer.data, start, self.bits, coeff);
      }
    }
    lookup_fallback_raw(self.fallback, self.fallback_n, self.bits, hash).unwrap_or(0)
  }

  /// Number of stored keys.
  #[inline(always)]
  pub fn len(&self) -> usize {
    self.len as usize
  }

  /// Returns `true` when the map holds no keys.
  #[inline(always)]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Value width in bits (`1..=64`).
  #[inline(always)]
  pub fn bits(&self) -> u8 {
    self.bits
  }
}
