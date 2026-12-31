//! Bumped Ribbon Retrieval (BuRR) static key-value map.
//!
//! Stores a read-only mapping `f: S -> {0,1}^bits` (`bits` in `1..=64`) with
//! minimal overhead above the `n * bits` information-theoretic lower bound.
//! Input values are masked to the lowest `bits` bits during construction.
//! Keys absent from the build set return an arbitrary `bits`-wide value.

#![no_std]

extern crate alloc;

mod codec;
mod error;
mod hash;
mod layer;
mod simd;
mod view;

use alloc::{boxed::Box, vec::Vec};

pub use error::Error;
use fearless_simd::{Simd, dispatch};
pub use view::BurrMapRef;

use crate::{
  codec::{RawLayer, encode_fallback, encode_wire, encoded_len, lookup_fallback_raw, parse_wire},
  hash::{derive_row, mask_for_bits},
  layer::{Layer, MAX_LAYERS, build_cascade, is_bumped},
  simd::{dot_scalar, dot_simd, simd_level},
};

/// Owned static Bumped Ribbon Retrieval map.
#[derive(Debug, Clone)]
pub struct BurrMap {
  len: u32,
  bits: u8,
  layer_li: Box<[Layer]>,
  fallback_n: u32,
  fallback: Box<[u8]>,
}

impl BurrMap {
  fn from_owned_pairs(mut sorted: Vec<(u64, u64)>, bits: u8) -> Result<Self, Error> {
    let len = u32::try_from(sorted.len()).map_err(|_| Error::InvalidLayout)?;
    if len == 0 {
      return Ok(Self {
        len: 0,
        bits,
        layer_li: Box::new([]),
        fallback_n: 0,
        fallback: Box::new([]),
      });
    }
    sorted.sort_unstable_by_key(|&(h, _)| h);
    if sorted.windows(2).any(|w| w[0].0 == w[1].0) {
      return Err(Error::DuplicateKey);
    }
    let (layer_li, fallback_li) = build_cascade(&sorted, bits);
    let fallback_n = u32::try_from(fallback_li.len()).map_err(|_| Error::InvalidLayout)?;
    let fallback = encode_fallback(&fallback_li, bits).into_boxed_slice();
    Ok(Self {
      len,
      bits,
      layer_li: layer_li.into_boxed_slice(),
      fallback_n,
      fallback,
    })
  }

  /// Builds from pre-hashed `(hash, val)` pairs with value width `bits` in `1..=64`.
  ///
  /// Values are masked to the lowest `bits` bits. Duplicate input hashes return
  /// [`Error::DuplicateKey`].
  pub fn from_pairs(pair_li: &[(u64, u64)], bits: u8) -> Result<Self, Error> {
    if bits == 0 || bits > 64 {
      return Err(Error::InvalidBits);
    }
    if pair_li.is_empty() {
      return Self::from_owned_pairs(Vec::new(), bits);
    }
    let mask = mask_for_bits(bits);
    let sorted: Vec<(u64, u64)> = pair_li.iter().map(|&(h, v)| (h, v & mask)).collect();
    Self::from_owned_pairs(sorted, bits)
  }

  /// Builds from byte-slice keys and values, hashing each key with `ihash::hash64`.
  ///
  /// Values are masked to the lowest `bits` bits. Duplicate key hashes return
  /// [`Error::DuplicateKey`].
  pub fn from_key_vals<K: AsRef<[u8]>>(pair_li: &[(K, u64)], bits: u8) -> Result<Self, Error> {
    if bits == 0 || bits > 64 {
      return Err(Error::InvalidBits);
    }
    if pair_li.is_empty() {
      return Self::from_owned_pairs(Vec::new(), bits);
    }
    let mut hashed = Vec::with_capacity(pair_li.len());
    let mask = mask_for_bits(bits);
    for (key, val) in pair_li {
      hashed.push((ihash::hash64(key.as_ref()), *val & mask));
    }
    Self::from_owned_pairs(hashed, bits)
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
    dispatch!(level, simd => self.get_hash_from_layer_simd(simd, hash, 0))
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
      if let Some(first) = self.layer_li.first() {
        while i + 4 <= n {
          let h0 = hash_li[i];
          let h1 = hash_li[i + 1];
          let h2 = hash_li[i + 2];
          let h3 = hash_li[i + 3];
          let (s0, c0) = derive_row(h0, first.seed, first.slot_n);
          let (s1, c1) = derive_row(h1, first.seed, first.slot_n);
          let (s2, c2) = derive_row(h2, first.seed, first.slot_n);
          let (s3, c3) = derive_row(h3, first.seed, first.slot_n);
          out[i] = if !is_bumped(&first.bump, s0) {
            dot_simd(simd, &first.data, s0, self.bits, c0)
          } else {
            self.get_hash_from_layer_simd(simd, h0, 1)
          };
          out[i + 1] = if !is_bumped(&first.bump, s1) {
            dot_simd(simd, &first.data, s1, self.bits, c1)
          } else {
            self.get_hash_from_layer_simd(simd, h1, 1)
          };
          out[i + 2] = if !is_bumped(&first.bump, s2) {
            dot_simd(simd, &first.data, s2, self.bits, c2)
          } else {
            self.get_hash_from_layer_simd(simd, h2, 1)
          };
          out[i + 3] = if !is_bumped(&first.bump, s3) {
            dot_simd(simd, &first.data, s3, self.bits, c3)
          } else {
            self.get_hash_from_layer_simd(simd, h3, 1)
          };
          i += 4;
        }
      }
      while i < n {
        out[i] = self.get_hash_from_layer_simd(simd, hash_li[i], 0);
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
    for layer in &self.layer_li {
      let (start, coeff) = derive_row(hash, layer.seed, layer.slot_n);
      if !is_bumped(&layer.bump, start) {
        return dot_scalar(&layer.data, start, self.bits, coeff);
      }
    }
    lookup_fallback_raw(&self.fallback, self.fallback_n, self.bits, hash).unwrap_or(0)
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
  fn get_hash_from_layer_simd<S: Simd>(&self, simd: S, hash: u64, start_layer: usize) -> u64 {
    for layer in &self.layer_li[start_layer..] {
      let (start, coeff) = derive_row(hash, layer.seed, layer.slot_n);
      if !is_bumped(&layer.bump, start) {
        return dot_simd(simd, &layer.data, start, self.bits, coeff);
      }
    }
    lookup_fallback_raw(&self.fallback, self.fallback_n, self.bits, hash).unwrap_or(0)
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

  /// Serialized wire footprint in bytes, including headers, bump metadata,
  /// solution matrices, and any fallback entries.
  #[inline]
  pub fn bytes(&self) -> usize {
    encoded_len(&self.layer_li, self.fallback.len())
  }

  /// Relative space overhead above the `len * bits` information-theoretic lower bound.
  #[inline]
  pub fn overhead_ratio(&self) -> f64 {
    if self.len == 0 {
      return 0.0;
    }
    let total_bits = (self.bytes() * 8) as f64;
    let ideal_bits = (self.len as f64) * f64::from(self.bits);
    total_bits / ideal_bits - 1.0
  }

  /// Encodes the map into the versioned canonical wire format.
  pub fn to_bytes(&self) -> Vec<u8> {
    encode_wire(
      self.len,
      self.bits,
      &self.layer_li,
      self.fallback_n,
      &self.fallback,
    )
  }

  /// Decodes and validates an owned map from canonical wire bytes.
  pub fn from_bytes(buf: &[u8]) -> Result<Self, Error> {
    let parsed = parse_wire(buf)?;
    let mut layer_li = Vec::with_capacity(usize::from(parsed.layer_n));
    for raw in &parsed.layer_li[..usize::from(parsed.layer_n)] {
      layer_li.push(Layer {
        seed: raw.seed,
        slot_n: raw.slot_n,
        bump: raw.bump.to_vec().into_boxed_slice(),
        data: raw.data.to_vec().into_boxed_slice(),
      });
    }
    Ok(Self {
      len: parsed.len,
      bits: parsed.bits,
      layer_li: layer_li.into_boxed_slice(),
      fallback_n: parsed.fallback_n,
      fallback: parsed.fallback.to_vec().into_boxed_slice(),
    })
  }

  /// Returns a borrowed zero-copy view over this map.
  #[inline]
  pub fn as_ref(&self) -> BurrMapRef<'_> {
    let mut raw_li = [RawLayer::empty(); MAX_LAYERS];
    for (dst, layer) in raw_li.iter_mut().zip(self.layer_li.iter()) {
      *dst = RawLayer {
        seed: layer.seed,
        slot_n: layer.slot_n,
        bump: &layer.bump,
        data: &layer.data,
      };
    }
    BurrMapRef::from_parts(
      self.len,
      self.bits,
      self.layer_li.len() as u8,
      raw_li,
      self.fallback_n,
      &self.fallback,
    )
  }
}
