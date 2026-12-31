//! PtrHash minimal perfect hash function using Elias-Fano remapping and `fearless_simd`.

#![no_std]

extern crate alloc;

mod build;
mod codec;
mod error;
mod hash;
mod simd;
mod view;

use alloc::{boxed::Box, vec::Vec};

use eliasfano::EliasFano;
use ihash::hash64;

use crate::{
  build::build_table,
  codec::{HEADER_LEN, encode_header, validate_and_parse},
  hash::BucketFn,
};
pub use crate::{
  error::Error,
  view::{DEFAULT_BATCH_WINDOW, DEFAULT_STREAM_WINDOW, HashIndexStream, PtrMphRef},
};

/// Owned PtrHash minimal perfect hash function mapping `n` distinct keys onto `0..n`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PtrMph {
  len: usize,
  slot_count: u64,
  seed: u64,
  bucket_fn: BucketFn,
  pilot_li: Box<[u8]>,
  remap: EliasFano,
}

impl PtrMph {
  /// Builds a minimal perfect hash function from distinct pre-hashed 64-bit values.
  pub fn from_hashes(hash_li: &[u64]) -> Result<Self, Error> {
    let built = build_table(hash_li)?;
    Ok(Self {
      len: built.len,
      slot_count: built.slot_count,
      seed: built.seed,
      bucket_fn: built.bucket_fn,
      pilot_li: built.pilot_li,
      remap: built.remap,
    })
  }

  /// Hashes each key with `ihash::hash64` and builds a minimal perfect hash function.
  pub fn from_keys<K: AsRef<[u8]>>(key_li: &[K]) -> Result<Self, Error> {
    let mut hash_li = Vec::with_capacity(key_li.len());
    for key in key_li {
      hash_li.push(hash64(key.as_ref()));
    }
    Self::from_hashes(&hash_li)
  }

  /// Maps a pre-hashed 64-bit key to its unique slot index in `0..len` (or `0` when empty).
  #[inline]
  pub fn index_hash(&self, hash: u64) -> usize {
    self.as_ref().index_hash(hash)
  }

  /// Hashes `key` with `ihash::hash64` and maps it to its unique slot index in `0..len`.
  #[inline]
  pub fn index_key(&self, key: &[u8]) -> usize {
    self.as_ref().index_key(key)
  }

  /// Maps the common prefix of `hash_li` and `out` using SIMD batch mixing and a 16-key prefetch pipeline.
  #[inline]
  pub fn index_batch(&self, hash_li: &[u64], out: &mut [usize]) {
    self.as_ref().index_batch(hash_li, out);
  }

  /// Maps the common prefix of `hash_li` and `out` with a configurable `W`-key software prefetch window.
  #[inline]
  pub fn index_batch_window<const W: usize>(&self, hash_li: &[u64], out: &mut [usize]) {
    self.as_ref().index_batch_window::<W>(hash_li, out);
  }

  /// Streams slot indices for `hash_li` through a 32-key software prefetch ring buffer without heap allocation.
  #[inline]
  pub fn index_stream<I>(
    &self,
    hash_li: I,
  ) -> HashIndexStream<'_, I::IntoIter, DEFAULT_STREAM_WINDOW>
  where
    I: IntoIterator<Item = u64>,
  {
    self.as_ref().index_stream(hash_li)
  }

  /// Streams slot indices for `hash_li` through a `W`-key software prefetch ring buffer without heap allocation.
  #[inline]
  pub fn index_stream_window<const W: usize, I>(
    &self,
    hash_li: I,
  ) -> HashIndexStream<'_, I::IntoIter, W>
  where
    I: IntoIterator<Item = u64>,
  {
    self.as_ref().index_stream_window::<W, I>(hash_li)
  }

  /// Returns the number of indexed keys.
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` if the table contains no keys.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Returns the serialized size in bytes.
  #[inline]
  pub fn bytes(&self) -> usize {
    HEADER_LEN + self.pilot_li.len() + self.remap.bytes()
  }

  /// Returns the amortized space usage in bits per key.
  #[inline]
  pub fn bits_per_key(&self) -> f64 {
    if self.len == 0 {
      0.0
    } else {
      (self.bytes() as f64 * 8.0) / (self.len as f64)
    }
  }

  /// Serializes this table to a versioned wire buffer.
  pub fn to_bytes(&self) -> Vec<u8> {
    let remap_len = self.remap.bytes();
    let mut out = Vec::with_capacity(HEADER_LEN + self.pilot_li.len() + remap_len);
    encode_header(
      &mut out,
      self.len,
      self.pilot_li.len(),
      self.slot_count as usize,
      self.seed,
      remap_len,
    );
    out.extend_from_slice(&self.pilot_li);
    self.remap.encode_to(&mut out);
    out
  }

  /// Strictly validates and decodes an owned table from serialized wire bytes.
  pub fn from_bytes(buf: &[u8]) -> Result<Self, Error> {
    let parsed = validate_and_parse(buf)?;
    let remap = EliasFano::from(parsed.remap);
    Ok(Self {
      len: parsed.len,
      slot_count: parsed.slot_count as u64,
      seed: parsed.seed,
      bucket_fn: BucketFn::new(parsed.bucket_count as u64),
      pilot_li: Box::from(parsed.pilot_li),
      remap,
    })
  }

  /// Borrows a zero-copy view over this table.
  #[inline]
  pub fn as_ref(&self) -> PtrMphRef<'_> {
    PtrMphRef {
      len: self.len,
      slot_count: self.slot_count,
      seed: self.seed,
      bucket_fn: self.bucket_fn,
      pilot_li: &self.pilot_li,
      remap: self.remap.as_ref(),
    }
  }
}
