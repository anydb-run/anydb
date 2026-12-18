//! Document identifier sets grouped by compressed posting-list shard.

use core::ops::BitOrAssign;
use std::collections::BTreeMap;

use roaring::RoaringBitmap;

use crate::key::{CHUNK_BITS, CHUNK_MASK};

/// Set of document identifiers grouped by compressed shard.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DocSet {
  /// Shard id to its 16-bit document offsets.
  pub(crate) chunk_li: BTreeMap<u64, RoaringBitmap>,
}

impl DocSet {
  /// Creates an empty set.
  #[inline]
  pub fn new() -> Self {
    Self {
      chunk_li: BTreeMap::new(),
    }
  }

  /// Inserts one document id.
  pub fn insert(&mut self, doc_id: u64) {
    self
      .chunk_li
      .entry(doc_id >> CHUNK_BITS)
      .or_default()
      .insert((doc_id & CHUNK_MASK) as u32);
  }

  /// Removes one document id.
  pub fn remove(&mut self, doc_id: u64) -> bool {
    let chunk = doc_id >> CHUNK_BITS;
    let Some(bitmap) = self.chunk_li.get_mut(&chunk) else {
      return false;
    };
    let removed = bitmap.remove((doc_id & CHUNK_MASK) as u32);
    if bitmap.is_empty() {
      self.chunk_li.remove(&chunk);
    }
    removed
  }

  /// Whether the set contains `doc_id`.
  pub fn contains(&self, doc_id: u64) -> bool {
    self
      .chunk_li
      .get(&(doc_id >> CHUNK_BITS))
      .is_some_and(|bitmap| bitmap.contains((doc_id & CHUNK_MASK) as u32))
  }

  /// Number of documents.
  pub fn len(&self) -> u64 {
    self.chunk_li.values().map(RoaringBitmap::len).sum()
  }

  /// Number of populated 32-bit chunks.
  #[inline]
  pub fn chunk_cnt(&self) -> usize {
    self.chunk_li.len()
  }

  /// Whether the set is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.chunk_li.is_empty()
  }

  /// Iterates document ids in ascending order.
  pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
    self.chunk_li.iter().flat_map(|(chunk, bitmap)| {
      bitmap
        .iter()
        .map(move |offset| (chunk << CHUNK_BITS) | u64::from(offset))
    })
  }

  /// Intersects `self` with `other` in place, chunk by chunk.
  pub fn and_assign(&mut self, other: &Self) {
    self
      .chunk_li
      .retain(|chunk, bitmap| match other.chunk_li.get(chunk) {
        Some(other_bitmap) => {
          *bitmap &= other_bitmap;
          !bitmap.is_empty()
        }
        None => false,
      });
  }

  /// Unions `other` into `self` in place, chunk by chunk.
  pub fn or_assign(&mut self, other: &Self) {
    for (chunk, bitmap) in &other.chunk_li {
      self
        .chunk_li
        .entry(*chunk)
        .or_default()
        .bitor_assign(bitmap);
    }
  }

  /// Removes every element of `other` from `self`.
  pub fn difference_assign(&mut self, other: &Self) {
    self
      .chunk_li
      .retain(|chunk, bitmap| match other.chunk_li.get(chunk) {
        Some(other_bitmap) => {
          *bitmap -= other_bitmap;
          !bitmap.is_empty()
        }
        None => true,
      });
  }

  /// Builds the universe `0..=max_doc_id`.
  pub fn universe(max_doc_id: u64) -> Self {
    let mut out = Self::new();
    let last_chunk = max_doc_id >> CHUNK_BITS;
    for chunk in 0..=last_chunk {
      let last = if chunk == last_chunk {
        (max_doc_id & CHUNK_MASK) as u32
      } else {
        CHUNK_MASK as u32
      };
      let mut bitmap = RoaringBitmap::new();
      bitmap.insert_range(0..=last);
      if !bitmap.is_empty() {
        out.chunk_li.insert(chunk, bitmap);
      }
    }
    out
  }
}
