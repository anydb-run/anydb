//! Bucketed 64-bit document identifier sets backed by per-shard `RoaringBitmap`s.

use core::ops::BitOrAssign;
use std::collections::{BTreeMap, btree_map};

use roaring::RoaringBitmap;

use crate::error::ShardErr;

/// Default maximum number of shards allocated by [`ShardedDocSet::universe`].
pub const DEFAULT_MAX_UNIVERSE_CHUNKS: usize = 65_536;

/// Set of 64-bit document identifiers partitioned into `2^CHUNK_BITS`-sized shards.
///
/// Every stored shard bitmap is guaranteed to be non-empty and to contain only
/// offsets in `0..=Self::MAX_OFFSET`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardedDocSet<const CHUNK_BITS: u32 = 16> {
  chunk_li: BTreeMap<u64, RoaringBitmap>,
}

/// Repairs only the in-flight shard if the caller unwinds during a mutation.
struct ShardEdit<'a, const CHUNK_BITS: u32> {
  set: &'a mut ShardedDocSet<CHUNK_BITS>,
  active: Option<u64>,
}

impl<const CHUNK_BITS: u32> Drop for ShardEdit<'_, CHUNK_BITS> {
  fn drop(&mut self) {
    if let Some(chunk) = self.active
      && let btree_map::Entry::Occupied(mut entry) = self.set.chunk_li.entry(chunk)
    {
      let bitmap = entry.get_mut();
      strip_out_of_range(bitmap, ShardedDocSet::<CHUNK_BITS>::MAX_OFFSET);
      if bitmap.is_empty() {
        entry.remove();
      }
    }
  }
}

impl<const CHUNK_BITS: u32> Default for ShardedDocSet<CHUNK_BITS> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<const CHUNK_BITS: u32> ShardedDocSet<CHUNK_BITS> {
  /// Number of document identifiers addressable within a single shard.
  ///
  /// Compile-time bounds check requires `CHUNK_BITS` to be in `1..=32` so all
  /// shard-local offsets fit in `u32`.
  pub const SHARD_DOC_CNT: u64 = [1_u64 << (if CHUNK_BITS <= 32 { CHUNK_BITS } else { 32 })]
    [(CHUNK_BITS == 0 || CHUNK_BITS > 32) as usize];

  /// Inclusive maximum shard-local offset (`SHARD_DOC_CNT - 1`).
  pub const MAX_OFFSET: u64 = Self::SHARD_DOC_CNT - 1;

  /// Creates an empty sharded document set.
  #[inline]
  pub const fn new() -> Self {
    Self {
      chunk_li: BTreeMap::new(),
    }
  }

  #[inline]
  const fn split(doc_id: u64) -> (u64, u32) {
    (doc_id >> CHUNK_BITS, (doc_id & Self::MAX_OFFSET) as u32)
  }

  #[inline]
  fn check_chunk(chunk: u64) -> Result<(), ShardErr> {
    if chunk > u64::MAX >> CHUNK_BITS {
      return Err(ShardErr::Corrupt("shard id exceeds document id width"));
    }
    Ok(())
  }

  /// Inserts `doc_id` into its corresponding shard.
  pub fn insert(&mut self, doc_id: u64) {
    let (chunk, offset) = Self::split(doc_id);
    self.chunk_li.entry(chunk).or_default().insert(offset);
  }

  /// Removes `doc_id`, returning `true` if it was present and pruning empty shards.
  pub fn remove(&mut self, doc_id: u64) -> bool {
    let (chunk, offset) = Self::split(doc_id);
    let Some(bitmap) = self.chunk_li.get_mut(&chunk) else {
      return false;
    };
    let removed = bitmap.remove(offset);
    if bitmap.is_empty() {
      self.chunk_li.remove(&chunk);
    }
    removed
  }

  /// Returns `true` if `doc_id` is in the set.
  pub fn contains(&self, doc_id: u64) -> bool {
    let (chunk, offset) = Self::split(doc_id);
    self
      .chunk_li
      .get(&chunk)
      .is_some_and(|bitmap| bitmap.contains(offset))
  }

  /// Total number of document identifiers across all shards.
  pub fn len(&self) -> u64 {
    self.chunk_li.values().map(RoaringBitmap::len).sum()
  }

  /// Number of populated shards.
  #[inline]
  pub fn chunk_cnt(&self) -> usize {
    self.chunk_li.len()
  }

  /// Returns `true` if the set contains no document identifiers.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.chunk_li.is_empty()
  }

  /// Iterates all document identifiers in ascending order.
  pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
    self.chunk_li.iter().flat_map(|(chunk, bitmap)| {
      bitmap
        .iter()
        .map(move |offset| (chunk << CHUNK_BITS) | u64::from(offset))
    })
  }

  /// Intersects `self` with `other` in place, shard by shard.
  pub fn and_assign(&mut self, other: &Self) {
    if self.chunk_li.is_empty() {
      return;
    }
    if other.chunk_li.is_empty() {
      self.chunk_li.clear();
      return;
    }
    if other.chunk_li.len().saturating_mul(4) < self.chunk_li.len() {
      let mut out = BTreeMap::new();
      for (&chunk, other_bitmap) in &other.chunk_li {
        if let Some(mut self_bitmap) = self.chunk_li.remove(&chunk) {
          self_bitmap &= other_bitmap;
          if !self_bitmap.is_empty() {
            out.insert(chunk, self_bitmap);
          }
        }
      }
      self.chunk_li = out;
      return;
    }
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

  /// Unions `other` into `self` in place, shard by shard.
  pub fn or_assign(&mut self, other: &Self) {
    if other.chunk_li.is_empty() {
      return;
    }
    for (chunk, bitmap) in &other.chunk_li {
      self
        .chunk_li
        .entry(*chunk)
        .or_default()
        .bitor_assign(bitmap);
    }
  }

  /// Removes every document identifier present in `other` from `self`.
  pub fn difference_assign(&mut self, other: &Self) {
    if self.chunk_li.is_empty() || other.chunk_li.is_empty() {
      return;
    }
    if other.chunk_li.len().saturating_mul(4) < self.chunk_li.len() {
      for (&chunk, other_bitmap) in &other.chunk_li {
        if let btree_map::Entry::Occupied(mut entry) = self.chunk_li.entry(chunk) {
          *entry.get_mut() -= other_bitmap;
          if entry.get().is_empty() {
            entry.remove();
          }
        }
      }
      return;
    }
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

  /// Builds the dense universe set `0..=max_doc_id`, bounded by [`DEFAULT_MAX_UNIVERSE_CHUNKS`].
  pub fn universe(max_doc_id: u64) -> Result<Self, ShardErr> {
    Self::universe_with_limit(max_doc_id, DEFAULT_MAX_UNIVERSE_CHUNKS)
  }

  /// Builds the dense universe set `0..=max_doc_id`, rejecting allocations exceeding `max_chunks`.
  pub fn universe_with_limit(max_doc_id: u64, max_chunks: usize) -> Result<Self, ShardErr> {
    let (last_chunk, last_off) = Self::split(max_doc_id);
    let chunk_cnt = last_chunk.saturating_add(1);
    if last_chunk >= max_chunks as u64 {
      return Err(ShardErr::ShardLimitExceeded {
        chunk_cnt,
        max_chunks,
      });
    }
    let mut out = Self::new();
    let full_last = Self::MAX_OFFSET as u32;
    for chunk in 0..=last_chunk {
      let last = if chunk == last_chunk {
        last_off
      } else {
        full_last
      };
      let mut bitmap = RoaringBitmap::new();
      bitmap.insert_range(0..=last);
      if !bitmap.is_empty() {
        out.chunk_li.insert(chunk, bitmap);
      }
    }
    Ok(out)
  }

  /// Returns `true` if `chunk` has a populated shard bitmap.
  #[inline]
  pub fn contains_chunk(&self, chunk: u64) -> bool {
    self.chunk_li.contains_key(&chunk)
  }

  /// Returns a shared reference to the bitmap stored for `chunk`, if present.
  #[inline]
  pub fn chunk(&self, chunk: u64) -> Option<&RoaringBitmap> {
    self.chunk_li.get(&chunk)
  }

  /// Removes and returns the bitmap stored for `chunk`, if present.
  #[inline]
  pub fn take_chunk(&mut self, chunk: u64) -> Option<RoaringBitmap> {
    self.chunk_li.remove(&chunk)
  }

  /// Unions a shard-local `bitmap` into `chunk`, ignoring empty inputs and
  /// rejecting unrepresentable shard IDs or offsets greater than [`Self::MAX_OFFSET`].
  pub fn union_chunk(&mut self, chunk: u64, bitmap: RoaringBitmap) -> Result<(), ShardErr> {
    Self::check_chunk(chunk)?;
    if let Some(max_off) = bitmap.max().map(u64::from)
      && max_off > Self::MAX_OFFSET
    {
      return Err(ShardErr::OffsetOutOfRange {
        offset: max_off,
        max_offset: Self::MAX_OFFSET,
      });
    }
    if bitmap.is_empty() {
      return Ok(());
    }
    match self.chunk_li.entry(chunk) {
      btree_map::Entry::Vacant(entry) => {
        entry.insert(bitmap);
      }
      btree_map::Entry::Occupied(mut entry) => *entry.get_mut() |= bitmap,
    }
    Ok(())
  }

  /// Mutates one shard bitmap in place through `f`, automatically clamping any
  /// out-of-range offsets, pruning empty shards, and reporting [`ShardErr::OffsetOutOfRange`]
  /// if `f` inserted an offset greater than [`Self::MAX_OFFSET`].
  /// An unrepresentable shard ID is rejected before calling `f`.
  /// If `f` unwinds, valid changes remain and shard bounds are still enforced.
  pub fn update_chunk(
    &mut self,
    chunk: u64,
    f: impl FnOnce(&mut RoaringBitmap),
  ) -> Result<(), ShardErr> {
    Self::check_chunk(chunk)?;
    let mut edit = ShardEdit {
      set: self,
      active: Some(chunk),
    };
    let bitmap = edit.set.chunk_li.entry(chunk).or_default();
    f(bitmap);
    let oob = strip_out_of_range(bitmap, Self::MAX_OFFSET);
    if bitmap.is_empty() {
      edit.set.chunk_li.remove(&chunk);
    }
    edit.active = None;
    if let Some(offset) = oob {
      return Err(ShardErr::OffsetOutOfRange {
        offset,
        max_offset: Self::MAX_OFFSET,
      });
    }
    Ok(())
  }

  /// Mutates populated shards in ascending order through `f`, enforcing
  /// `offset <= Self::MAX_OFFSET` and pruning emptied shards even if `f` unwinds.
  pub fn update_chunks(
    &mut self,
    mut f: impl FnMut(u64, &mut RoaringBitmap),
  ) -> Result<(), ShardErr> {
    let mut oob: Option<u64> = None;
    let mut edit = ShardEdit {
      set: self,
      active: None,
    };
    let active = &mut edit.active;
    edit.set.chunk_li.retain(|&chunk, bitmap| {
      *active = Some(chunk);
      f(chunk, bitmap);
      if let Some(offset) = strip_out_of_range(bitmap, Self::MAX_OFFSET) {
        oob.get_or_insert(offset);
      }
      *active = None;
      !bitmap.is_empty()
    });
    if let Some(offset) = oob {
      return Err(ShardErr::OffsetOutOfRange {
        offset,
        max_offset: Self::MAX_OFFSET,
      });
    }
    Ok(())
  }

  /// Iterates `(chunk_id, bitmap)` pairs in ascending shard order.
  #[inline]
  pub fn chunks(&self) -> btree_map::Iter<'_, u64, RoaringBitmap> {
    self.chunk_li.iter()
  }

  /// Retains only populated shards satisfying predicate `f`.
  #[inline]
  pub fn retain_chunks(&mut self, mut f: impl FnMut(u64, &RoaringBitmap) -> bool) {
    self
      .chunk_li
      .retain(|&chunk, bitmap| !bitmap.is_empty() && f(chunk, bitmap));
  }
}

fn strip_out_of_range(bitmap: &mut RoaringBitmap, max_offset: u64) -> Option<u64> {
  if let Some(max_off) = bitmap.max().map(u64::from)
    && max_off > max_offset
  {
    let first_invalid = (max_offset as u32).saturating_add(1);
    bitmap.remove_range(first_invalid..=u32::MAX);
    return Some(max_off);
  }
  None
}
