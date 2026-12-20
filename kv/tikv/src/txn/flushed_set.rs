//! Hash-indexed key vectors and reference-counted flushed key set.

use core::mem::take;

use ihash::HashMap;
use smallvec::SmallVec;

/// Hash-indexed lookup over a key vector that stores each key exactly once.
///
/// The bucket holds only offsets into the owning vector, and every hit is
/// confirmed against the original bytes, so a hash collision can never hide a
/// distinct key. This replaces the per-set `Vec<u8>` clones that used to keep a
/// second copy of every buffer and lock key.
pub(super) type KeyIdxMap = HashMap<u64, SmallVec<[u32; 1]>>;

/// Appends `idx` to the bucket of `key`.
#[inline]
pub(super) fn idx_push(idx_map: &mut KeyIdxMap, key: &[u8], idx: usize) {
  let idx = u32::try_from(idx).unwrap_or(u32::MAX);
  idx_map.entry(ihash::hash64(key)).or_default().push(idx);
}

/// Finds the offset of `key` in the indexed vector.
#[inline]
pub(super) fn idx_find<T>(
  idx_map: &KeyIdxMap,
  key_li: &[T],
  key: &[u8],
  slot_key: impl Fn(&T) -> &[u8],
) -> Option<usize> {
  let bucket = idx_map.get(&ihash::hash64(key))?;
  // The buckets only grow, so the newest offset of a rewritten key is the
  // last one and wins over an older copy.
  bucket.iter().rev().copied().find_map(|idx| {
    let slot = key_li.get(idx as usize)?;
    (slot_key(slot) == key).then_some(idx as usize)
  })
}

/// Keys persisted by pipelined flushes.
///
/// Membership is answered by a hash bucket that stores only offsets into the
/// insertion-ordered key list, so each key is kept exactly once instead of
/// being cloned into a separate set. A bucket hit is confirmed against the
/// original bytes, so a collision can never hide a distinct key. Every key
/// carries the number of in-flight or successful chunks that wrote it, so a
/// failed chunk only drops its own reference and never erases a key another
/// chunk already persisted.
#[derive(Debug, Clone, Default)]
pub(crate) struct FlushedKeySet {
  pub(super) key_li: Vec<Vec<u8>>,
  /// Reference count of each key, parallel to `key_li`.
  ref_cnt_li: Vec<u32>,
  /// Indices into `key_li` sorted by key bytes for range scans.
  sort_idx_li: Vec<u32>,
  idx_map: KeyIdxMap,
}

impl FlushedKeySet {
  /// Creates an empty set.
  pub fn new() -> Self {
    Self::default()
  }

  /// Records one chunk of persisted keys, merging its new keys into the
  /// sorted index in one linear pass instead of shifting the index per key.
  pub fn insert_li(&mut self, key_li: &[Vec<u8>]) {
    let mut new_li = Vec::new();
    for key in key_li {
      let hash = ihash::hash64(key);
      if let Some(idx) = self.find_idx(hash, key) {
        self.ref_cnt_li[idx] = self.ref_cnt_li[idx].saturating_add(1);
        continue;
      }
      let idx = self.key_li.len();
      let idx = u32::try_from(idx).unwrap_or(u32::MAX);
      self.idx_map.entry(hash).or_default().push(idx);
      self.key_li.push(key.clone());
      self.ref_cnt_li.push(1);
      new_li.push(idx);
    }
    if new_li.is_empty() {
      return;
    }
    let key_ref = &self.key_li;
    new_li.sort_unstable_by(|&left, &right| key_ref[left as usize].cmp(&key_ref[right as usize]));
    if self.sort_idx_li.is_empty() {
      self.sort_idx_li = new_li;
      return;
    }
    let old_li = take(&mut self.sort_idx_li);
    let mut merged = Vec::with_capacity(old_li.len().saturating_add(new_li.len()));
    let (mut old_pos, mut new_pos) = (0_usize, 0_usize);
    while old_pos < old_li.len() && new_pos < new_li.len() {
      let old_idx = old_li[old_pos];
      let new_idx = new_li[new_pos];
      if key_ref[old_idx as usize] <= key_ref[new_idx as usize] {
        merged.push(old_idx);
        old_pos += 1;
      } else {
        merged.push(new_idx);
        new_pos += 1;
      }
    }
    merged.extend_from_slice(&old_li[old_pos..]);
    merged.extend_from_slice(&new_li[new_pos..]);
    self.sort_idx_li = merged;
  }

  /// Offset of `key`, confirmed against the original bytes.
  fn find_idx(&self, hash: u64, key: &[u8]) -> Option<usize> {
    self
      .idx_map
      .get(&hash)?
      .iter()
      .rev()
      .copied()
      .find_map(|idx| {
        let slot = self.key_li.get(idx as usize)?;
        (slot.as_slice() == key).then_some(idx as usize)
      })
  }

  /// Whether `key` was persisted by a flush.
  #[inline]
  pub fn contains(&self, key: &[u8]) -> bool {
    self.idx_map.get(&ihash::hash64(key)).is_some_and(|bucket| {
      bucket
        .iter()
        .any(|&idx| self.key_li[idx as usize].as_slice() == key)
    })
  }

  /// First persisted key, in flush order.
  #[inline]
  pub fn first(&self) -> Option<&Vec<u8>> {
    self.key_li.first()
  }

  /// Drops every recorded key.
  pub fn clear(&mut self) {
    self.key_li.clear();
    self.ref_cnt_li.clear();
    self.sort_idx_li.clear();
    self.idx_map.clear();
  }

  /// Key offset at `pos` in ascending key order.
  #[inline]
  pub fn sorted_key(&self, pos: usize) -> Option<&[u8]> {
    let idx = *self.sort_idx_li.get(pos)? as usize;
    self.key_li.get(idx).map(Vec::as_slice)
  }

  /// Number of sorted flushed keys.
  #[inline]
  pub fn sorted_len(&self) -> usize {
    self.sort_idx_li.len()
  }

  /// Sorted positions covering `[begin, end)`.
  pub fn sorted_range(&self, begin: &[u8], end: &[u8]) -> (usize, usize) {
    let start = self
      .sort_idx_li
      .partition_point(|&idx| self.key_li[idx as usize].as_slice() < begin);
    let stop = if end.is_empty() {
      self.sort_idx_li.len()
    } else {
      self
        .sort_idx_li
        .partition_point(|&idx| self.key_li[idx as usize].as_slice() < end)
    };
    (start, stop)
  }

  /// Releases one reference of every key written by one failed flush chunk.
  ///
  /// A key survives while another in-flight or successful chunk still refers to
  /// it, so revoking an earlier chunk can never erase a key a later chunk
  /// already persisted.
  pub fn remove_li(&mut self, key_li: &[Vec<u8>]) {
    if key_li.is_empty() {
      return;
    }
    for key in key_li {
      let Some(idx) = self.find_idx(ihash::hash64(key), key) else {
        continue;
      };
      let cnt = &mut self.ref_cnt_li[idx];
      *cnt = cnt.saturating_sub(1);
    }
    if self.ref_cnt_li.iter().all(|cnt| *cnt != 0) {
      return;
    }
    let mut kept_key_li = Vec::with_capacity(self.key_li.len());
    let mut kept_cnt_li = Vec::with_capacity(self.key_li.len());
    for (key, cnt) in self.key_li.drain(..).zip(self.ref_cnt_li.drain(..)) {
      if cnt != 0 {
        kept_key_li.push(key);
        kept_cnt_li.push(cnt);
      }
    }
    self.key_li = kept_key_li;
    self.ref_cnt_li = kept_cnt_li;
    self.idx_map.clear();
    for (idx, key) in self.key_li.iter().enumerate() {
      idx_push(&mut self.idx_map, key, idx);
    }
    let mut sort_idx_li: Vec<u32> = (0..self.key_li.len() as u32).collect();
    let key_li = &self.key_li;
    sort_idx_li
      .sort_unstable_by(|&left, &right| key_li[left as usize].cmp(&key_li[right as usize]));
    self.sort_idx_li = sort_idx_li;
  }
}
