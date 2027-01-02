//! SwissTable 16-slot SIMD multi-map with intrusive row chains for SQL hash joins.

use alloc::{vec, vec::Vec};
use core::mem::size_of;

use fearless_simd::{Simd, dispatch};

use crate::{
  error::Error,
  layout::{GROUP_WIDTH, MAX_GROUPS, estimate_bytes, max_load, rehash_groups, table_groups},
  simd::{EMPTY_CTRL, h2, match_byte_with, match_empty_with, simd_level},
};

/// Sentinel terminating an intrusive row chain.
pub const CHAIN_END: u32 = u32::MAX;

/// Payload stored per occupied slot (`hash` enables exact 64-bit collision rejection).
#[derive(Clone, Copy)]
struct MultiSlot {
  hash: u64,
  head: u32,
}

const EMPTY_SLOT: MultiSlot = MultiSlot {
  hash: 0,
  head: CHAIN_END,
};

/// Open-addressing hash multi-map with 16-slot SIMD control groups and intrusive row chains.
///
/// Tracks occupied distinct-hash slots separately from total row count so heavily
/// skewed duplicate keys stay compact. Uses a 7/8 (87.5%) max load factor and
/// rejects overflow beyond `u32::MAX - 1` rows with [`Error::RowLimitExceeded`].
#[derive(Clone)]
pub struct FlatMultiMap {
  ctrl_li: Vec<[u8; GROUP_WIDTH]>,
  slot_li: Vec<MultiSlot>,
  next_li: Vec<u32>,
  group_mask: usize,
  occupied_cnt: usize,
  growth_left: usize,
  epoch: u64,
}

impl Default for FlatMultiMap {
  fn default() -> Self {
    Self::new(0)
  }
}

impl FlatMultiMap {
  /// Allocates a table sized for approximately `row_hint` distinct build rows.
  pub fn new(row_hint: usize) -> Self {
    let groups = table_groups(row_hint);
    let cap = groups * GROUP_WIDTH;
    Self {
      ctrl_li: vec![[EMPTY_CTRL; GROUP_WIDTH]; groups],
      slot_li: vec![EMPTY_SLOT; cap],
      next_li: Vec::with_capacity(row_hint),
      group_mask: groups - 1,
      occupied_cnt: 0,
      growth_left: max_load(cap),
      epoch: 1,
    }
  }

  /// Clears all rows and control bytes while retaining backing allocations.
  pub fn clear(&mut self) {
    self.ctrl_li.fill([EMPTY_CTRL; GROUP_WIDTH]);
    self.slot_li.fill(EMPTY_SLOT);
    self.next_li.clear();
    self.occupied_cnt = 0;
    self.growth_left = max_load(self.slot_li.len());
    self.epoch = self.epoch.wrapping_add(1).max(1);
  }

  /// Releases all heap allocations immediately. Subsequent pushes re-allocate transparently.
  pub fn release(&mut self) {
    self.ctrl_li = Vec::new();
    self.slot_li = Vec::new();
    self.next_li = Vec::new();
    self.group_mask = 0;
    self.occupied_cnt = 0;
    self.growth_left = 0;
    self.epoch = self.epoch.wrapping_add(1).max(1);
  }

  /// Returns current heap capacity in bytes occupied by control groups, slots, and row links.
  #[inline]
  pub fn heap_bytes(&self) -> usize {
    self.ctrl_li.capacity() * size_of::<[u8; GROUP_WIDTH]>()
      + self.slot_li.capacity() * size_of::<MultiSlot>()
      + self.next_li.capacity() * size_of::<u32>()
  }

  /// Estimates heap capacity in bytes required by [`Self::new`].
  #[inline]
  pub fn estimate_heap_bytes(row_hint: usize) -> usize {
    estimate_bytes::<MultiSlot>(row_hint, row_hint.saturating_mul(size_of::<u32>()))
  }

  /// Worst-case retained bytes after pushing `add_rows` more build rows,
  /// including transient old and new backing arrays during the final rehash.
  pub fn peak_after_push_byte(&self, add_rows: usize) -> usize {
    if add_rows == 0 {
      return self.heap_bytes();
    }
    let old_groups = self.slot_li.len() / GROUP_WIDTH;
    let table_peak = if old_groups == 0
      || (self.occupied_cnt == 0 && self.next_li.is_empty() && add_rows > self.growth_left)
    {
      multi_table_bytes(table_groups(add_rows))
    } else if add_rows <= self.growth_left {
      self.current_table_bytes()
    } else {
      let final_occupied = self.occupied_cnt.saturating_add(add_rows);
      let mut groups = old_groups;
      while groups < MAX_GROUPS && max_load(groups.saturating_mul(GROUP_WIDTH)) < final_occupied {
        groups = groups.saturating_mul(2).min(MAX_GROUPS);
      }
      if groups > old_groups {
        multi_table_bytes((groups / 2).saturating_add(groups))
      } else {
        self.current_table_bytes()
      }
    };
    let next_cap = grown_vec_cap(self.next_li.capacity(), self.next_li.len(), add_rows);
    table_peak.saturating_add(next_cap.saturating_mul(size_of::<u32>()))
  }

  /// Worst-case peak bytes of a freshly cleared or released table holding `row_cnt` build rows.
  #[inline]
  pub fn estimate_peak_byte(row_cnt: usize) -> usize {
    multi_table_bytes(table_groups(row_cnt))
      .saturating_add(row_cnt.saturating_mul(size_of::<u32>()))
  }

  #[inline]
  fn current_table_bytes(&self) -> usize {
    self
      .ctrl_li
      .capacity()
      .saturating_mul(size_of::<[u8; GROUP_WIDTH]>())
      .saturating_add(
        self
          .slot_li
          .capacity()
          .saturating_mul(size_of::<MultiSlot>()),
      )
  }

  /// Total number of build rows appended (including `None` null-key rows).
  #[inline]
  pub fn len(&self) -> usize {
    self.next_li.len()
  }

  /// Returns `true` when no build rows have been appended.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.next_li.is_empty()
  }

  /// Number of distinct 64-bit hashes stored in the slot array.
  #[inline]
  pub fn distinct_len(&self) -> usize {
    self.occupied_cnt
  }

  /// Appends a batch of build row hashes, linking duplicates via head insertion.
  pub fn push_many(&mut self, hash_li: &[Option<u64>]) -> Result<(), Error> {
    if (self.slot_li.is_empty()
      || (self.occupied_cnt == 0 && self.next_li.is_empty() && hash_li.len() > self.growth_left))
      && !hash_li.is_empty()
    {
      let epoch = self.epoch;
      self.release();
      *self = Self::new(hash_li.len());
      self.epoch = epoch;
    }
    self.next_li.reserve(hash_li.len());
    let level = simd_level();
    dispatch!(level, simd => self.push_batch_with(simd, hash_li))
  }

  fn push_batch_with<S: Simd>(&mut self, simd: S, hash_li: &[Option<u64>]) -> Result<(), Error> {
    for opt_hash in hash_li {
      let row_u32 = u32::try_from(self.next_li.len()).map_err(|_| Error::RowLimitExceeded)?;
      if row_u32 == CHAIN_END {
        return Err(Error::RowLimitExceeded);
      }
      let Some(hash) = *opt_hash else {
        self.next_li.push(CHAIN_END);
        continue;
      };
      self.insert_row_with(simd, hash, row_u32);
    }
    Ok(())
  }

  /// Inserts one `(hash, row_id)` pair into the table.
  #[inline]
  fn insert_row_with<S: Simd>(&mut self, simd: S, hash: u64, row_id: u32) {
    let tag = h2(hash);
    loop {
      let mut g = (hash as usize) & self.group_mask;
      loop {
        let base = g * GROUP_WIDTH;
        let ctrl_group = &self.ctrl_li[g];
        let mut match_mask = match_byte_with(simd, ctrl_group, tag);
        while match_mask != 0 {
          let lane = match_mask.trailing_zeros() as usize;
          match_mask &= match_mask - 1;
          let idx = base + lane;
          if self.slot_li[idx].hash == hash {
            self.next_li.push(self.slot_li[idx].head);
            self.slot_li[idx].head = row_id;
            return;
          }
        }
        let empty_mask = match_empty_with(simd, ctrl_group);
        if empty_mask != 0 {
          if self.growth_left == 0 {
            self.grow();
            break;
          }
          let lane = empty_mask.trailing_zeros() as usize;
          let idx = base + lane;
          self.ctrl_li[g][lane] = tag;
          self.slot_li[idx] = MultiSlot { hash, head: row_id };
          self.next_li.push(CHAIN_END);
          self.occupied_cnt += 1;
          self.growth_left -= 1;
          return;
        }
        g = (g + 1) & self.group_mask;
      }
    }
  }

  /// Returns the head row index matching `hash`, or `None` when absent.
  #[inline]
  pub fn lookup(&self, hash: u64) -> Option<u32> {
    if self.slot_li.is_empty() {
      return None;
    }
    let level = simd_level();
    dispatch!(level, simd => self.lookup_with(simd, hash))
  }

  #[inline]
  fn lookup_with<S: Simd>(&self, simd: S, hash: u64) -> Option<u32> {
    let tag = h2(hash);
    let mut g = (hash as usize) & self.group_mask;
    loop {
      let base = g * GROUP_WIDTH;
      let ctrl_group = &self.ctrl_li[g];
      let mut match_mask = match_byte_with(simd, ctrl_group, tag);
      while match_mask != 0 {
        let lane = match_mask.trailing_zeros() as usize;
        match_mask &= match_mask - 1;
        let idx = base + lane;
        if self.slot_li[idx].hash == hash {
          return Some(self.slot_li[idx].head);
        }
      }
      if match_empty_with(simd, ctrl_group) != 0 {
        return None;
      }
      g = (g + 1) & self.group_mask;
    }
  }

  /// Iterates over every row index chained under `hash`.
  #[inline]
  pub fn probe(&self, hash: u64) -> ChainIter<'_> {
    self.chain_from(self.lookup(hash).unwrap_or(CHAIN_END))
  }

  /// Resumes iterating a row chain starting from `head` (or empty when `CHAIN_END`).
  #[inline]
  pub fn chain_from(&self, head: u32) -> ChainIter<'_> {
    ChainIter {
      next_li: &self.next_li,
      cur: if (head as usize) < self.next_li.len() {
        head
      } else {
        CHAIN_END
      },
    }
  }

  /// Returns a detached cross-batch cursor positioned at the first matching row for `hash`.
  #[inline]
  pub fn chain_cursor(&self, hash: u64) -> ChainCursor {
    ChainCursor {
      cur: self.lookup(hash).unwrap_or(CHAIN_END),
      epoch: self.epoch,
    }
  }

  /// Resolves the head row index for the common prefix of `hash_li` and `out`.
  pub fn probe_batch(&self, hash_li: &[u64], out: &mut [Option<u32>]) {
    let n = hash_li.len().min(out.len());
    if self.slot_li.is_empty() {
      out[..n].fill(None);
      return;
    }
    let level = simd_level();
    dispatch!(level, simd => {
      for (&hash, dst) in hash_li[..n].iter().zip(out[..n].iter_mut()) {
        *dst = self.lookup_with(simd, hash);
      }
    });
  }

  fn grow(&mut self) {
    let new_cap = rehash_groups(
      &mut self.ctrl_li,
      &mut self.slot_li,
      &mut self.group_mask,
      EMPTY_SLOT,
      |slot| slot.hash,
    );
    self.growth_left = max_load(new_cap).saturating_sub(self.occupied_cnt);
  }
}

fn multi_table_bytes(groups: usize) -> usize {
  let cap = groups.saturating_mul(GROUP_WIDTH);
  groups
    .saturating_mul(size_of::<[u8; GROUP_WIDTH]>())
    .saturating_add(cap.saturating_mul(size_of::<MultiSlot>()))
}

#[inline]
fn grown_vec_cap(cap: usize, len: usize, add: usize) -> usize {
  let need = len.saturating_add(add);
  if need <= cap {
    cap
  } else {
    need.max(cap.saturating_mul(2))
  }
}

/// Iterator walking one intrusive build-row chain.
pub struct ChainIter<'a> {
  next_li: &'a [u32],
  cur: u32,
}

impl Iterator for ChainIter<'_> {
  type Item = u32;

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.cur == CHAIN_END {
      return None;
    }
    let row = self.cur;
    self.cur = self.next_li[row as usize];
    Some(row)
  }
}

/// Lifetime-free, epoch-isolated cursor for resuming intrusive row-chain scans across output batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChainCursor {
  cur: u32,
  epoch: u64,
}

impl ChainCursor {
  /// Returns an exhausted cursor.
  #[inline]
  pub const fn empty() -> Self {
    Self {
      cur: CHAIN_END,
      epoch: 0,
    }
  }

  /// Returns `true` when no further rows remain on this chain.
  #[inline]
  pub const fn is_done(&self) -> bool {
    self.cur == CHAIN_END
  }

  /// Peeks the next unread row index without advancing the cursor.
  #[inline]
  pub const fn current(&self) -> Option<u32> {
    if self.cur == CHAIN_END {
      None
    } else {
      Some(self.cur)
    }
  }

  /// Yields the current row index from `map` and advances to its successor.
  ///
  /// Returns `None` once exhausted or if `map` was cleared or released after cursor creation.
  #[inline]
  pub fn next_in(&mut self, map: &FlatMultiMap) -> Option<u32> {
    if self.cur == CHAIN_END {
      return None;
    }
    if self.epoch != map.epoch {
      self.cur = CHAIN_END;
      return None;
    }
    let row = self.cur;
    self.cur = map.next_li.get(row as usize).copied().unwrap_or(CHAIN_END);
    Some(row)
  }
}
