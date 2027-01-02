//! SwissTable 16-slot SIMD group table for SQL hash aggregation and `DISTINCT`.

use alloc::{vec, vec::Vec};
use core::mem::size_of;

use fearless_simd::{Simd, dispatch};

use crate::{
  error::Error,
  layout::{GROUP_WIDTH, estimate_bytes, max_load, rehash_groups, table_groups},
  simd::{EMPTY_CTRL, h2, match_byte_with, match_empty_with, simd_level},
};

const EMPTY_ID: u32 = u32::MAX;

#[derive(Clone, Copy)]
struct GroupSlot {
  hash: u64,
  group_id: u32,
}

const EMPTY_SLOT: GroupSlot = GroupSlot {
  hash: 0,
  group_id: EMPTY_ID,
};

/// Compact open-addressing hash table assigning dense `0..len` group IDs.
///
/// Uses caller-supplied equality predicates so keys live in external columnar
/// or arena storage without cloning bytes into hash-table slots.
#[derive(Clone)]
pub struct FlatGroupTable {
  ctrl_li: Vec<[u8; GROUP_WIDTH]>,
  slot_li: Vec<GroupSlot>,
  group_mask: usize,
  len: usize,
  growth_left: usize,
}

impl Default for FlatGroupTable {
  fn default() -> Self {
    Self::new(0)
  }
}

impl FlatGroupTable {
  /// Allocates a group table sized for approximately `group_hint` distinct groups.
  pub fn new(group_hint: usize) -> Self {
    let groups = table_groups(group_hint);
    let cap = groups * GROUP_WIDTH;
    Self {
      ctrl_li: vec![[EMPTY_CTRL; GROUP_WIDTH]; groups],
      slot_li: vec![EMPTY_SLOT; cap],
      group_mask: groups - 1,
      len: 0,
      growth_left: max_load(cap),
    }
  }

  /// Clears all groups while retaining backing memory.
  pub fn clear(&mut self) {
    self.ctrl_li.fill([EMPTY_CTRL; GROUP_WIDTH]);
    self.slot_li.fill(EMPTY_SLOT);
    self.len = 0;
    self.growth_left = max_load(self.slot_li.len());
  }

  /// Releases all heap allocations immediately. Subsequent inserts re-allocate transparently.
  pub fn release(&mut self) {
    self.ctrl_li = Vec::new();
    self.slot_li = Vec::new();
    self.group_mask = 0;
    self.len = 0;
    self.growth_left = 0;
  }

  /// Returns current heap capacity in bytes occupied by control groups and slots.
  #[inline]
  pub fn heap_bytes(&self) -> usize {
    self.ctrl_li.capacity() * size_of::<[u8; GROUP_WIDTH]>()
      + self.slot_li.capacity() * size_of::<GroupSlot>()
  }

  /// Estimates heap capacity in bytes required by [`Self::new`].
  #[inline]
  pub fn estimate_heap_bytes(group_hint: usize) -> usize {
    estimate_bytes::<GroupSlot>(group_hint, 0)
  }

  /// Number of distinct groups registered.
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` when no groups have been registered.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Finds an existing group matching `(hash, eq_fn)` without mutating the table.
  #[inline]
  pub fn find<F: FnMut(u32) -> bool>(&self, hash: u64, eq_fn: F) -> Option<u32> {
    if self.slot_li.is_empty() {
      return None;
    }
    let level = simd_level();
    dispatch!(level, simd => self.find_with(simd, hash, eq_fn))
  }

  #[inline]
  fn find_with<S: Simd, F: FnMut(u32) -> bool>(
    &self,
    simd: S,
    hash: u64,
    mut eq_fn: F,
  ) -> Option<u32> {
    let tag = h2(hash);
    let mut g = (hash as usize) & self.group_mask;
    loop {
      let base = g * GROUP_WIDTH;
      let ctrl_group = &self.ctrl_li[g];
      let mut match_mask = match_byte_with(simd, ctrl_group, tag);
      while match_mask != 0 {
        let lane = match_mask.trailing_zeros() as usize;
        match_mask &= match_mask - 1;
        let slot = self.slot_li[base + lane];
        if slot.hash == hash && eq_fn(slot.group_id) {
          return Some(slot.group_id);
        }
      }
      if match_empty_with(simd, ctrl_group) != 0 {
        return None;
      }
      g = (g + 1) & self.group_mask;
    }
  }

  /// Finds an existing group or allocates the next dense `u32` group ID.
  ///
  /// Returns `(group_id, inserted)`.
  pub fn find_or_insert<F: FnMut(u32) -> bool>(
    &mut self,
    hash: u64,
    eq_fn: F,
  ) -> Result<(u32, bool), Error> {
    if self.slot_li.is_empty() {
      *self = Self::new(16);
    }
    let level = simd_level();
    dispatch!(level, simd => self.find_or_insert_with(simd, hash, eq_fn))
  }

  fn find_or_insert_with<S: Simd, F: FnMut(u32) -> bool>(
    &mut self,
    simd: S,
    hash: u64,
    mut eq_fn: F,
  ) -> Result<(u32, bool), Error> {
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
          let slot = self.slot_li[base + lane];
          if slot.hash == hash && eq_fn(slot.group_id) {
            return Ok((slot.group_id, false));
          }
        }
        let empty_mask = match_empty_with(simd, ctrl_group);
        if empty_mask != 0 {
          if self.growth_left == 0 {
            self.grow();
            break;
          }
          let new_id = u32::try_from(self.len).map_err(|_| Error::GroupLimitExceeded)?;
          if new_id == EMPTY_ID {
            return Err(Error::GroupLimitExceeded);
          }
          let lane = empty_mask.trailing_zeros() as usize;
          let idx = base + lane;
          self.ctrl_li[g][lane] = tag;
          self.slot_li[idx] = GroupSlot {
            hash,
            group_id: new_id,
          };
          self.len += 1;
          self.growth_left -= 1;
          return Ok((new_id, true));
        }
        g = (g + 1) & self.group_mask;
      }
    }
  }

  fn grow(&mut self) {
    let new_cap = rehash_groups(
      &mut self.ctrl_li,
      &mut self.slot_li,
      &mut self.group_mask,
      EMPTY_SLOT,
      |slot| slot.hash,
    );
    self.growth_left = max_load(new_cap).saturating_sub(self.len);
  }
}
