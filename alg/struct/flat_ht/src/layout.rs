//! Shared sizing, heap estimation, and 16-slot SIMD rehashing for `flat_ht`.

use alloc::{vec, vec::Vec};
use core::mem::size_of;

use fearless_simd::{Simd, dispatch};

use crate::simd::{EMPTY_CTRL, match_empty_with, simd_level};

/// Number of control/data slots per SwissTable SIMD group.
pub(crate) const GROUP_WIDTH: usize = 16;

/// Largest power-of-two group count whose `groups * GROUP_WIDTH` fits in `usize`.
pub(crate) const MAX_GROUPS: usize = 1usize << (usize::BITS as usize - 5);

/// Computes the power-of-two group count accommodating `hint` items at 7/8 max load.
///
/// Saturates cleanly near `usize::MAX` without overflow panics.
#[inline]
pub(crate) fn table_groups(hint: usize) -> usize {
  let min_slots = (hint / 7)
    .saturating_mul(8)
    .saturating_add(((hint % 7) * 8) / 7)
    .saturating_add(1);
  let raw_groups = min_slots.div_ceil(GROUP_WIDTH).max(1);
  raw_groups.min(MAX_GROUPS).next_power_of_two()
}

/// Returns the 7/8 maximum load capacity for a group-aligned slot count `cap`.
#[inline]
pub(crate) const fn max_load(cap: usize) -> usize {
  (cap / 8) * 7
}

/// Estimates heap bytes required for `hint` items plus `extra_bytes`, saturating on overflow.
#[inline]
pub(crate) fn estimate_bytes<S>(hint: usize, extra_bytes: usize) -> usize {
  let groups = table_groups(hint);
  let cap = groups.saturating_mul(GROUP_WIDTH);
  groups
    .saturating_mul(size_of::<[u8; GROUP_WIDTH]>())
    .saturating_add(cap.saturating_mul(size_of::<S>()))
    .saturating_add(extra_bytes)
}

/// Doubles the group backing array and re-inserts all occupied slots via SIMD probing.
pub(crate) fn rehash_groups<T: Copy>(
  ctrl_li: &mut Vec<[u8; GROUP_WIDTH]>,
  slot_li: &mut Vec<T>,
  group_mask: &mut usize,
  empty_slot: T,
  slot_hash: impl Fn(&T) -> u64,
) -> usize {
  let level = simd_level();
  dispatch!(
    level,
    simd => rehash_groups_with(simd, ctrl_li, slot_li, group_mask, empty_slot, slot_hash)
  )
}

fn rehash_groups_with<S: Simd, T: Copy>(
  simd: S,
  ctrl_li: &mut Vec<[u8; GROUP_WIDTH]>,
  slot_li: &mut Vec<T>,
  group_mask: &mut usize,
  empty_slot: T,
  slot_hash: impl Fn(&T) -> u64,
) -> usize {
  let cur_groups = group_mask.saturating_add(1);
  let new_groups = cur_groups.saturating_mul(2).clamp(1, MAX_GROUPS);
  let new_cap = new_groups * GROUP_WIDTH;
  let new_mask = new_groups - 1;
  let mut new_ctrl = vec![[EMPTY_CTRL; GROUP_WIDTH]; new_groups];
  let mut new_slots = vec![empty_slot; new_cap];

  for (g_idx, ctrl_group) in ctrl_li.iter().enumerate() {
    let src_base = g_idx * GROUP_WIDTH;
    for (lane_idx, &ctrl) in ctrl_group.iter().enumerate() {
      if ctrl == EMPTY_CTRL {
        continue;
      }
      let slot = slot_li[src_base + lane_idx];
      let mut g = (slot_hash(&slot) as usize) & new_mask;
      loop {
        let base = g * GROUP_WIDTH;
        let empty_mask = match_empty_with(simd, &new_ctrl[g]);
        if empty_mask != 0 {
          let lane = empty_mask.trailing_zeros() as usize;
          new_ctrl[g][lane] = ctrl;
          new_slots[base + lane] = slot;
          break;
        }
        g = (g + 1) & new_mask;
      }
    }
  }

  *ctrl_li = new_ctrl;
  *slot_li = new_slots;
  *group_mask = new_mask;
  new_cap
}
