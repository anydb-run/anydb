//! Contiguous slot table that hands out stable `u32` indices.
//!
//! The table owns one entry per index. A released index is threaded through the
//! vacant entry that replaces its value, so a hole stores both its own index and
//! the link to the next hole: the table needs no separate free stack and an
//! insert recycles the most recent hole with one index. Unlike [`crate::GenSlab`]
//! the handle carries no generation: it is meant for owners that already guard
//! reuse with their own reference count, such as the driver-held socket
//! descriptor table.
//!
//! The slot array only grows, so a steady state with a stable live count pays no
//! allocation and the entries stay cache dense.

use alloc::vec::Vec;
use core::{hint::unreachable_unchecked, ptr};

/// Link of the last vacant entry, and an empty free-list head.
///
/// A real index only reaches `u32::MAX` once the table holds 2^32 entries, so
/// the sentinel stays outside the practical slot range.
const FREE_NONE: u32 = u32::MAX;

/// One dense slot: a live value or the link to the next vacant slot.
enum SlotEntry<T> {
  /// Value bound to this index.
  Occupied(T),
  /// Index of the next vacant slot, or `FREE_NONE`.
  Vacant(u32),
}

/// Dense slot table with a `u32` index per live value.
pub struct Slab<T> {
  /// Entries in index order, each live or linked into the free list.
  slot_li: Vec<SlotEntry<T>>,
  /// Most recently released index, or `FREE_NONE`.
  free_head: u32,
  /// Slots currently bound to a value.
  live_cnt: usize,
}

impl<T> Slab<T> {
  /// Creates an empty table.
  #[inline]
  pub const fn new() -> Self {
    Self {
      slot_li: Vec::new(),
      free_head: FREE_NONE,
      live_cnt: 0,
    }
  }

  /// Creates an empty table with space reserved for at least `cap` slots.
  #[inline]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      slot_li: Vec::with_capacity(cap),
      free_head: FREE_NONE,
      live_cnt: 0,
    }
  }

  /// Binds `val` to a free slot and returns its index.
  ///
  /// # Panics
  /// Panics when the table already holds `u32::MAX` slots, because
  /// `FREE_NONE` reserves that index for an empty free list.
  #[inline]
  pub fn insert(&mut self, val: T) -> u32 {
    let head = self.free_head;
    let idx = if head == FREE_NONE {
      assert!(
        self.slot_li.len() < FREE_NONE as usize,
        "slab slot index overflows u32"
      );
      let idx = self.slot_li.len() as u32;
      self.slot_li.push(SlotEntry::Occupied(val));
      idx
    } else {
      // SAFETY: `free_head` is only ever populated from valid indices pushed into `slot_li`.
      let slot = unsafe { self.slot_li.get_unchecked_mut(head as usize) };
      // The vacant entry carries the link to the next hole. Read the link in
      // place and overwrite the entry with one store: `replace` would copy the
      // whole entry out, and that wide read spans the narrow tag and value
      // stores of the previous release, so it cannot be forwarded.
      let next = match &*slot {
        SlotEntry::Vacant(next) => *next,
        // SAFETY: `free_head` only ever names an entry that `remove` left
        // vacant, so the occupied arm is unreachable.
        SlotEntry::Occupied(_) => unsafe { unreachable_unchecked() },
      };
      // SAFETY: `slot` is a live entry of this table and its link was just
      // read, so overwriting it releases no value.
      unsafe { ptr::write(slot, SlotEntry::Occupied(val)) };
      self.free_head = next;
      head
    };
    self.live_cnt += 1;
    idx
  }

  /// Resolves `idx` to the live value it names.
  #[inline]
  pub fn get(&self, idx: u32) -> Option<&T> {
    match self.slot_li.get(idx as usize)? {
      SlotEntry::Occupied(val) => Some(val),
      SlotEntry::Vacant(_) => None,
    }
  }

  /// Resolves `idx` to the mutable live value it names.
  #[inline]
  pub fn get_mut(&mut self, idx: u32) -> Option<&mut T> {
    match self.slot_li.get_mut(idx as usize)? {
      SlotEntry::Occupied(val) => Some(val),
      SlotEntry::Vacant(_) => None,
    }
  }

  /// Releases the value named by `idx` and returns it.
  ///
  /// A stale or out-of-range index yields `None` and changes nothing.
  #[inline]
  pub fn remove(&mut self, idx: u32) -> Option<T> {
    let head = self.free_head;
    let entry = self.slot_li.get_mut(idx as usize)?;
    // One read moves the value out and one store leaves the vacant link in its
    // place, so a single tag branch covers both the stale-index reject and the
    // occupied release instead of checking the tag twice.
    // SAFETY: `entry` is a live slot; reading a vacant entry copies only its
    // link, which owns nothing.
    let SlotEntry::Occupied(val) = (unsafe { ptr::read(entry) }) else {
      return None;
    };
    // SAFETY: the value was moved out above, so the vacant link overwrites an
    // entry that holds none.
    unsafe { ptr::write(entry, SlotEntry::Vacant(head)) };
    self.free_head = idx;
    self.live_cnt -= 1;
    Some(val)
  }

  /// Drops every value and resets the table so all indices restart from zero.
  ///
  /// The slot table itself is cleared, so the free list is empty afterwards and
  /// the next insert reuses index zero; a caller that still holds an index must
  /// treat it as stale.
  pub fn clear(&mut self) {
    // Reset the cursors before the values drop: a panicking destructor aborts
    // `Vec::clear` after it has already set the length to zero, and a stale
    // `free_head` would then point outside the emptied table on the next insert.
    self.free_head = FREE_NONE;
    self.live_cnt = 0;
    self.slot_li.clear();
  }

  /// Removes every live value in index order and resets the table.
  pub fn drain_vec(&mut self) -> Vec<T> {
    let mut out = Vec::with_capacity(self.live_cnt);
    self.free_head = FREE_NONE;
    self.live_cnt = 0;
    for entry in self.slot_li.drain(..) {
      if let SlotEntry::Occupied(val) = entry {
        out.push(val);
      }
    }
    out
  }

  /// Values currently bound to a slot.
  #[inline]
  pub fn len(&self) -> usize {
    self.live_cnt
  }

  /// Whether the table holds no value.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.live_cnt == 0
  }

  /// Slots allocated so far, live or free.
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    self.slot_li.len()
  }
}

impl<T> Default for Slab<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}
