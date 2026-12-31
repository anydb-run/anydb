//! Orphan payload and page-address tables of the completion loop.

use super::{harvest::Harvest, *};

/// Abandoned payloads waiting for the completion that releases them.
///
/// The table is keyed by the full [`SlotKey`], so a stale completion for a
/// recycled index cannot take the payload of the slot that occupies the index
/// now. An insert, a lookup and a removal are each one hash probe; the
/// allocation tracks the number of abandoned futures instead of the highest
/// slot index.
pub(super) struct OrphanTable {
  /// Payload of each abandoned future.
  pub(super) entry_map: HashMap<SlotKey, Box<dyn Any>>,
}

impl OrphanTable {
  /// Creates an empty table.
  #[inline]
  pub(super) fn new() -> Self {
    Self {
      entry_map: HashMap::new(),
    }
  }

  /// Stores `payload` under `key`.
  pub(super) fn insert(&mut self, key: SlotKey, payload: Box<dyn Any>) {
    // A slot index holds at most one orphan, so a replaced entry means two
    // registrations disagreed about the slot. Keeping the newer payload stays
    // safe; the flag reports the broken invariant in debug builds.
    debug_assert!(
      !self.entry_map.contains_key(&key),
      "duplicate active orphan slot key"
    );
    self.entry_map.insert(key, payload);
  }

  /// Takes the payload whose entry carries `key`.
  #[inline]
  pub(super) fn remove(&mut self, key: SlotKey) -> Option<Box<dyn Any>> {
    self.entry_map.remove(&key)
  }

  /// Number of abandoned payloads still waiting.
  #[inline]
  pub(super) fn len(&self) -> usize {
    self.entry_map.len()
  }

  /// Whether no abandoned payload is waiting.
  #[inline]
  pub(super) fn is_empty(&self) -> bool {
    self.entry_map.is_empty()
  }

  /// Releases an oversized idle or sparsely used allocation.
  pub(super) fn trim(&mut self) {
    // A table at or below the idle cap keeps its allocation, so a small burst
    // followed by an idle pass does not hand the block back only to ask for it
    // again on the next burst.
    if self.entry_map.capacity() <= IDLE_AUX_CAP {
      return;
    }
    if self.entry_map.is_empty() {
      self.entry_map = HashMap::new();
    } else if self.entry_map.len().saturating_mul(4) <= self.entry_map.capacity() {
      self.entry_map.shrink_to_fit();
    }
  }
}

/// Resolves one completed slot exactly the same way for every completion source.
///
/// Both the completion port and the ring hand back a [`SlotKey`], so the wake,
/// orphan-payload release and slot-free steps live here instead of being
/// repeated per source.
pub(super) fn apply_slot_completion(
  slab: &mut PagedSlab,
  orphan: &mut OrphanTable,
  key: SlotKey,
  err_code: i32,
  byte_cnt: u32,
  harvest: &mut Harvest,
) {
  let Some(slot) = slab.get_checked_mut(key) else {
    return;
  };
  let action = slot.complete(err_code, byte_cnt, false);
  harvest.done += 1;
  match action {
    CompleteAction::Wake(waker) => harvest.waker_li.push(waker),
    CompleteAction::ReleaseSlot => {
      if let Some(payload) = orphan.remove(key) {
        harvest.dropped_li.push(payload);
      }
      slab.free(key);
    }
    CompleteAction::None => {}
  }
}

/// Maps a page base address back to the slab page index that owns it.
///
/// A foreign completion reports only the address of the overlay it wrote, so
/// the page index cannot be derived from the slot key. The table answers the
/// address in one hash probe instead of a binary search, and a page only enters
/// or leaves when the slab opens or reclaims one, so the steady state performs
/// no insertion at all.
pub(super) struct PageAddrTable {
  /// Page index that owns each live page base address.
  pub(super) entry_map: HashMap<usize, u32>,
}

impl PageAddrTable {
  /// Creates an empty table.
  #[inline]
  pub(super) fn new() -> Self {
    Self {
      entry_map: HashMap::new(),
    }
  }

  /// Returns the page index bound to `page_base`.
  #[inline]
  pub(super) fn get(&self, page_base: usize) -> Option<u32> {
    self.entry_map.get(&page_base).copied()
  }

  /// Binds `page_base` to `page_idx`, replacing any previous owner.
  #[inline]
  pub(super) fn insert(&mut self, page_base: usize, page_idx: u32) {
    self.entry_map.insert(page_base, page_idx);
  }

  /// Drops the binding of `page_base`, if any.
  #[inline]
  pub(super) fn remove(&mut self, page_base: usize) {
    self.entry_map.remove(&page_base);
  }

  /// Releases an oversized idle or sparsely used allocation.
  pub(super) fn trim(&mut self) {
    // A table at or below the idle cap keeps its allocation, so a small burst
    // followed by an idle pass does not hand the block back only to ask for it
    // again on the next burst.
    if self.entry_map.capacity() <= IDLE_AUX_CAP {
      return;
    }
    if self.entry_map.is_empty() {
      self.entry_map = HashMap::new();
    } else if self.entry_map.len().saturating_mul(4) <= self.entry_map.capacity() {
      self.entry_map.shrink_to_fit();
    }
  }
}

/// Reconciles the page-address cache with the live pages of the slab.
///
/// A reclaim releases whole 4KB pages, so their addresses must leave the
/// completion lookup before the allocator can hand the same block to a page of
/// another index.
pub(super) fn sync_page_addr(inner: &mut DriverInner) {
  for (page_idx, addr) in inner.page_addr_li.iter_mut().enumerate() {
    let live_addr = inner
      .slab
      .page_ptr(page_idx)
      .map_or(0, |p| p.as_ptr().addr());
    let old_addr = mem::replace(addr, live_addr);
    if old_addr == live_addr {
      continue;
    }
    if old_addr != 0 {
      inner.page_addr.remove(old_addr);
    }
    if live_addr != 0 {
      inner.page_addr.insert(live_addr, page_idx as u32);
    }
  }
  while inner.page_addr_li.last() == Some(&0) {
    inner.page_addr_li.pop();
  }
  trim_scratch(&mut inner.page_addr_li);
  inner.page_addr.trim();
}

/// Takes the scratch buffer out of its slot, leaving an empty one behind.
///
/// A slot holds an empty buffer between turns, so the clear only enforces that
/// invariant instead of discarding pending work.
#[inline]
pub(super) fn take_scratch<T>(slot: &mut Vec<T>) -> Vec<T> {
  let mut buf = take(slot);
  buf.clear();
  buf
}

/// Releases the allocation of an empty scratch buffer that outgrew the idle cap.
///
/// The loop keeps small scratch buffers between turns to spare the allocator,
/// but a burst must not pin a large one for the rest of the run. A slot is
/// empty between turns, so trimming never discards a pending waker.
#[inline]
pub(super) fn trim_scratch<T>(buf: &mut Vec<T>) {
  if buf.is_empty() && buf.capacity() > IDLE_AUX_CAP {
    // Taking the buffer releases its allocation instead of retaining it.
    drop(take(buf));
  }
}
