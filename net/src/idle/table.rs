//! Shared parked-slot storage and its narrow cancellation surface.
//!
//! Parked slots live in a generation-guarded paged table behind an
//! `Rc<RefCell<_>>`. The core driver borrows the table only for synchronous
//! slot work, never across a socket readiness await, so cancellation and
//! activity reads reach the slot directly while the driver sleeps on the
//! socket set. The table owns an index from backend pid to slot key for O(1)
//! dispatch; the cancel facts themselves stay inside each parked session.

use core::{cell::RefCell, mem::take};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_engine_spi::{IdleSessionSpi, IdleSlotMeta, IdleTls};
use hio::{
  idle::IdleKey,
  slab::{PagedGenSlab, SlabKey},
  sync::AbortToken,
};
use ihash::HashMap;

use super::{
  IdleConnPool,
  slot::{IdleOverlayState, IdleSlot},
  wheel::NO_NODE,
};

/// Paged table of parked slots plus the pid index used for O(1) lookup.
pub(super) struct IdleSlotTable<S> {
  /// Generation-guarded slot storage shared with the socket set.
  slots: PagedGenSlab<IdleSlot<S>>,
  /// Index from backend pid to the slot holding the cancel facts.
  by_pid: HashMap<u32, SlabKey>,
  /// Slots marked aborted through the cancellation SPI, pending a sweep.
  aborted: Vec<SlabKey>,
}

impl<S> Default for IdleSlotTable<S> {
  fn default() -> Self {
    Self {
      slots: PagedGenSlab::new(),
      by_pid: HashMap::default(),
      aborted: Vec::new(),
    }
  }
}

/// Cloneable handle over one parked-slot table.
pub struct IdleSlotHandle<S> {
  inner: Rc<RefCell<IdleSlotTable<S>>>,
}

impl<S> Clone for IdleSlotHandle<S> {
  fn clone(&self) -> Self {
    Self {
      inner: Rc::clone(&self.inner),
    }
  }
}

impl<S> Default for IdleSlotHandle<S> {
  fn default() -> Self {
    Self {
      inner: Rc::new(RefCell::new(IdleSlotTable::default())),
    }
  }
}

impl<S: IdleSessionSpi> IdleSlotHandle<S> {
  /// Inserts one parked slot and indexes its pid when the session exposes one.
  pub(super) fn insert(&self, slot: IdleSlot<S>) -> SlabKey {
    let pid = slot.session.idle_meta().map(|meta| meta.pid);
    let mut table = self.inner.borrow_mut();
    let key = table.slots.insert(slot);
    if let Some(pid) = pid {
      table.by_pid.insert(pid, key);
    }
    key
  }

  /// Removes one slot and clears its pid index entry.
  pub(super) fn remove(&self, key: SlabKey) -> Option<IdleSlot<S>> {
    let mut table = self.inner.borrow_mut();
    let slot = table.slots.remove(key)?;
    if let Some(meta) = slot.session.idle_meta()
      && table.by_pid.get(&meta.pid) == Some(&key)
    {
      table.by_pid.remove(&meta.pid);
    }
    Some(slot)
  }

  /// Borrows one slot through the shared table.
  pub(super) fn with<R>(&self, key: SlabKey, f: impl FnOnce(&IdleSlot<S>) -> R) -> Option<R> {
    let table = self.inner.borrow();
    table.slots.get(key).map(f)
  }

  /// Mutably borrows one slot through the shared table.
  pub(super) fn with_mut<R>(
    &self,
    key: SlabKey,
    f: impl FnOnce(&mut IdleSlot<S>) -> R,
  ) -> Option<R> {
    let mut table = self.inner.borrow_mut();
    table.slots.get_mut(key).map(f)
  }

  /// Updates the socket key paired with an already parked slot.
  pub(super) fn bind_key(&self, slot_key: SlabKey, key: IdleKey) {
    let mut table = self.inner.borrow_mut();
    if let Some(slot) = table.slots.get_mut(slot_key) {
      slot.key = key;
    }
  }

  /// Drains the slots marked aborted and returns the socket keys to resume.
  pub(super) fn take_aborted_key(&self) -> Vec<IdleKey> {
    let mut table = self.inner.borrow_mut();
    let aborted = take(&mut table.aborted);
    aborted
      .into_iter()
      .filter_map(|slot_key| table.slots.get(slot_key).map(|slot| slot.key))
      .collect()
  }

  /// Clears every slot and index entry during a forced close.
  pub(super) fn clear(&self) {
    let mut table = self.inner.borrow_mut();
    table.slots = PagedGenSlab::new();
    table.by_pid.clear();
    table.aborted.clear();
  }

  /// Whether empty slot pages can be returned to the allocator.
  pub(super) fn has_reclaimable(&self) -> bool {
    self.inner.borrow().slots.has_reclaimable()
  }

  /// Releases empty slot pages above the steady-state watermark.
  pub(super) fn reclaim_idle(&self, now_ns: u64) -> usize {
    self.inner.borrow_mut().slots.reclaim_idle(now_ns)
  }

  /// Number of live slots.
  #[doc(hidden)]
  pub fn live_cnt(&self) -> usize {
    self.inner.borrow().slots.len()
  }

  /// Number of allocated slot pages.
  #[doc(hidden)]
  pub fn page_cnt(&self) -> usize {
    self.inner.borrow().slots.page_cnt()
  }

  /// Whether `pid` currently owns a parked slot.
  pub fn contains_pid(&self, pid: u32) -> bool {
    self.inner.borrow().by_pid.contains_key(&pid)
  }

  /// Verifies one cancel secret against the parked slot of `pid`.
  ///
  /// The pid index lookup and the protocol constant-time comparison are both
  /// O(1), so a cancel dispatch never walks the parked table.
  pub fn verify_cancel(&self, pid: u32, secret: &[u8]) -> bool {
    let table = self.inner.borrow();
    let Some(&slot_key) = table.by_pid.get(&pid) else {
      return false;
    };
    table
      .slots
      .get(slot_key)
      .is_some_and(|slot| slot.session.verify_cancel(secret))
  }

  /// Marks the parked slot of `pid` aborted and returns whether it matched.
  ///
  /// The slot's `abort` flag is the sole cancel channel; the sweep resumes the
  /// connection and closes it with the protocol's termination diagnostic.
  pub fn abort_pid(&self, pid: u32) -> bool {
    let mut table = self.inner.borrow_mut();
    let Some(&slot_key) = table.by_pid.get(&pid) else {
      return false;
    };
    let Some(slot) = table.slots.get_mut(slot_key) else {
      return false;
    };
    if !slot.abort {
      slot.abort = true;
      table.aborted.push(slot_key);
    }
    true
  }

  /// Marks every parked slot aborted and returns the matched count.
  pub fn abort_all(&self) -> usize {
    let mut table = self.inner.borrow_mut();
    let mut fresh = Vec::new();
    let mut cnt = 0_usize;
    for (slot_key, slot) in table.slots.iter_mut() {
      cnt += 1;
      if !slot.abort {
        slot.abort = true;
        fresh.push(slot_key);
      }
    }
    table.aborted.extend(fresh);
    cnt
  }

  /// Counts parked slots matching the optional scope filters.
  pub fn count_scope(
    &self,
    org_id: OrgId,
    db_id: Option<DatabaseId>,
    before: Option<Tso>,
  ) -> usize {
    let table = self.inner.borrow();
    table
      .slots
      .iter()
      .filter(|(_, slot)| {
        slot
          .session
          .idle_meta()
          .is_some_and(|meta| scope_matches(meta, org_id, db_id, before))
      })
      .count()
  }

  /// Marks every parked slot matching the optional scope filters aborted.
  pub fn abort_scope(
    &self,
    org_id: OrgId,
    db_id: Option<DatabaseId>,
    before: Option<Tso>,
  ) -> usize {
    let mut table = self.inner.borrow_mut();
    let mut fresh = Vec::new();
    let mut cnt = 0_usize;
    for (slot_key, slot) in table.slots.iter_mut() {
      let Some(meta) = slot.session.idle_meta() else {
        continue;
      };
      if !scope_matches(meta, org_id, db_id, before) {
        continue;
      }
      cnt += 1;
      if !slot.abort {
        slot.abort = true;
        fresh.push(slot_key);
      }
    }
    table.aborted.extend(fresh);
    cnt
  }

  /// Appends the cancel-facing metadata of every parked slot.
  pub fn meta_li(&self, out: &mut Vec<IdleSlotMeta>) {
    let table = self.inner.borrow();
    for (_, slot) in table.slots.iter() {
      if let Some(meta) = slot.session.idle_meta() {
        out.push(meta);
      }
    }
  }

  /// Creates an empty handle with no socket set, for table-level tests.
  #[doc(hidden)]
  pub fn new_test() -> Self {
    Self::default()
  }

  /// Inserts one test slot into the shared table.
  #[doc(hidden)]
  pub fn test_insert(&self, id: u64, session: S, abort_token: AbortToken) {
    let slot = IdleSlot {
      slot_idx: 0,
      id,
      key: IdleKey::from_u64(0),
      session,
      tls: IdleTls::Plain,
      abort: false,
      abort_token,
      overlay: IdleOverlayState::None,
      idle_deadline_ms: 0,
      deep_at_ms: 0,
      wheel_pos: NO_NODE,
    };
    self.insert(slot);
  }

  /// Removes the parked slot of `pid` from the shared table.
  #[doc(hidden)]
  pub fn test_remove_pid(&self, pid: u32) -> bool {
    let slot_key = {
      let table = self.inner.borrow();
      table.by_pid.get(&pid).copied()
    };
    let Some(slot_key) = slot_key else {
      return false;
    };
    self.remove(slot_key).is_some()
  }

  /// Reports whether the parked slot of `pid` carries the abort mark.
  #[doc(hidden)]
  pub fn test_is_aborted(&self, pid: u32) -> bool {
    let table = self.inner.borrow();
    table
      .by_pid
      .get(&pid)
      .and_then(|&slot_key| table.slots.get(slot_key))
      .is_some_and(|slot| slot.abort)
  }
}

/// Whether one parked metadata entry matches the scope filters.
fn scope_matches(
  meta: IdleSlotMeta,
  org_id: OrgId,
  db_id: Option<DatabaseId>,
  before: Option<Tso>,
) -> bool {
  meta.org_id == org_id
    && db_id.is_none_or(|db| meta.db_id == db)
    && before.is_none_or(|ts| meta.admitted < ts)
}

impl<S: IdleSessionSpi> IdleConnPool<S> {
  /// Borrows the metadata of one parked connection.
  #[inline]
  pub fn with_slot<R>(&self, key: IdleKey, f: impl FnOnce(&IdleSlot<S>) -> R) -> Option<R> {
    let slot_key = *self.set.get(key)?;
    self.slots.with(slot_key, f)
  }

  /// Mutably borrows the metadata of one parked connection.
  #[inline]
  pub fn with_slot_mut<R>(
    &mut self,
    key: IdleKey,
    f: impl FnOnce(&mut IdleSlot<S>) -> R,
  ) -> Option<R> {
    let slot_key = *self.set.get(key)?;
    self.slots.with_mut(slot_key, f)
  }

  /// Returns the shared parked-slot handle used by cancellation and activity reads.
  #[inline]
  pub fn slot_handle(&self) -> IdleSlotHandle<S> {
    self.slots.clone()
  }

  /// Resident bytes retained by every parked overlay.
  ///
  /// Tier 1 reports the exact encoded length; Tier 2A reports the cold payload
  /// page granule. Shared Tier 2A blocks are reused across many connections,
  /// so the real mapping count stays far below one VMA per connection.
  pub fn overlay_byte(&self) -> usize {
    self
      .key_li
      .iter()
      .filter_map(|key| self.with_slot(*key, IdleSlot::overlay_byte))
      .sum()
  }
}
