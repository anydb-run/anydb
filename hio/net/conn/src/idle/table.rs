//! Generic shared parked-slot table with generation-checked slab storage.

use core::{cell::RefCell, num::NonZeroU64};
use std::rc::Rc;

use hio_slab::{PagedGenSlab, SlabKey};
use hio_sync::{AbortHook, AbortToken, mpsc::Sender};
use hio_trait::{IdleKey, IdlePollDriver, TcpDriver};
use ihash::HashMap;

use super::{IdleConnPool, slot::IdleSlot};

/// Observer notified whenever a parked slot enters, leaves, or clears the table.
///
/// Implementations run synchronously inside table mutations on the owning core
/// and must not re-enter [`IdleSlotHandle`] methods from inside a callback.
pub trait IdleSlotObserver<S> {
  /// Called immediately after `slot` is inserted at `key`.
  fn on_insert(&mut self, key: SlabKey, slot: &IdleSlot<S>);

  /// Called immediately after `slot` at `key` is removed.
  fn on_remove(&mut self, key: SlabKey, slot: &IdleSlot<S>);

  /// Called when every slot in the table is dropped by a forced close.
  fn on_clear(&mut self);
}

/// One-shot cancellation watcher registered on an external [`AbortToken`].
///
/// Holding the [`AbortHook`] keeps the callback registered for every parked
/// slot sharing the same token without spawning per-slot tasks or closures.
struct AbortWatch {
  /// Strong callback guard keeping the hook active until abort or last slot removal.
  _hook: AbortHook,
}

impl AbortWatch {
  /// Registers `cb` on `token`, or returns `None` if already aborted.
  fn register(token: &AbortToken, cb: Rc<dyn Fn()>) -> Option<Self> {
    token.on_abort(cb).map(|hook| Self { _hook: hook })
  }
}

/// Slot group watched under one `AbortToken::id()`, keeping the common
/// single-slot case inline without a heap `Vec` allocation.
enum TokenSlots {
  One(SlabKey),
  Many(Vec<SlabKey>),
}

/// Non-generic external `AbortToken` inbox (`'static` regardless of `S`).
#[derive(Default)]
pub(super) struct IdleAbortInbox {
  /// Slots directly enqueued by cancellation callbacks, verified on sweep.
  pending_li: Vec<SlabKey>,
  /// Token identifiers whose one-shot hook fired and can be dropped from `abort_watch_li`.
  fired_token_li: Vec<usize>,
  /// Live watched slots grouped by `AbortToken::id()`.
  token_slots: HashMap<usize, TokenSlots>,
  /// Reverse index from encoded `SlabKey` to `(token_id, index_in_token_slots)`.
  slot_map: HashMap<u64, (usize, usize)>,
}

impl IdleAbortInbox {
  /// Enqueues one slot triggered by an external cancellation callback.
  pub(super) fn enqueue(&mut self, key: SlabKey) {
    self.pending_li.push(key);
  }

  /// Registers `key` under `token_id` for O(1) per-slot detachment and batch trigger.
  fn attach(&mut self, token_id: usize, key: SlabKey) {
    match self.token_slots.get_mut(&token_id) {
      None => {
        self.token_slots.insert(token_id, TokenSlots::One(key));
        self.slot_map.insert(key.encode(), (token_id, 0));
      }
      Some(slot @ TokenSlots::One(_)) => {
        let TokenSlots::One(first) = *slot else {
          return;
        };
        *slot = TokenSlots::Many(vec![first, key]);
        self.slot_map.insert(key.encode(), (token_id, 1));
      }
      Some(TokenSlots::Many(slots)) => {
        let idx = slots.len();
        slots.push(key);
        self.slot_map.insert(key.encode(), (token_id, idx));
      }
    }
  }

  /// Detaches `key` from its token watcher group in O(1).
  ///
  /// Returns `Some(token_id)` when `token_id` has no live watched slots left.
  fn detach(&mut self, key: SlabKey) -> Option<usize> {
    let (token_id, idx) = self.slot_map.remove(&key.encode())?;
    let remove_group = match self.token_slots.get_mut(&token_id)? {
      TokenSlots::One(_) => true,
      TokenSlots::Many(slots) => {
        let Some(last) = slots.len().checked_sub(1) else {
          self.token_slots.remove(&token_id);
          return Some(token_id);
        };
        slots.swap_remove(idx);
        if idx < last {
          let moved = slots[idx];
          if let Some(entry) = self.slot_map.get_mut(&moved.encode()) {
            entry.1 = idx;
          }
        }
        if slots.len() == 1 {
          let rem = slots[0];
          if let Some(slot) = self.token_slots.get_mut(&token_id) {
            *slot = TokenSlots::One(rem);
          }
        } else if slots.capacity() > 64 && slots.len().saturating_mul(4) <= slots.capacity() {
          slots.shrink_to(slots.len().saturating_mul(2).max(16));
        }
        false
      }
    };
    if remove_group {
      self.token_slots.remove(&token_id);
      return Some(token_id);
    }
    None
  }

  /// Moves every slot currently watching `token_id` into `pending_li`.
  fn enqueue_token(&mut self, token_id: usize) -> bool {
    let Some(group) = self.token_slots.remove(&token_id) else {
      return false;
    };
    match group {
      TokenSlots::One(slot_key) => {
        self.slot_map.remove(&slot_key.encode());
        self.pending_li.push(slot_key);
      }
      TokenSlots::Many(slots) => {
        for &slot_key in &slots {
          self.slot_map.remove(&slot_key.encode());
        }
        if self.pending_li.is_empty() {
          self.pending_li = slots;
        } else {
          self.pending_li.extend(slots);
        }
      }
    }
    self.fired_token_li.push(token_id);
    true
  }

  /// Cancels every pending external abort entry and clears all watched groups.
  pub(super) fn clear(&mut self) {
    self.pending_li.clear();
    self.fired_token_li.clear();
    self.token_slots.clear();
    self.slot_map.clear();
  }

  fn reclaim(&mut self) {
    if self.pending_li.is_empty() && self.pending_li.capacity() > 64 {
      self.pending_li = Vec::new();
    }
    if self.fired_token_li.is_empty() && self.fired_token_li.capacity() > 64 {
      self.fired_token_li = Vec::new();
    }
    if self.token_slots.is_empty() && self.token_slots.capacity() > 64 {
      self.token_slots = HashMap::default();
    }
    if self.slot_map.is_empty() && self.slot_map.capacity() > 64 {
      self.slot_map = HashMap::default();
    }
  }
}

/// Drops one-shot watches whose tokens already fired without disturbing a reused id.
fn prune_fired_watches(
  abort_watch_li: &mut HashMap<usize, AbortWatch>,
  inbox: &mut IdleAbortInbox,
) {
  if inbox.fired_token_li.is_empty() {
    return;
  }
  for token_id in inbox.fired_token_li.drain(..) {
    if !inbox.token_slots.contains_key(&token_id) {
      abort_watch_li.remove(&token_id);
    }
  }
}

/// Paged table of parked slots plus the aborted list.
pub(super) struct IdleSlotTable<S> {
  /// Generation-guarded slot storage shared with the socket set.
  slot_slab: PagedGenSlab<IdleSlot<S>>,
  /// Slots marked aborted, pending a sweep.
  aborted: Vec<SlabKey>,
  /// Non-generic external abort inbox shared with cancellation callbacks.
  inbox: Rc<RefCell<IdleAbortInbox>>,
  /// Live deduplicated cancellation watchers keyed by `AbortToken::id()`.
  abort_watch_li: HashMap<usize, AbortWatch>,
  /// Optional per-core lifecycle observer for external secondary indices.
  observer: Option<Box<dyn IdleSlotObserver<S>>>,
}

impl<S> Default for IdleSlotTable<S> {
  fn default() -> Self {
    Self {
      slot_slab: PagedGenSlab::new(),
      aborted: Vec::new(),
      inbox: Rc::new(RefCell::new(IdleAbortInbox::default())),
      abort_watch_li: HashMap::default(),
      observer: None,
    }
  }
}

/// Cloneable protocol-agnostic handle over one parked-slot table.
pub struct IdleSlotHandle<S> {
  /// Shared table guarded by single-core `RefCell`.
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

impl<S> IdleSlotHandle<S> {
  /// Installs a per-core observer and replays any already live slots to it.
  pub fn set_observer(&self, mut observer: impl IdleSlotObserver<S> + 'static) {
    let mut table = self.inner.borrow_mut();
    for (key, slot) in table.slot_slab.iter() {
      observer.on_insert(key, slot);
    }
    table.observer = Some(Box::new(observer));
  }

  /// Removes any installed slot observer.
  pub fn clear_observer(&self) {
    self.inner.borrow_mut().observer = None;
  }

  /// Inserts one parked slot and returns its generation-checked key.
  pub(super) fn insert(&self, slot: IdleSlot<S>) -> SlabKey {
    let mut table = self.inner.borrow_mut();
    let IdleSlotTable {
      slot_slab,
      observer,
      ..
    } = &mut *table;
    let key = slot_slab.insert(slot);
    if let Some(obs) = observer.as_deref_mut()
      && let Some(slot_ref) = slot_slab.get(key)
    {
      obs.on_insert(key, slot_ref);
    }
    key
  }

  /// Removes one slot by key.
  pub(super) fn remove(&self, key: SlabKey) -> Option<IdleSlot<S>> {
    let mut table = self.inner.borrow_mut();
    let IdleSlotTable {
      slot_slab,
      inbox,
      abort_watch_li,
      observer,
      ..
    } = &mut *table;
    let removed = slot_slab.remove(key)?;
    {
      let mut inbox_mut = inbox.borrow_mut();
      if let Some(token_id) = inbox_mut.detach(key) {
        abort_watch_li.remove(&token_id);
      }
      prune_fired_watches(abort_watch_li, &mut inbox_mut);
    }
    if let Some(obs) = observer.as_deref_mut() {
      obs.on_remove(key, &removed);
    }
    Some(removed)
  }

  /// Registers `token` cancellation to enqueue `key` directly into the inbox.
  pub(super) fn watch_abort(&self, key: SlabKey, token: &AbortToken, wake: Sender<()>) {
    let token_id = token.id();
    let mut table = self.inner.borrow_mut();
    let IdleSlotTable {
      inbox,
      abort_watch_li,
      ..
    } = &mut *table;
    {
      let mut inbox_mut = inbox.borrow_mut();
      if let Some(old_token_id) = inbox_mut.detach(key) {
        abort_watch_li.remove(&old_token_id);
      }
      if token.is_aborted() {
        if !inbox_mut.token_slots.contains_key(&token_id) {
          abort_watch_li.remove(&token_id);
        }
        inbox_mut.enqueue(key);
        let _ = wake.try_send(());
        return;
      }
      if inbox_mut.token_slots.contains_key(&token_id) {
        inbox_mut.attach(token_id, key);
        return;
      }
    }
    let inbox_ref = Rc::clone(inbox);
    let wake_cb = wake.clone();
    let cb: Rc<dyn Fn()> = Rc::new(move || {
      if inbox_ref.borrow_mut().enqueue_token(token_id) {
        let _ = wake_cb.try_send(());
      }
    });
    if let Some(watch) = AbortWatch::register(token, cb) {
      abort_watch_li.insert(token_id, watch);
      inbox.borrow_mut().attach(token_id, key);
    } else {
      abort_watch_li.remove(&token_id);
      inbox.borrow_mut().enqueue(key);
      let _ = wake.try_send(());
    }
  }

  /// Drops every cancellation watcher and clears pending abort entries.
  pub(super) fn clear_abort_watches(&self) {
    let mut table = self.inner.borrow_mut();
    table.abort_watch_li.clear();
    table.inbox.borrow_mut().clear();
  }

  /// Borrows one slot through the shared table.
  pub fn with<R>(&self, key: SlabKey, f: impl FnOnce(&IdleSlot<S>) -> R) -> Option<R> {
    let table = self.inner.borrow();
    table.slot_slab.get(key).map(f)
  }

  /// Mutably borrows one slot through the shared table.
  pub fn with_mut<R>(&self, key: SlabKey, f: impl FnOnce(&mut IdleSlot<S>) -> R) -> Option<R> {
    let mut table = self.inner.borrow_mut();
    table.slot_slab.get_mut(key).map(f)
  }

  /// Updates the socket key and wheel node index paired with an already parked slot.
  pub(super) fn bind_key_and_wheel(&self, slot_key: SlabKey, key: IdleKey, wheel_pos: u32) {
    let mut table = self.inner.borrow_mut();
    if let Some(slot) = table.slot_slab.get_mut(slot_key) {
      slot.key = key;
      slot.wheel_pos = wheel_pos;
    }
  }

  /// Drains the slots marked aborted into `out` as socket keys to resume.
  pub(super) fn take_aborted_into(&self, out: &mut Vec<IdleKey>) {
    out.clear();
    let mut table = self.inner.borrow_mut();
    let IdleSlotTable {
      slot_slab,
      aborted,
      inbox,
      abort_watch_li,
      ..
    } = &mut *table;
    if !aborted.is_empty() {
      // Every aborted slot was already detached from its watcher when it was
      // queued, so draining only translates slot keys into socket keys.
      for slot_key in aborted.drain(..) {
        if let Some(slot) = slot_slab.get(slot_key) {
          out.push(slot.key);
        }
      }
    }
    let mut inbox_mut = inbox.borrow_mut();
    prune_fired_watches(abort_watch_li, &mut inbox_mut);
    if !inbox_mut.pending_li.is_empty() {
      for slot_key in inbox_mut.pending_li.drain(..) {
        if let Some(slot) = slot_slab.get_mut(slot_key)
          && !slot.abort
        {
          slot.abort = true;
          out.push(slot.key);
        }
      }
    }
  }

  /// Clears every slot and pending abort entry during a forced close.
  pub(super) fn clear(&self) {
    let mut table = self.inner.borrow_mut();
    table.slot_slab = PagedGenSlab::new();
    table.aborted.clear();
    table.abort_watch_li.clear();
    table.inbox.borrow_mut().clear();
    if let Some(obs) = table.observer.as_deref_mut() {
      obs.on_clear();
    }
  }

  /// Whether empty slot pages can be returned to the allocator.
  pub(super) fn has_reclaimable(&self) -> bool {
    self.inner.borrow().slot_slab.has_reclaimable()
  }

  /// Releases empty slot pages above the steady-state watermark.
  pub(super) fn reclaim_idle(&self, now_ns: u64) -> usize {
    let mut table = self.inner.borrow_mut();
    let IdleSlotTable {
      slot_slab,
      aborted,
      inbox,
      abort_watch_li,
      ..
    } = &mut *table;
    if aborted.is_empty() && aborted.capacity() > 64 {
      aborted.shrink_to(0);
    }
    let mut inbox_mut = inbox.borrow_mut();
    prune_fired_watches(abort_watch_li, &mut inbox_mut);
    inbox_mut.reclaim();
    if abort_watch_li.is_empty() && abort_watch_li.capacity() > 64 {
      *abort_watch_li = HashMap::default();
    }
    slot_slab.reclaim_idle(now_ns)
  }

  /// Number of live parked slots.
  #[inline]
  #[must_use]
  pub fn live_cnt(&self) -> usize {
    self.inner.borrow().slot_slab.len()
  }

  /// Number of allocated slot pages.
  #[inline]
  #[must_use]
  pub fn page_cnt(&self) -> usize {
    self.inner.borrow().slot_slab.page_cnt()
  }

  /// Marks the parked slot at `key` aborted and returns whether it existed.
  pub fn abort_slot(&self, key: SlabKey) -> bool {
    let mut table = self.inner.borrow_mut();
    let IdleSlotTable {
      slot_slab,
      aborted,
      inbox,
      abort_watch_li,
      ..
    } = &mut *table;
    let Some(slot) = slot_slab.get_mut(key) else {
      return false;
    };
    if !slot.abort {
      slot.abort = true;
      aborted.push(key);
    }
    let mut inbox_mut = inbox.borrow_mut();
    if let Some(token_id) = inbox_mut.detach(key) {
      abort_watch_li.remove(&token_id);
    }
    prune_fired_watches(abort_watch_li, &mut inbox_mut);
    true
  }

  /// Marks every parked slot aborted and returns the matched count.
  pub fn abort_all(&self) -> usize {
    let mut table = self.inner.borrow_mut();
    let mut fresh = Vec::new();
    let mut cnt = 0_usize;
    for (slot_key, slot) in table.slot_slab.iter_mut() {
      cnt += 1;
      if !slot.abort {
        slot.abort = true;
        fresh.push(slot_key);
      }
    }
    table.aborted.extend(fresh);
    table.abort_watch_li.clear();
    table.inbox.borrow_mut().clear();
    cnt
  }

  /// Counts parked slots matching `pred`.
  pub fn count_where(&self, mut pred: impl FnMut(&IdleSlot<S>) -> bool) -> usize {
    let table = self.inner.borrow();
    table
      .slot_slab
      .iter()
      .filter(|(_, slot)| pred(slot))
      .count()
  }

  /// Marks every parked slot matching `pred` aborted and returns the matched count.
  pub fn abort_where(&self, mut pred: impl FnMut(&IdleSlot<S>) -> bool) -> usize {
    let mut table = self.inner.borrow_mut();
    let IdleSlotTable {
      slot_slab,
      aborted,
      inbox,
      abort_watch_li,
      ..
    } = &mut *table;
    let mut fresh = Vec::new();
    let mut cnt = 0_usize;
    let mut inbox_mut = inbox.borrow_mut();
    for (slot_key, slot) in slot_slab.iter_mut() {
      if !pred(slot) {
        continue;
      }
      cnt += 1;
      if !slot.abort {
        slot.abort = true;
        fresh.push(slot_key);
      }
      if let Some(token_id) = inbox_mut.detach(slot_key) {
        abort_watch_li.remove(&token_id);
      }
    }
    prune_fired_watches(abort_watch_li, &mut inbox_mut);
    aborted.extend(fresh);
    cnt
  }

  /// Counts parked slots owned by `tenant_id`.
  #[must_use]
  pub fn count_tenant(&self, tenant_id: NonZeroU64) -> usize {
    self.count_where(|slot| slot.tenant_id == Some(tenant_id))
  }

  /// Marks every parked slot owned by `tenant_id` aborted and returns the matched count.
  pub fn abort_tenant(&self, tenant_id: NonZeroU64) -> usize {
    self.abort_where(|slot| slot.tenant_id == Some(tenant_id))
  }

  /// Visits every live parked slot with its `SlabKey`.
  pub fn for_each(&self, mut f: impl FnMut(SlabKey, &IdleSlot<S>)) {
    let table = self.inner.borrow();
    for (key, slot) in table.slot_slab.iter() {
      f(key, slot);
    }
  }
}

impl<D: IdlePollDriver + TcpDriver, S: super::IdleSession> IdleConnPool<D, S> {
  /// Borrows the metadata of one parked connection.
  #[inline]
  pub fn with_slot<R>(&self, key: IdleKey, f: impl FnOnce(&IdleSlot<S>) -> R) -> Option<R> {
    let slot_key = *self.set.get(key)?;
    self.slot_handle.with(slot_key, f)
  }

  /// Mutably borrows the metadata of one parked connection.
  #[inline]
  pub fn with_slot_mut<R>(
    &mut self,
    key: IdleKey,
    f: impl FnOnce(&mut IdleSlot<S>) -> R,
  ) -> Option<R> {
    let slot_key = *self.set.get(key)?;
    self.slot_handle.with_mut(slot_key, f)
  }

  /// Returns the shared parked-slot handle used for slot queries and cancellation.
  #[inline]
  #[must_use]
  pub fn slot_handle(&self) -> IdleSlotHandle<S> {
    self.slot_handle.clone()
  }

  /// Resident bytes retained by every parked overlay.
  #[must_use]
  pub fn overlay_byte(&self) -> usize {
    let table = self.slot_handle.inner.borrow();
    table
      .slot_slab
      .iter()
      .map(|(_, slot)| slot.overlay_byte())
      .sum()
  }
}
