//! Bounded per-core cache of adaptive auto-increment windows.
//!
//! Each hot `(tenant, database, sequence)` owns one reserved ID window in
//! memory. A window doubles its step when it drains inside [`AutoIdCfg::ttl_ms`]
//! and shrinks back when the TTL expires with many rows unused, so a burst costs
//! O(log step) storage round trips while an idle table keeps its restart gap
//! below `min_step`. Concurrent allocations of the same key share one in-flight
//! store call through a local single-flight queue. The resident window count is
//! hard bounded by an intrusive LRU over `hio_slab::Slab` and `ihash::HashMap`,
//! so a node serving 100M+ tenants keeps a constant footprint.

use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{collections::hash_map::Entry, ops::RangeInclusive, rc::Rc};

use hio::{ReclaimId, r#trait::ReclaimHook, try_register_reclaim, unregister_reclaim};
use hio_slab::Slab;
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{AutoIdErr, Result},
  model::{AutoIdCfg, AutoIdKey, AutoIdKind},
  store::AutoIdStore,
};

/// Sentinel of an empty recency link.
const NIL: u32 = u32::MAX;

/// One resident auto-increment window.
#[derive(Debug, Clone, Copy)]
pub struct AutoIdSlot {
  /// Sequence served by this window.
  pub key: AutoIdKey,
  /// Identifier type of the sequence.
  pub kind: AutoIdKind,
  /// Next identifier to hand out.
  pub next: i64,
  /// Last identifier reserved by the current window.
  pub end: i64,
  /// First identifier of the current window.
  pub batch_start: i64,
  /// Adaptive step applied to the next reservation.
  pub step: u64,
  /// Timestamp at which the current window was fetched.
  pub fetched_at_ms: u64,
  /// Previous recency link.
  pub prev: u32,
  /// Next recency link.
  pub next_link: u32,
  /// Whether `[next, end]` still holds identifiers.
  pub has_batch: bool,
}

/// Result of one single-identifier take.
enum Take {
  Id(i64),
  Refill,
  Overflow,
}

/// Result of one batch take.
enum BatchTake {
  Range(RangeInclusive<i64>),
  Refill,
  Overflow,
}

/// Mutable bound cache state shared with the reclaim hook.
struct CacheState {
  cap: usize,
  ttl_ms: u64,
  min_step: u64,
  max_step: u64,
  max_step_i32: u64,
  slot_li: Slab<AutoIdSlot>,
  index: HashMap<AutoIdKey, u32>,
  head: u32,
  tail: u32,
}

impl CacheState {
  /// Largest step allowed for one identifier type.
  fn eff_step(&self, kind: AutoIdKind) -> u64 {
    let capped = match kind {
      AutoIdKind::Int4 => self.max_step.min(self.max_step_i32),
      AutoIdKind::Int8 => self.max_step,
    };
    capped.max(self.min_step)
  }

  /// Shrinks or resets the step after an idle TTL expired.
  fn shrink(&self, used: u64, elapsed: u64, step: u64) -> u64 {
    if used == 0 || elapsed >= self.ttl_ms.saturating_mul(2) {
      return self.min_step;
    }
    if used.saturating_mul(2) >= step {
      return step;
    }
    let upper = (step / 2).max(self.min_step);
    used
      .checked_next_power_of_two()
      .unwrap_or(used)
      .clamp(self.min_step, upper)
  }

  /// Creates the slot of a cold key and returns its index.
  fn ensure_slot(&mut self, key: AutoIdKey, kind: AutoIdKind, now_ms: u64) -> u32 {
    if let Some(&idx) = self.index.get(&key) {
      return idx;
    }
    if self.index.len() >= self.cap {
      self.evict_tail();
    }
    let next = self.head;
    let idx = self.slot_li.insert(AutoIdSlot {
      key,
      kind,
      next: 1,
      end: 0,
      batch_start: 1,
      step: self.min_step,
      fetched_at_ms: now_ms,
      prev: NIL,
      next_link: next,
      has_batch: false,
    });
    self.index.insert(key, idx);
    if next == NIL {
      self.tail = idx;
    } else if let Some(slot) = self.slot_li.get_mut(next) {
      slot.prev = idx;
    }
    self.head = idx;
    idx
  }

  /// Installs one freshly fetched inclusive window.
  fn install(&mut self, key: AutoIdKey, kind: AutoIdKind, window: (i64, i64, u64), now_ms: u64) {
    let (start, end, step) = window;
    let eff = self.eff_step(kind);
    let idx = match self.index.get(&key).copied() {
      Some(idx) => idx,
      None => self.ensure_slot(key, kind, now_ms),
    };
    if let Some(slot) = self.slot_li.get_mut(idx) {
      // A stale in-flight reservation must not move `next` below a rebase
      // watermark that landed while it was awaiting the store.
      let start = start.max(slot.next);
      slot.kind = kind;
      slot.next = start;
      slot.end = end;
      slot.batch_start = start;
      slot.step = slot.step.max(step).min(eff);
      slot.fetched_at_ms = now_ms;
      slot.has_batch = start <= end;
    }
    self.touch(idx);
  }

  /// Takes one identifier or reports that a store call is required.
  fn take_one(&mut self, key: AutoIdKey, kind: AutoIdKind, now_ms: u64) -> Take {
    let Some(idx) = self.index.get(&key).copied() else {
      self.ensure_slot(key, kind, now_ms);
      return Take::Refill;
    };
    let Some(slot) = self.slot_li.get(idx) else {
      return Take::Refill;
    };
    if slot.kind != kind {
      let reset_step = self.min_step;
      if let Some(slot) = self.slot_li.get_mut(idx) {
        slot.kind = kind;
        slot.step = reset_step;
        slot.has_batch = false;
      }
      return Take::Refill;
    }
    if !slot.has_batch {
      return Take::Refill;
    }
    let (next, end, batch_start, step, fetched_at_ms) = (
      slot.next,
      slot.end,
      slot.batch_start,
      slot.step,
      slot.fetched_at_ms,
    );
    let elapsed = now_ms.saturating_sub(fetched_at_ms);
    if next <= end {
      if elapsed <= self.ttl_ms {
        let id = next;
        if let Some(slot) = self.slot_li.get_mut(idx) {
          if let Some(after) = id.checked_add(1) {
            slot.next = after;
          } else {
            slot.has_batch = false;
          }
        }
        self.touch(idx);
        return Take::Id(id);
      }
      let used = u64::try_from(next.saturating_sub(batch_start)).unwrap_or(0);
      let new_step = self.shrink(used, elapsed, step);
      if let Some(slot) = self.slot_li.get_mut(idx) {
        slot.step = new_step;
        slot.has_batch = false;
      }
      return Take::Refill;
    }
    if end >= kind.max_val() {
      return Take::Overflow;
    }
    let new_step = if elapsed <= self.ttl_ms {
      step.saturating_mul(2).min(self.eff_step(kind))
    } else {
      let used = u64::try_from(next.saturating_sub(batch_start)).unwrap_or(0);
      self.shrink(used, elapsed, step)
    };
    if let Some(slot) = self.slot_li.get_mut(idx) {
      slot.step = new_step;
      slot.has_batch = false;
    }
    Take::Refill
  }

  /// Takes `count` contiguous identifiers or reports that a store call is required.
  fn take_batch(
    &mut self,
    key: AutoIdKey,
    kind: AutoIdKind,
    count: u64,
    now_ms: u64,
  ) -> Result<BatchTake> {
    let Some(idx) = self.index.get(&key).copied() else {
      self.ensure_slot(key, kind, now_ms);
      return Ok(BatchTake::Refill);
    };
    let Some(slot) = self.slot_li.get(idx) else {
      return Ok(BatchTake::Refill);
    };
    if slot.kind != kind {
      let reset_step = self.min_step;
      if let Some(slot) = self.slot_li.get_mut(idx) {
        slot.kind = kind;
        slot.step = reset_step;
        slot.has_batch = false;
      }
      return Ok(BatchTake::Refill);
    }
    if !slot.has_batch {
      return Ok(BatchTake::Refill);
    }
    let (next, end, batch_start, step, fetched_at_ms) = (
      slot.next,
      slot.end,
      slot.batch_start,
      slot.step,
      slot.fetched_at_ms,
    );
    let elapsed = now_ms.saturating_sub(fetched_at_ms);
    if next <= end {
      if elapsed <= self.ttl_ms {
        let remaining = u64::try_from((end - next).saturating_add(1)).unwrap_or(u64::MAX);
        if remaining >= count {
          let span = i64::try_from(count - 1).map_err(|_| AutoIdErr::BadCount { count })?;
          let last = next.saturating_add(span).min(end);
          if let Some(slot) = self.slot_li.get_mut(idx) {
            if let Some(after) = last.checked_add(1) {
              slot.next = after;
            } else {
              slot.has_batch = false;
            }
          }
          self.touch(idx);
          return Ok(BatchTake::Range(next..=last));
        }
        // A batch is all-or-nothing: when the type headroom cannot satisfy
        // `count`, keep the remaining cached ids for single-row allocation.
        let headroom = u64::try_from(kind.max_val().saturating_sub(end)).unwrap_or(0);
        if headroom < count {
          return Ok(BatchTake::Overflow);
        }
        if let Some(slot) = self.slot_li.get_mut(idx) {
          slot.has_batch = false;
        }
        return Ok(BatchTake::Refill);
      }
      let used = u64::try_from(next.saturating_sub(batch_start)).unwrap_or(0);
      let new_step = self.shrink(used, elapsed, step);
      if let Some(slot) = self.slot_li.get_mut(idx) {
        slot.step = new_step;
        slot.has_batch = false;
      }
      return Ok(BatchTake::Refill);
    }
    if end >= kind.max_val() {
      return Ok(BatchTake::Overflow);
    }
    let new_step = if elapsed <= self.ttl_ms {
      step.saturating_mul(2).min(self.eff_step(kind))
    } else {
      let used = u64::try_from(next.saturating_sub(batch_start)).unwrap_or(0);
      self.shrink(used, elapsed, step)
    };
    if let Some(slot) = self.slot_li.get_mut(idx) {
      slot.step = new_step;
      slot.has_batch = false;
    }
    Ok(BatchTake::Refill)
  }

  /// Step and headroom-limited size of the next single reservation.
  fn refill_req_one(&self, key: AutoIdKey, kind: AutoIdKind) -> Result<u64> {
    let type_max = kind.max_val();
    let eff = self.eff_step(kind);
    let (step, end) = self
      .slot_li
      .get(self.index.get(&key).copied().unwrap_or(NIL))
      .map_or((self.min_step, 0), |slot| (slot.step.min(eff), slot.end));
    let end = end.clamp(0, type_max);
    let headroom = u64::try_from(type_max - end).unwrap_or(u64::MAX);
    let req = step.min(headroom);
    if req == 0 {
      Err(AutoIdErr::Overflow { max: type_max })
    } else {
      Ok(req)
    }
  }

  /// Step and headroom-limited size of the next bulk reservation.
  fn refill_req_batch(&self, key: AutoIdKey, kind: AutoIdKind, count: u64) -> Result<u64> {
    if count == 0 {
      return Err(AutoIdErr::EmptyBatch);
    }
    let type_max = kind.max_val();
    if count > type_max as u64 {
      return Err(AutoIdErr::BadCount { count });
    }
    let eff = self.eff_step(kind);
    let (step, end) = self
      .slot_li
      .get(self.index.get(&key).copied().unwrap_or(NIL))
      .map_or((self.min_step, 0), |slot| (slot.step.min(eff), slot.end));
    let end = end.clamp(0, type_max);
    let headroom = u64::try_from(type_max - end).unwrap_or(u64::MAX);
    // Fail before reserving the last few values: a batch is all-or-nothing and
    // those values must stay available to single-row allocations.
    if headroom < count {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let pow2 = count.checked_next_power_of_two().unwrap_or(count);
    let base = step.max(pow2).min(eff).max(count);
    let req = base.min(headroom);
    if req == 0 {
      Err(AutoIdErr::Overflow { max: type_max })
    } else {
      Ok(req)
    }
  }

  /// Moves one slot to the most recently used head.
  fn touch(&mut self, idx: u32) {
    if self.head == idx {
      return;
    }
    self.detach(idx);
    let next = self.head;
    if let Some(slot) = self.slot_li.get_mut(idx) {
      slot.prev = NIL;
      slot.next_link = next;
    }
    if next == NIL {
      self.tail = idx;
    } else if let Some(slot) = self.slot_li.get_mut(next) {
      slot.prev = idx;
    }
    self.head = idx;
  }

  /// Unlinks one slot from the recency list.
  fn detach(&mut self, idx: u32) {
    let Some(slot) = self.slot_li.get(idx) else {
      return;
    };
    let prev = slot.prev;
    let next = slot.next_link;
    if prev == NIL {
      self.head = next;
    } else if let Some(prev_slot) = self.slot_li.get_mut(prev) {
      prev_slot.next_link = next;
    }
    if next == NIL {
      self.tail = prev;
    } else if let Some(next_slot) = self.slot_li.get_mut(next) {
      next_slot.prev = prev;
    }
    if let Some(slot) = self.slot_li.get_mut(idx) {
      slot.prev = NIL;
      slot.next_link = NIL;
    }
  }

  /// Removes one slot from the recency list and the slab.
  fn evict_idx(&mut self, idx: u32) {
    self.detach(idx);
    if let Some(slot) = self.slot_li.remove(idx) {
      self.index.remove(&slot.key);
    }
  }

  /// Removes the least recently used slot.
  fn evict_tail(&mut self) -> Option<AutoIdKey> {
    let idx = self.tail;
    if idx == NIL {
      return None;
    }
    self.detach(idx);
    let slot = self.slot_li.remove(idx)?;
    self.index.remove(&slot.key);
    Some(slot.key)
  }

  /// Trims the recency list to `target` residents.
  fn trim_to(&mut self, target: usize) -> usize {
    let before = self.index.len();
    while self.index.len() > target && self.evict_tail().is_some() {}
    before - self.index.len()
  }
}

/// Reclaim hook that trims an idle cache to half its capacity.
struct CacheReclaim {
  state: Rc<RefCell<CacheState>>,
}

impl ReclaimHook for CacheReclaim {
  fn on_reclaim(&self, _now_ns: u64) {
    let target = self.state.borrow().cap / 2;
    let dropped = self.state.borrow_mut().trim_to(target);
    if dropped != 0 {
      log::debug!("auto-id cache reclaim dropped {dropped} slot");
    }
  }

  fn has_reclaim(&self) -> bool {
    let state = self.state.borrow();
    state.index.len() > state.cap / 2
  }
}

/// Local single-flight queue keyed by sequence.
struct Flight {
  wait: RefCell<HashMap<AutoIdKey, Vec<Waker>>>,
}

impl Flight {
  /// Creates an empty queue.
  fn new() -> Self {
    Self {
      wait: RefCell::new(HashMap::new()),
    }
  }

  /// Registers the caller as leader, or returns `false` as a follower.
  fn enter(&self, key: AutoIdKey) -> bool {
    let mut wait = self.wait.borrow_mut();
    match wait.entry(key) {
      Entry::Occupied(_) => false,
      Entry::Vacant(slot) => {
        slot.insert(Vec::new());
        true
      }
    }
  }

  /// Awaits the completion of the current leader.
  fn wait(&self, key: AutoIdKey) -> FlightWait<'_> {
    FlightWait { flight: self, key }
  }

  /// Wakes every follower of one completed leader.
  fn finish(&self, key: AutoIdKey) {
    let Some(waiter_li) = self.wait.borrow_mut().remove(&key) else {
      return;
    };
    for waker in waiter_li {
      waker.wake();
    }
  }
}

/// Future returned by [`Flight::wait`].
struct FlightWait<'a> {
  flight: &'a Flight,
  key: AutoIdKey,
}

impl Future for FlightWait<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.get_mut();
    let mut wait = this.flight.wait.borrow_mut();
    match wait.get_mut(&this.key) {
      Some(waiter_li) => {
        if !waiter_li.iter().any(|waker| waker.will_wake(cx.waker())) {
          waiter_li.push(cx.waker().clone());
        }
        Poll::Pending
      }
      None => Poll::Ready(()),
    }
  }
}

/// Leader guard that always releases its followers.
struct FlightLead<'a> {
  flight: &'a Flight,
  key: AutoIdKey,
}

impl<'a> FlightLead<'a> {
  /// Registers `key` as led by the current task.
  fn new(flight: &'a Flight, key: AutoIdKey) -> Self {
    Self { flight, key }
  }
}

impl Drop for FlightLead<'_> {
  fn drop(&mut self) {
    self.flight.finish(self.key);
  }
}

/// Bounded adaptive auto-increment window cache.
pub struct BoundedAutoIdCache<S: AutoIdStore> {
  store: S,
  state: Rc<RefCell<CacheState>>,
  flight: Flight,
  reclaim: Option<ReclaimId>,
}

impl<S: AutoIdStore> BoundedAutoIdCache<S> {
  /// Creates a cache around `store`.
  pub fn new(store: S, cfg: AutoIdCfg) -> Result<Self> {
    cfg.validate()?;
    let state = Rc::new(RefCell::new(CacheState {
      cap: cfg.max_entry,
      ttl_ms: cfg.ttl_ms,
      min_step: cfg.min_step,
      max_step: cfg.max_step,
      max_step_i32: cfg.max_step_i32,
      slot_li: Slab::with_capacity(cfg.max_entry),
      index: HashMap::with_capacity(cfg.max_entry),
      head: NIL,
      tail: NIL,
    }));
    let reclaim = try_register_reclaim(Rc::new(CacheReclaim {
      state: Rc::clone(&state),
    }))
    .ok();
    Ok(Self {
      store,
      state,
      flight: Flight::new(),
      reclaim,
    })
  }

  /// Store backing this cache.
  #[inline]
  pub fn store(&self) -> &S {
    &self.store
  }

  /// Capacity in resident windows.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.state.borrow().cap
  }

  /// Resident window count.
  #[inline]
  pub fn len(&self) -> usize {
    self.state.borrow().index.len()
  }

  /// Whether no window is resident.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.state.borrow().index.is_empty()
  }

  /// Allocated slab slots, never above the capacity.
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    self.state.borrow().slot_li.slot_cnt()
  }

  /// Copies one resident window.
  pub fn slot_of(&self, key: AutoIdKey) -> Option<AutoIdSlot> {
    let state = self.state.borrow();
    let idx = state.index.get(&key).copied()?;
    state.slot_li.get(idx).copied()
  }

  /// Allocates one identifier.
  pub async fn alloc_one(&self, key: AutoIdKey, kind: AutoIdKind, now_ms: u64) -> Result<i64> {
    loop {
      let outcome = self.state.borrow_mut().take_one(key, kind, now_ms);
      match outcome {
        Take::Id(id) => return Ok(id),
        Take::Overflow => {
          return Err(AutoIdErr::Overflow {
            max: kind.max_val(),
          });
        }
        Take::Refill => {
          if self.flight.enter(key) {
            let lead = FlightLead::new(&self.flight, key);
            let req = match self.state.borrow().refill_req_one(key, kind) {
              Ok(req) => req,
              Err(err) => return Err(err),
            };
            let result = self.refill(key, kind, req, now_ms).await;
            drop(lead);
            result?;
          } else {
            self.flight.wait(key).await;
          }
        }
      }
    }
  }

  /// Allocates `count` contiguous identifiers in one store round trip when the
  /// cached window is short.
  pub async fn alloc_batch(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    count: u64,
    now_ms: u64,
  ) -> Result<RangeInclusive<i64>> {
    if count == 0 {
      return Err(AutoIdErr::EmptyBatch);
    }
    loop {
      let outcome = self
        .state
        .borrow_mut()
        .take_batch(key, kind, count, now_ms)?;
      match outcome {
        BatchTake::Range(range) => return Ok(range),
        BatchTake::Overflow => {
          return Err(AutoIdErr::Overflow {
            max: kind.max_val(),
          });
        }
        BatchTake::Refill => {
          if self.flight.enter(key) {
            let lead = FlightLead::new(&self.flight, key);
            let req = match self.state.borrow().refill_req_batch(key, kind, count) {
              Ok(req) => req,
              Err(err) => return Err(err),
            };
            let result = self.refill(key, kind, req, now_ms).await;
            drop(lead);
            result?;
          } else {
            self.flight.wait(key).await;
          }
        }
      }
    }
  }

  /// Reclaims an unconsumed last identifier of the resident window.
  ///
  /// Returns `true` only when `allocated_id` is still the most recent value of
  /// this slot, so a rolled-back `ON CONFLICT` attempt leaves no gap. Call it
  /// only for a value returned by [`Self::alloc_one`]; the tail of an
  /// [`Self::alloc_batch`] range was already delivered as a contiguous block.
  pub fn try_rollback_last(&self, key: AutoIdKey, allocated_id: i64) -> bool {
    let mut state = self.state.borrow_mut();
    let Some(idx) = state.index.get(&key).copied() else {
      return false;
    };
    let Some(slot) = state.slot_li.get_mut(idx) else {
      return false;
    };
    if !slot.has_batch || allocated_id < slot.batch_start {
      return false;
    }
    if allocated_id.checked_add(1) != Some(slot.next) {
      return false;
    }
    slot.next = allocated_id;
    true
  }

  /// Advances the durable watermark and the cached window past `min_next_val`.
  pub async fn rebase(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    min_next_val: i64,
    now_ms: u64,
  ) -> Result<i64> {
    let type_max = kind.max_val();
    if min_next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let watermark = self.store.rebase(key, min_next_val, type_max).await?;
    let mut state = self.state.borrow_mut();
    if let Some(idx) = state.index.get(&key).copied()
      && let Some(slot) = state.slot_li.get_mut(idx)
      && watermark >= slot.next
    {
      // Record the durable watermark so a reservation near `type_max` sees the
      // real headroom instead of issuing a doomed store call.
      slot.end = slot.end.max(watermark);
      match watermark.checked_add(1) {
        Some(next) => {
          slot.next = next;
          slot.batch_start = next;
          slot.fetched_at_ms = now_ms;
          if slot.next > slot.end {
            slot.has_batch = false;
          }
        }
        None => {
          slot.next = watermark;
          slot.has_batch = false;
        }
      }
    }
    Ok(watermark)
  }

  /// Drops one resident window.
  pub fn invalidate(&self, key: AutoIdKey) -> bool {
    let mut state = self.state.borrow_mut();
    let Some(idx) = state.index.get(&key).copied() else {
      return false;
    };
    state.evict_idx(idx);
    true
  }

  /// Drops every resident window of one tenant and returns the drop count.
  pub fn invalidate_tenant(&self, tenant_id: u64) -> usize {
    let mut state = self.state.borrow_mut();
    let key_li: Vec<AutoIdKey> = state
      .index
      .keys()
      .copied()
      .filter(|key| key.tenant_id == tenant_id)
      .collect();
    let dropped = key_li.len();
    for key in key_li {
      if let Some(idx) = state.index.get(&key).copied() {
        state.evict_idx(idx);
      }
    }
    dropped
  }

  /// Trims the cache to at most `target_cnt` slots and returns the drop count.
  pub fn reclaim(&self, target_cnt: usize) -> usize {
    self.state.borrow_mut().trim_to(target_cnt)
  }

  /// Drops every window idle for longer than `ttl_ms`.
  pub fn sweep_expired(&self, now_ms: u64) -> usize {
    let mut state = self.state.borrow_mut();
    let ttl_ms = state.ttl_ms;
    let mut dropped = 0;
    let mut cur = state.head;
    // Walk the intrusive recency list and capture the successor before the
    // eviction unlinks `cur`, so no temporary index vector is needed.
    while cur != NIL {
      let next = match state.slot_li.get(cur) {
        Some(slot) => slot.next_link,
        None => NIL,
      };
      let expired = state
        .slot_li
        .get(cur)
        .is_some_and(|slot| now_ms.saturating_sub(slot.fetched_at_ms) > ttl_ms);
      if expired {
        state.evict_idx(cur);
        dropped += 1;
      }
      cur = next;
    }
    dropped
  }

  /// Fetches one window and installs it.
  async fn refill(&self, key: AutoIdKey, kind: AutoIdKind, req: u64, now_ms: u64) -> Result<()> {
    let type_max = kind.max_val();
    let (start, end) = self.store.fetch_add(key, req, type_max).await?;
    if start > end {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    self
      .state
      .borrow_mut()
      .install(key, kind, (start, end, req), now_ms);
    Ok(())
  }
}

impl<S: AutoIdStore> Drop for BoundedAutoIdCache<S> {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim.take() {
      unregister_reclaim(id);
    }
  }
}
