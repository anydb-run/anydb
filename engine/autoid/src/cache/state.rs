//! Mutable window state, adaptive sizing and the generation fence.

use core::ops::RangeInclusive;

use hio_slab::Slab;
use ihash::{HashMap, HashMapExt};

use super::AutoIdSlot;
use crate::{
  error::{AutoIdErr, Result},
  model::{AutoIdCfg, AutoIdKey, AutoIdKind},
};

/// Sentinel of an empty recency link.
pub(super) const NIL: u32 = u32::MAX;
/// Smallest container capacity allocated before the cache grows.
pub(super) const INITIAL_CAP: usize = 64;

/// Snapshot of a resident window that can serve an allocation right now.
pub(super) struct LiveWindow {
  idx: u32,
  next: i64,
  end: i64,
  step: u64,
}

/// Result of probing one resident window.
pub(super) enum Probe {
  /// The window has identifiers left inside its TTL.
  Live(LiveWindow),
  /// A store reservation is required.
  Refill,
  /// The identifier domain is exhausted.
  Overflow,
}

/// Result of one single-identifier take.
pub(super) enum Take {
  /// One identifier was served.
  Id(i64),
  /// A store reservation is required.
  Refill,
  /// The identifier domain is exhausted.
  Overflow,
}

/// Result of one batch take.
pub(super) enum BatchTake {
  /// A contiguous identifier range was served.
  Range(RangeInclusive<i64>),
  /// A store reservation is required.
  Refill,
  /// The identifier domain is exhausted.
  Overflow,
}

/// Mutable bounded cache state shared with the reclaim hook.
pub(super) struct CacheState {
  /// Hard upper bound on resident windows.
  pub(super) cap: usize,
  /// Idle lifetime of one window.
  pub(super) ttl_ms: u64,
  /// First prefetch step.
  min_step: u64,
  /// Largest step of a 64-bit sequence.
  max_step: u64,
  /// Largest step of a 32-bit sequence.
  max_step_i32: u64,
  /// Resident windows.
  pub(super) slot_li: Slab<AutoIdSlot>,
  /// Key-to-slot index.
  pub(super) index: HashMap<AutoIdKey, u32>,
  /// Most recently used slot.
  pub(super) head: u32,
  /// Least recently used slot.
  pub(super) tail: u32,
  /// Monotonic reset fence.
  ///
  /// Every durable reset bumps it, so a refill that started before the reset
  /// is discarded on install instead of moving the local cursor backward.
  pub(super) generation: u64,
}

impl CacheState {
  /// Creates the bounded state of one cache.
  pub(super) fn new(cfg: AutoIdCfg) -> Self {
    let initial = cfg.max_entry.min(INITIAL_CAP);
    Self {
      cap: cfg.max_entry,
      ttl_ms: cfg.ttl_ms,
      min_step: cfg.min_step,
      max_step: cfg.max_step,
      max_step_i32: cfg.max_step_i32,
      slot_li: Slab::with_capacity(initial),
      index: HashMap::with_capacity(initial),
      head: NIL,
      tail: NIL,
      generation: 0,
    }
  }

  /// Advances the reset fence, invalidating every in-flight refill.
  #[inline]
  pub(super) fn bump_generation(&mut self) {
    self.generation = self.generation.wrapping_add(1);
  }

  /// Largest step allowed for one identifier type.
  fn eff_step(&self, kind: AutoIdKind) -> u64 {
    let capped = if kind.is_32bit() {
      self.max_step.min(self.max_step_i32)
    } else {
      self.max_step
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

  /// Installs one freshly fetched inclusive window unless a reset intervened.
  pub(super) fn install(
    &mut self,
    generation: u64,
    key: AutoIdKey,
    kind: AutoIdKind,
    window: (i64, i64, u64),
    now_ms: u64,
  ) {
    if generation != self.generation {
      log::debug!("auto-id refill discarded across a reset fence");
      return;
    }
    let (start, end, step) = window;
    let eff = self.eff_step(kind);
    let idx = match self.index.get(&key).copied() {
      Some(idx) => idx,
      None => self.ensure_slot(key, kind, now_ms),
    };
    if let Some(slot) = self.slot_li.get_mut(idx) {
      // A newer reservation must never move `next` backward.
      let start = start.max(slot.next);
      slot.kind = kind;
      slot.next = start;
      // Out-of-order concurrent reservations must never shrink the window.
      slot.end = slot.end.max(end);
      slot.batch_start = start;
      slot.step = slot.step.max(step).min(eff);
      slot.fetched_at_ms = now_ms;
      slot.has_batch = start <= slot.end;
    }
    self.touch(idx);
  }

  /// Validates the resident window and reports whether it can serve now.
  pub(super) fn probe(&mut self, key: AutoIdKey, kind: AutoIdKind, now_ms: u64) -> Probe {
    let Some(idx) = self.index.get(&key).copied() else {
      return Probe::Refill;
    };
    let Some(slot) = self.slot_li.get(idx) else {
      return Probe::Refill;
    };
    if slot.kind != kind {
      let reset_step = self.min_step;
      if let Some(slot) = self.slot_li.get_mut(idx) {
        slot.kind = kind;
        slot.step = reset_step;
        slot.has_batch = false;
      }
      return Probe::Refill;
    }
    if !slot.has_batch {
      return Probe::Refill;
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
        return Probe::Live(LiveWindow {
          idx,
          next,
          end,
          step,
        });
      }
      let used = u64::try_from(next.saturating_sub(batch_start)).unwrap_or(0);
      let new_step = self.shrink(used, elapsed, step);
      if let Some(slot) = self.slot_li.get_mut(idx) {
        slot.step = new_step;
        slot.has_batch = false;
      }
      return Probe::Refill;
    }
    if end >= kind.max_val() {
      return Probe::Overflow;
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
    Probe::Refill
  }

  /// Takes one identifier or reports that a store call is required.
  pub(super) fn take_one(&mut self, key: AutoIdKey, kind: AutoIdKind, now_ms: u64) -> Take {
    match self.probe(key, kind, now_ms) {
      Probe::Live(window) => {
        let id = window.next;
        if let Some(slot) = self.slot_li.get_mut(window.idx) {
          if let Some(after) = id.checked_add(1) {
            slot.next = after;
          } else {
            slot.has_batch = false;
          }
        }
        self.touch(window.idx);
        Take::Id(id)
      }
      Probe::Refill => Take::Refill,
      Probe::Overflow => Take::Overflow,
    }
  }

  /// Takes `count` contiguous identifiers or reports that a reservation is
  /// required.
  pub(super) fn take_batch(
    &mut self,
    key: AutoIdKey,
    kind: AutoIdKind,
    count: u64,
    now_ms: u64,
  ) -> Result<BatchTake> {
    let window = match self.probe(key, kind, now_ms) {
      Probe::Live(window) => window,
      Probe::Refill => return Ok(BatchTake::Refill),
      Probe::Overflow => return Ok(BatchTake::Overflow),
    };
    let remaining = window.end.abs_diff(window.next).saturating_add(1);
    if remaining >= count {
      let span = i64::try_from(count - 1).map_err(|_| AutoIdErr::BadCount { count })?;
      let last = window.next.saturating_add(span).min(window.end);
      if let Some(slot) = self.slot_li.get_mut(window.idx) {
        if let Some(after) = last.checked_add(1) {
          slot.next = after;
        } else {
          slot.has_batch = false;
        }
      }
      self.touch(window.idx);
      return Ok(BatchTake::Range(window.next..=last));
    }
    // A batch is all-or-nothing: when the type headroom cannot satisfy `count`,
    // keep the remaining cached ids for single-row allocation.
    let headroom = u64::try_from(kind.max_val().saturating_sub(window.end)).unwrap_or(0);
    if headroom < count {
      return Ok(BatchTake::Overflow);
    }
    // The short window is discarded inside the TTL, so grow the step now to
    // avoid one TiKV CAS round trip per batch forever.
    let grown = window.step.saturating_mul(2).min(self.eff_step(kind));
    if let Some(slot) = self.slot_li.get_mut(window.idx) {
      slot.step = grown;
      slot.has_batch = false;
    }
    Ok(BatchTake::Refill)
  }

  /// Step and headroom-limited size of the next single reservation.
  pub(super) fn refill_req_one(&self, key: AutoIdKey, kind: AutoIdKind) -> Result<u64> {
    let (step, headroom, type_max) = self.refill_step(key, kind);
    let req = step.min(headroom);
    if req == 0 {
      Err(AutoIdErr::Overflow { max: type_max })
    } else {
      Ok(req)
    }
  }

  /// Step and headroom-limited size of the next bulk reservation.
  pub(super) fn refill_req_batch(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    count: u64,
  ) -> Result<u64> {
    if count == 0 {
      return Err(AutoIdErr::EmptyBatch);
    }
    let type_max = kind.max_val();
    if count > type_max as u64 {
      return Err(AutoIdErr::BadCount { count });
    }
    let (step, headroom, _) = self.refill_step(key, kind);
    if headroom < count {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let pow2 = count.checked_next_power_of_two().unwrap_or(count);
    let base = step.max(pow2).min(self.eff_step(kind)).max(count);
    let req = base.min(headroom);
    if req == 0 {
      Err(AutoIdErr::Overflow { max: type_max })
    } else {
      Ok(req)
    }
  }

  /// Current step and remaining type headroom of one key.
  fn refill_step(&self, key: AutoIdKey, kind: AutoIdKind) -> (u64, u64, i64) {
    let type_max = kind.max_val();
    let eff = self.eff_step(kind);
    let (step, end) = self
      .slot_li
      .get(self.index.get(&key).copied().unwrap_or(NIL))
      .map_or((self.min_step, 0), |slot| (slot.step.min(eff), slot.end));
    let end = end.clamp(0, type_max);
    let headroom = u64::try_from(type_max - end).unwrap_or(u64::MAX);
    (step, headroom, type_max)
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
  pub(super) fn evict_idx(&mut self, idx: u32) {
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

  /// Walks the recency list once, evicting matching slots with O(1) extra space.
  pub(super) fn evict_where(&mut self, mut pred: impl FnMut(&AutoIdSlot) -> bool) -> usize {
    let mut dropped = 0;
    let mut cur = self.head;
    while cur != NIL {
      let next = match self.slot_li.get(cur) {
        Some(slot) => slot.next_link,
        None => NIL,
      };
      let matched = self.slot_li.get(cur).is_some_and(&mut pred);
      if matched {
        self.evict_idx(cur);
        dropped += 1;
      }
      cur = next;
    }
    dropped
  }

  /// Trims the recency list to `target` residents.
  pub(super) fn trim_to(&mut self, target: usize) -> usize {
    let before = self.index.len();
    while self.index.len() > target && self.evict_tail().is_some() {}
    before - self.index.len()
  }

  /// Releases the backing containers once every entry was evicted.
  pub(super) fn shrink_if_empty(&mut self) {
    if !self.index.is_empty() {
      return;
    }
    let cap = self.cap.min(INITIAL_CAP);
    self.slot_li = Slab::with_capacity(cap);
    self.index = HashMap::with_capacity(cap);
    self.head = NIL;
    self.tail = NIL;
  }
}
