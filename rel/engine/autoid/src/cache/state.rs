//! Mutable window state, adaptive sizing and the per-key generation fence.

use core::ops::RangeInclusive;

use anydb_spi_type::ReclaimCache;
use ihash::{HashMap, HashMapExt, HashSet};
use wsieve::WSieve;

use super::AutoIdSlot;
use crate::{
  error::{AutoIdErr, Result},
  model::{AutoIdCfg, AutoIdKey, AutoIdKind},
};

/// `(org, database, table component)` index key of resident column windows.
type TableKey = (u64, u64, u64);

/// Snapshot of a resident window that can serve an allocation right now.
pub(super) struct LiveWindow {
  next: i64,
  end: i64,
  step: u64,
}

/// Newly reserved inclusive window paired with its commit timestamp.
pub(super) struct InstalledWindow {
  pub(super) start: i64,
  pub(super) end: i64,
  pub(super) step: u64,
  pub(super) commit_ts: u64,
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
  /// Resident windows in eviction order.
  entry: WSieve<AutoIdKey, AutoIdSlot>,
  /// Resident keys, used to invalidate by org or table without scanning the
  /// LRU internals.
  resident_map: HashMap<AutoIdKey, ()>,
  /// Resident column keys grouped by their storage table component.
  ///
  /// One deleted table must not scan every resident org, so a table
  /// invalidation walks only the windows that belong to that exact table.
  table_map: HashMap<TableKey, HashSet<AutoIdKey>>,
  /// Resident keys grouped by `org_id` for O(k) org invalidation.
  org_map: HashMap<u64, HashSet<AutoIdKey>>,
  /// Resident keys grouped by `(org_id, db_id)` for O(k) database invalidation.
  db_map: HashMap<(u64, u64), HashSet<AutoIdKey>>,
  /// Keys whose in-flight refill must be discarded after a durable reset.
  ///
  /// Only a key that is being refilled when a reset happens needs a fence, so
  /// this map stays as small as the number of concurrent refills.
  pub(super) leader_map: HashMap<AutoIdKey, ()>,
  /// Per-key fence epoch; a missing key means the unfenced epoch zero.
  generation_map: HashMap<AutoIdKey, u64>,
  /// Monotonic source of fence epochs.
  generation_seq: u64,
}

impl CacheState {
  /// Creates the bounded state of one cache.
  ///
  /// # Errors
  ///
  /// Returns [`AutoIdErr::Capacity`] when [`WSieve`] rejects the configured
  /// capacity instead of panicking on a value the public entry point missed.
  pub(super) fn new(cfg: AutoIdCfg) -> Result<Self> {
    if cfg.max_entry == 0 || cfg.max_entry >= u32::MAX as usize {
      return Err(AutoIdErr::Capacity { cap: cfg.max_entry });
    }
    let entry = WSieve::try_new(cfg.max_entry, cfg.max_entry)
      .map_err(|_| AutoIdErr::Capacity { cap: cfg.max_entry })?;
    Ok(Self {
      cap: cfg.max_entry,
      ttl_ms: cfg.ttl_ms,
      min_step: cfg.min_step,
      max_step: cfg.max_step,
      max_step_i32: cfg.max_step_i32,
      entry,
      resident_map: HashMap::new(),
      table_map: HashMap::new(),
      org_map: HashMap::new(),
      db_map: HashMap::new(),
      leader_map: HashMap::new(),
      generation_map: HashMap::new(),
      generation_seq: 0,
    })
  }

  /// Number of resident windows.
  #[inline]
  pub(super) fn resident_len(&self) -> usize {
    self.entry.len()
  }

  /// Borrows one resident window without changing its visited flag.
  #[inline]
  pub(super) fn slot_of(&self, key: AutoIdKey) -> Option<AutoIdSlot> {
    self.entry.peek(&key).copied()
  }

  /// Mutably borrows one resident window and marks it visited.
  #[inline]
  pub(super) fn with_slot_mut<R>(
    &mut self,
    key: AutoIdKey,
    visit: impl FnOnce(&mut AutoIdSlot) -> R,
  ) -> Option<R> {
    self.entry.get_mut(&key).map(visit)
  }

  /// Applies one in-place window update and marks it visited.
  #[inline]
  pub(super) fn update_slot(
    &mut self,
    key: AutoIdKey,
    visit: impl FnOnce(&mut AutoIdSlot),
  ) -> bool {
    let Some(slot) = self.entry.get_mut(&key) else {
      return false;
    };
    visit(slot);
    true
  }

  /// Fences one key only when a refill for it is still in flight.
  pub(super) fn fence_in_flight(&mut self, key: AutoIdKey) {
    if self.leader_map.contains_key(&key) {
      self.fence_key(key);
    }
  }

  /// Drops the fence epoch of one key once no refill can still observe it.
  ///
  /// A fence is only meaningful while a refill that read the previous epoch is
  /// in flight; keeping it afterwards leaks one map entry per failed or
  /// cancelled refill across a reset.
  pub(super) fn clear_fence(&mut self, key: AutoIdKey) {
    if !self.leader_map.contains_key(&key) {
      self.generation_map.remove(&key);
    }
  }

  /// Current fence epoch of one key.
  #[inline]
  pub(super) fn generation_of(&self, key: AutoIdKey) -> u64 {
    self.generation_map.get(&key).copied().unwrap_or(0)
  }

  /// Advances the fence of one key, invalidating its in-flight refill only.
  pub(super) fn fence_key(&mut self, key: AutoIdKey) {
    self.generation_seq = self.generation_seq.wrapping_add(1);
    if self.generation_seq == 0 {
      self.generation_seq = 1;
    }
    let generation = self.generation_seq;
    self.generation_map.insert(key, generation);
  }

  /// Fences every in-flight refill whose key matches `pred`.
  pub(super) fn fence_where(&mut self, mut pred: impl FnMut(AutoIdKey) -> bool) {
    let key_li: Vec<AutoIdKey> = self
      .leader_map
      .keys()
      .copied()
      .filter(|key| pred(*key))
      .collect();
    for key in key_li {
      self.fence_key(key);
    }
  }

  /// Fences every in-flight refill.
  pub(super) fn fence_all(&mut self) {
    let key_li: Vec<AutoIdKey> = self.leader_map.keys().copied().collect();
    for key in key_li {
      self.fence_key(key);
    }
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

  /// Installs one freshly fetched inclusive window unless its key was fenced.
  pub(super) fn install(
    &mut self,
    generation: u64,
    key: AutoIdKey,
    kind: AutoIdKind,
    window: InstalledWindow,
    now_ms: u64,
  ) {
    if generation != self.generation_of(key) {
      self.generation_map.remove(&key);
      log::debug!("auto-id refill discarded across a per-key reset fence");
      return;
    }
    self.generation_map.remove(&key);
    let InstalledWindow {
      start,
      end,
      step,
      commit_ts,
    } = window;
    let eff = self.eff_step(kind);
    let updated = self.with_slot_mut(key, |slot| {
      // Only a live window owns disjoint identifiers; an empty slot is
      // replaced by the authoritative store window so a remote downward reset
      // is not clamped by stale boundaries and cannot spin refills.
      let (start, end) = if slot.has_batch {
        // A newer reservation must never move `next` backward, and an
        // out-of-order concurrent reservation must never shrink the window.
        (start.max(slot.next), slot.end.max(end))
      } else {
        (start, end)
      };
      slot.kind = kind;
      slot.next = start;
      slot.end = end;
      slot.batch_start = start;
      slot.step = slot.step.max(step).min(eff);
      slot.fetched_at_ms = now_ms;
      slot.commit_ts = slot.commit_ts.max(commit_ts);
      slot.has_batch = start <= slot.end;
    });
    if updated.is_some() {
      self.index_key(key);
      return;
    }
    let slot = AutoIdSlot {
      key,
      kind,
      next: start,
      end,
      batch_start: start,
      step: step.min(eff).max(self.min_step),
      fetched_at_ms: now_ms,
      commit_ts,
      has_batch: start <= end,
    };
    let Ok(out) = self.entry.insert(key, slot, 1) else {
      return;
    };
    self.resident_map.insert(key, ());
    self.index_key(key);
    for (old_key, ..) in out.evicted_li {
      self.resident_map.remove(&old_key);
      self.unindex_key(old_key);
    }
  }

  /// Storage table component of one resident column key.
  fn table_key_of(key: AutoIdKey) -> Option<TableKey> {
    key
      .is_column()
      .then(|| (key.org_id(), key.db_id(), key.column_table_id()))
  }

  /// Adds one resident key to its org, database and table buckets.
  fn index_key(&mut self, key: AutoIdKey) {
    self.org_map.entry(key.org_id()).or_default().insert(key);
    self
      .db_map
      .entry((key.org_id(), key.db_id()))
      .or_default()
      .insert(key);
    if let Some(table_key) = Self::table_key_of(key) {
      self.table_map.entry(table_key).or_default().insert(key);
    }
  }

  /// Removes one resident key from its org, database and table buckets.
  fn unindex_key(&mut self, key: AutoIdKey) {
    if let Some(bucket) = self.org_map.get_mut(&key.org_id()) {
      bucket.remove(&key);
      if bucket.is_empty() {
        self.org_map.remove(&key.org_id());
      }
    }
    let db_key = (key.org_id(), key.db_id());
    if let Some(bucket) = self.db_map.get_mut(&db_key) {
      bucket.remove(&key);
      if bucket.is_empty() {
        self.db_map.remove(&db_key);
      }
    }
    let Some(table_key) = Self::table_key_of(key) else {
      return;
    };
    let Some(bucket) = self.table_map.get_mut(&table_key) else {
      return;
    };
    bucket.remove(&key);
    if bucket.is_empty() {
      self.table_map.remove(&table_key);
    }
  }

  /// Resident keys of one org.
  pub(super) fn org_key_li(&self, org_id: u64) -> Vec<AutoIdKey> {
    self
      .org_map
      .get(&org_id)
      .map_or_else(Vec::new, |bucket| bucket.iter().copied().collect())
  }

  /// Resident keys of one `(org_id, db_id)` pair.
  pub(super) fn db_key_li(&self, org_id: u64, db_id: u64) -> Vec<AutoIdKey> {
    self
      .db_map
      .get(&(org_id, db_id))
      .map_or_else(Vec::new, |bucket| bucket.iter().copied().collect())
  }

  /// Resident keys of one exact table component.
  pub(super) fn table_key_li(&self, org_id: u64, db_id: u64, table_key: u64) -> Vec<AutoIdKey> {
    self
      .table_map
      .get(&(org_id, db_id, table_key))
      .map_or_else(Vec::new, |bucket| bucket.iter().copied().collect())
  }

  /// Validates the resident window and reports whether it can serve now.
  pub(super) fn probe(&mut self, key: AutoIdKey, kind: AutoIdKind, now_ms: u64) -> Probe {
    let Some(slot) = self.entry.peek(&key).copied() else {
      return Probe::Refill;
    };
    if slot.kind != kind {
      let min_step = self.min_step;
      if let Some(slot) = self.entry.peek_mut(&key) {
        slot.kind = kind;
        slot.step = min_step;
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
      // An idle window keeps its unconsumed identifiers: discarding them on the
      // TTL edge would burn one segment per idle cycle and leave a permanent
      // gap. Only the next reservation shrinks.
      if elapsed > self.ttl_ms {
        let used = u64::try_from(next.saturating_sub(batch_start)).unwrap_or(0);
        let new_step = self.shrink(used, elapsed, step);
        if let Some(slot) = self.entry.peek_mut(&key) {
          slot.step = new_step;
        }
      }
      return Probe::Live(LiveWindow { next, end, step });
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
    if let Some(slot) = self.entry.peek_mut(&key) {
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
        let fresh = self
          .entry
          .peek(&key)
          .is_some_and(|slot| slot.next == slot.batch_start);
        let slot_opt = if fresh {
          self.entry.peek_mut(&key)
        } else {
          self.entry.get_mut(&key)
        };
        if let Some(slot) = slot_opt {
          if let Some(after) = id.checked_add(1) {
            slot.next = after;
          } else {
            slot.has_batch = false;
          }
        }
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
    if count == 0 {
      return Err(AutoIdErr::EmptyBatch);
    }
    if count > kind.max_val() as u64 {
      return Err(AutoIdErr::BadCount { count });
    }
    let window = match self.probe(key, kind, now_ms) {
      Probe::Live(window) => window,
      Probe::Refill => return Ok(BatchTake::Refill),
      Probe::Overflow => return Ok(BatchTake::Overflow),
    };
    let remaining = window.end.abs_diff(window.next).saturating_add(1);
    if remaining >= count {
      let span = i64::try_from(count - 1).map_err(|_| AutoIdErr::BadCount { count })?;
      let last = window.next.saturating_add(span).min(window.end);
      let fresh = self
        .entry
        .peek(&key)
        .is_some_and(|slot| slot.next == slot.batch_start);
      let slot_opt = if fresh {
        self.entry.peek_mut(&key)
      } else {
        self.entry.get_mut(&key)
      };
      if let Some(slot) = slot_opt {
        if let Some(after) = last.checked_add(1) {
          slot.next = after;
        } else {
          slot.has_batch = false;
        }
      }
      return Ok(BatchTake::Range(window.next..=last));
    }
    // A batch is all-or-nothing: when the type headroom cannot satisfy `count`,
    // keep the remaining cached ids for single-row allocation.
    let headroom = u64::try_from(kind.max_val().saturating_sub(window.end)).unwrap_or(0);
    if headroom < count {
      return Ok(BatchTake::Overflow);
    }
    // The short window is discarded inside the TTL, so grow the step now to
    // avoid one KV CAS round trip per batch forever.
    let grown = window.step.saturating_mul(2).min(self.eff_step(kind));
    if let Some(slot) = self.entry.get_mut(&key) {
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
    let type_max = kind.max_val();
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
    let (step, end) = self.entry.peek(&key).map_or((self.min_step, 0), |slot| {
      // An empty slot has no authoritative end; its stale boundary must not
      // cap the headroom of the next reservation.
      let end = if slot.has_batch { slot.end } else { 0 };
      (slot.step.min(eff), end)
    });
    let end = end.clamp(0, type_max);
    let headroom = u64::try_from(type_max - end).unwrap_or(u64::MAX);
    (step, headroom, type_max)
  }

  /// Removes one resident window.
  ///
  /// The fence epoch is released too when no refill for the key is in flight;
  /// an in-flight refill still needs it to discard its own stale reservation.
  pub(super) fn evict_key(&mut self, key: AutoIdKey) -> bool {
    self.resident_map.remove(&key);
    self.unindex_key(key);
    self.clear_fence(key);
    self.entry.remove(&key).is_some()
  }

  /// Removes every resident window matching `pred` and returns the drop count.
  pub(super) fn evict_where(&mut self, pred: impl FnMut(&AutoIdSlot) -> bool) -> usize {
    let key_li = self.matching_key_li(pred);
    let mut dropped = 0;
    for key in key_li {
      if self.evict_key(key) {
        dropped += 1;
      }
    }
    dropped
  }

  /// Collects the keys whose resident window matches `pred`.
  fn matching_key_li(&self, mut pred: impl FnMut(&AutoIdSlot) -> bool) -> Vec<AutoIdKey> {
    self
      .resident_map
      .keys()
      .copied()
      .filter(|key| self.entry.peek(key).is_some_and(&mut pred))
      .collect()
  }

  /// Trims the cache to `target` residents and returns the evicted keys.
  pub(super) fn trim_to_keys(&mut self, target: usize) -> Vec<AutoIdKey> {
    let mut evicted = Vec::new();
    while self.entry.len() > target {
      let Some((key, ..)) = self.entry.evict_one() else {
        break;
      };
      self.resident_map.remove(&key);
      self.unindex_key(key);
      self.clear_fence(key);
      evicted.push(key);
    }
    evicted
  }

  /// Trims the cache to `target` residents by evicting SIEVE victims.
  pub(super) fn trim_to(&mut self, target: usize) -> usize {
    self.trim_to_keys(target).len()
  }

  /// Releases the backing containers once every entry was evicted.
  pub(super) fn shrink_if_empty(&mut self) {
    if !self.entry.is_empty() {
      return;
    }
    self.entry.shrink_to_fit();
    self.resident_map.clear();
    self.table_map.clear();
    self.org_map.clear();
    self.db_map.clear();
    self.resident_map.shrink_to_fit();
    self.table_map.shrink_to_fit();
    self.org_map.shrink_to_fit();
    self.db_map.shrink_to_fit();
  }
}

impl ReclaimCache for CacheState {
  type Evicted = AutoIdKey;

  #[inline]
  fn max_entry(&self) -> usize {
    self.cap
  }

  #[inline]
  fn len(&self) -> usize {
    self.resident_len()
  }

  fn trim_to_len(&mut self, target: usize) -> Vec<Self::Evicted> {
    self.trim_to_keys(target)
  }

  fn shrink_to_fit(&mut self) {
    self.shrink_if_empty();
  }
}
