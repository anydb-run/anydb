//! Per-catalog table-lock snapshot cache and pending-application queue.

use std::{
  cell::{Cell, RefCell},
  time::{Duration, Instant},
};

use ihash::{HashMap, HashSet};
use wsieve::WSieve;

use super::*;
use crate::table_lock::{
  TABLE_LOCK_MODE_CNT, TableLockHolderId, TableLockScope, table_lock_mode_conflict,
};

/// Encoded width of one table-lock guard row: version plus active mode mask.
pub(super) const TABLE_LOCK_GUARD_LEN: usize = 10;
/// Upper bound on per-core cached table-lock scope entries.
const TABLE_LOCK_CACHE_MAX: usize = 4_096;
/// Mode rank of PostgreSQL `ROW EXCLUSIVE`.
pub(super) const ROW_EXCLUSIVE_MODE: u8 = 2;

/// Identity of one table-lock scope within one catalog instance.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct TableLockScopeKey {
  pub(super) org_id: u64,
  pub(super) db_id: u64,
  pub(super) table_id: u64,
}

/// Identity of one table-lock application awaiting durable confirmation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct TableLockPending {
  /// Monotonic request identity inside one catalog instance.
  pub(super) req_id: u64,
  /// Relation scope of the lock.
  pub(super) scope: TableLockScope,
  /// Session and owner requesting the mode.
  pub(super) holder: TableLockHolderId,
  /// Explicit tag describing whether `holder.owner_id` embeds a node id.
  pub(super) owner_kind: LeaseOwnerKind,
  /// Requested mode rank.
  pub(super) mode: u8,
  /// Modes this holder already owned before the request.
  pub(super) old_mask: u8,
  /// Whether the owning acquisition call is still in progress.
  pub(super) active: bool,
}

/// Snapshot stamp guarding post-commit cache restoration against concurrent
/// invalidations or mutations on the same scope.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct CacheStamp {
  global_gen: u64,
  scope_seq: u64,
}

/// Per-catalog table-lock snapshot cache and pending-application cleanup queue.
///
/// Tracks scopes verified empty and CDC-maintained active guard masks so
/// weak table-lock checks (`ACCESS SHARE`, `ROW SHARE`, `ROW EXCLUSIVE`) can
/// skip TSO and `get_at` while the node lease is live and no conflicting lock
/// is present.
pub(super) struct TableLockCache {
  /// Scopes verified to have neither guard nor holder rows.
  empty_scopes: RefCell<WSieve<TableLockScopeKey, ()>>,
  /// Scopes with a known guard mode mask maintained by CDC or store reads.
  guard_mask_map: RefCell<WSieve<TableLockScopeKey, u16>>,
  /// Secondary index mapping `org_id` to resident scope keys for O(k) org invalidation.
  org_scopes: RefCell<HashMap<u64, HashSet<TableLockScopeKey>>>,
  /// Monotonic deadline until which the local node lease backs lock observations.
  lease_deadline: Cell<Option<Instant>>,
  /// Unconfirmed applications that must be reconciled against storage.
  pending_li: RefCell<Vec<TableLockPending>>,
  /// Next pending request identity.
  next_req_id: Cell<u64>,
  /// Global epoch bumped on explicit full cache clear.
  global_gen: Cell<u64>,
  /// Monotonic per-scope mutation sequence generator.
  next_scope_seq: Cell<u64>,
  /// Per-scope mutation sequence bounded by `TABLE_LOCK_CACHE_MAX`.
  scope_gen_map: RefCell<WSieve<TableLockScopeKey, u64>>,
}

impl Default for TableLockCache {
  fn default() -> Self {
    Self {
      empty_scopes: RefCell::new(WSieve::with_const_cap::<TABLE_LOCK_CACHE_MAX>()),
      guard_mask_map: RefCell::new(WSieve::with_const_cap::<TABLE_LOCK_CACHE_MAX>()),
      org_scopes: RefCell::new(HashMap::default()),
      lease_deadline: Cell::new(None),
      pending_li: RefCell::new(Vec::new()),
      next_req_id: Cell::new(0),
      global_gen: Cell::new(0),
      next_scope_seq: Cell::new(0),
      scope_gen_map: RefCell::new(WSieve::with_const_cap::<TABLE_LOCK_CACHE_MAX>()),
    }
  }
}

impl TableLockCache {
  #[inline]
  fn track_org_scope(&self, key: TableLockScopeKey) {
    self
      .org_scopes
      .borrow_mut()
      .entry(key.org_id)
      .or_default()
      .insert(key);
  }

  fn maybe_untrack_org_scope(&self, key: TableLockScopeKey) {
    if self.empty_scopes.borrow().contains(&key)
      || self.guard_mask_map.borrow().contains(&key)
      || self.scope_gen_map.borrow().contains(&key)
    {
      return;
    }
    let mut org_map = self.org_scopes.borrow_mut();
    if let Some(set) = org_map.get_mut(&key.org_id) {
      set.remove(&key);
      if set.is_empty() {
        org_map.remove(&key.org_id);
      }
    }
  }

  /// Records the monotonic TTL remaining on the node lease backing the lock snapshot.
  pub(super) fn set_lease_ttl(&self, ttl: Option<Duration>) {
    let deadline = ttl.and_then(|dur| Instant::now().checked_add(dur));
    self.lease_deadline.set(deadline);
  }

  #[inline]
  fn bump_scope(&self, key: TableLockScopeKey) -> CacheStamp {
    let scope_seq = self.next_scope_seq.get().wrapping_add(1);
    self.next_scope_seq.set(scope_seq);
    let mut evicted = None;
    let inserted = self
      .scope_gen_map
      .borrow_mut()
      .insert_on_evict(key, scope_seq, 0, |ev_key, _, _| {
        evicted = Some(ev_key);
      })
      .is_ok();
    if let Some(ev_key) = evicted {
      self.maybe_untrack_org_scope(ev_key);
    }
    if inserted {
      self.track_org_scope(key);
    }
    CacheStamp {
      global_gen: self.global_gen.get(),
      scope_seq,
    }
  }

  /// Drops the lease validity window and clears cached lock state.
  pub(super) fn expire_lease(&self) {
    self.lease_deadline.set(None);
    self.clear();
  }

  /// Whether the node lease backing CDC lock observations is currently live.
  pub(super) fn lease_live(&self) -> bool {
    self
      .lease_deadline
      .get()
      .is_some_and(|deadline| Instant::now() < deadline)
  }

  pub(super) fn contains_empty(&self, key: TableLockScopeKey) -> bool {
    self.empty_scopes.borrow().contains(&key)
  }

  pub(super) fn insert_empty(&self, key: TableLockScopeKey) {
    self.bump_scope(key);
    let _ = self.guard_mask_map.borrow_mut().remove(&key);
    let mut evicted = None;
    let inserted = self
      .empty_scopes
      .borrow_mut()
      .insert_on_evict(key, (), 0, |ev_key, _, _| {
        evicted = Some(ev_key);
      })
      .is_ok();
    if let Some(ev_key) = evicted {
      self.maybe_untrack_org_scope(ev_key);
    }
    if inserted {
      self.track_org_scope(key);
    }
  }

  /// Records the exact active mode mask observed for `key`.
  pub(super) fn insert_mask(&self, key: TableLockScopeKey, mask: u16) {
    if mask == 0 {
      self.insert_empty(key);
      return;
    }
    self.bump_scope(key);
    let _ = self.empty_scopes.borrow_mut().remove(&key);
    let mut evicted = None;
    let inserted = self
      .guard_mask_map
      .borrow_mut()
      .insert_on_evict(key, mask, 0, |ev_key, _, _| {
        evicted = Some(ev_key);
      })
      .is_ok();
    if let Some(ev_key) = evicted {
      self.maybe_untrack_org_scope(ev_key);
    }
    if inserted {
      self.track_org_scope(key);
    }
  }

  /// Whether `key` is warm in the local snapshot and has no mode conflicting with `mode`.
  pub(super) fn is_mode_clear(&self, key: TableLockScopeKey, mode: u8) -> bool {
    if let Some(mask) = self.guard_mask_map.borrow_mut().get(&key).copied() {
      return mask & conflict_mode_mask(mode) == 0;
    }
    self.empty_scopes.borrow_mut().get(&key).is_some()
  }

  pub(super) fn remove(&self, key: TableLockScopeKey) {
    let _ = self.remove_stamped(key);
  }

  /// Removes `key` and returns the post-removal cache stamp.
  pub(super) fn remove_stamped(&self, key: TableLockScopeKey) -> CacheStamp {
    let _ = self.empty_scopes.borrow_mut().remove(&key);
    let _ = self.guard_mask_map.borrow_mut().remove(&key);
    self.bump_scope(key)
  }

  /// Restores the known post-commit mask for `key` if no concurrent mutation
  /// modified or invalidated `key` (or cleared the cache) since `expected`.
  pub(super) fn restore_if_unchanged(
    &self,
    key: TableLockScopeKey,
    expected: CacheStamp,
    mask: u16,
  ) {
    let unchanged = self.global_gen.get() == expected.global_gen
      && self.scope_gen_map.borrow().peek(&key).copied() == Some(expected.scope_seq);
    if unchanged {
      self.insert_mask(key, mask);
    }
  }

  /// Drops every cached table-lock scope belonging to `org_id` in O(k).
  pub(super) fn remove_org(&self, org_id: u64) {
    let Some(keys) = self.org_scopes.borrow_mut().remove(&org_id) else {
      return;
    };
    let mut empty = self.empty_scopes.borrow_mut();
    let mut guards = self.guard_mask_map.borrow_mut();
    let mut gens = self.scope_gen_map.borrow_mut();
    for key in keys {
      let _ = empty.remove(&key);
      let _ = guards.remove(&key);
      let _ = gens.remove(&key);
    }
  }

  pub(super) fn clear(&self) {
    self.global_gen.set(self.global_gen.get().wrapping_add(1));
    self.empty_scopes.borrow_mut().clear();
    self.guard_mask_map.borrow_mut().clear();
    self.scope_gen_map.borrow_mut().clear();
    self.org_scopes.borrow_mut().clear();
  }

  pub(super) fn has_pending_scope(&self, scope: TableLockScope) -> bool {
    self
      .pending_li
      .borrow()
      .iter()
      .any(|pending| !pending.active && pending.scope == scope)
  }

  pub(super) fn next_req_id(&self) -> u64 {
    let req_id = self.next_req_id.get();
    self.next_req_id.set(req_id.wrapping_add(1));
    req_id
  }

  pub(super) fn push_pending(&self, pending: TableLockPending) {
    self.pending_li.borrow_mut().push(pending);
  }

  pub(super) fn remove_pending(&self, req_id: u64) {
    self
      .pending_li
      .borrow_mut()
      .retain(|pending| pending.req_id != req_id);
  }

  pub(super) fn abandon_pending(&self, req_id: u64) {
    let mut pending_li = self.pending_li.borrow_mut();
    if let Some(pending) = pending_li
      .iter_mut()
      .find(|pending| pending.req_id == req_id)
    {
      pending.active = false;
    }
  }

  pub(super) fn pending_snapshot(&self) -> Vec<TableLockPending> {
    self
      .pending_li
      .borrow()
      .iter()
      .filter(|pending| !pending.active)
      .copied()
      .collect()
  }

  pub(super) fn pending_scope_snapshot(&self, scope: TableLockScope) -> Vec<TableLockPending> {
    self
      .pending_li
      .borrow()
      .iter()
      .filter(|pending| !pending.active && pending.scope == scope)
      .copied()
      .collect()
  }
}

/// Cache key for one scope under the catalog's own instance cache.
pub(super) fn table_lock_scope_key(scope: TableLockScope) -> TableLockScopeKey {
  TableLockScopeKey {
    org_id: scope.org_id,
    db_id: scope.db_id,
    table_id: scope.table_id,
  }
}

/// Decoded guard row: CAS version and active mode mask.
pub(super) type GuardState = (u64, u16);

/// Decodes one stored guard value.
///
/// `None` means no guard row exists; any present value must use the current
/// fixed width, so an old or malformed guard is rejected as corrupt data.
pub(super) fn decode_guard(current: Option<&[u8]>) -> Result<Option<GuardState>> {
  let Some(raw) = current else {
    return Ok(None);
  };
  if raw.len() != TABLE_LOCK_GUARD_LEN {
    return Err(Error::CorruptValue);
  }
  let mut version = [0_u8; 8];
  version.copy_from_slice(&raw[..8]);
  let mask = u16::from_be_bytes([raw[8], raw[9]]);
  let valid_mask = (1_u16 << TABLE_LOCK_MODE_CNT) - 1;
  if mask & !valid_mask != 0 {
    return Err(Error::CorruptValue);
  }
  Ok(Some((u64::from_be_bytes(version), mask)))
}

/// Decodes only the active mode mask from one raw table-lock guard payload.
///
/// Returns `None` for malformed payloads so CDC consumers fall back to the store.
#[must_use]
pub fn decode_table_lock_guard_mask(raw: &[u8]) -> Option<u16> {
  decode_guard(Some(raw)).ok().flatten().map(|(_, mask)| mask)
}

/// Mode-mask bits that conflict with `mode`.
pub(super) fn conflict_mode_mask(mode: u8) -> u16 {
  let mut mask = 0_u16;
  for other in 0_u8..TABLE_LOCK_MODE_CNT {
    if table_lock_mode_conflict(other, mode) {
      mask |= 1_u16 << other;
    }
  }
  mask
}
