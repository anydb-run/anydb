//! Durable cross-core table locks.
//!
//! Holder rows and one CAS guard row per relation live beside advisory leases
//! in `SYS_ADVISORY_LOCK`, so a release delete reaches every waiting core
//! through the existing advisory invalidation wakeup. The guard row carries the
//! active mode mask so point conflict checks avoid a holder prefix scan unless
//! a potentially conflicting mode is present. Every durable transition reads
//! the holder set and the guard at one `start_ts` and writes both, so TiKV
//! optimistic conflict detection serializes concurrent acquisitions and
//! releases instead of relying on any process-global lock.
//!
//! Autocommit statements whose modes are mutually compatible at the weak end
//! of the matrix (ACCESS SHARE, ROW SHARE, ROW EXCLUSIVE) do not write durable
//! holder rows. Every holder row carries an acquisition generation that the
//! owning statement can assert before it commits.

use std::cell::{Cell, RefCell};

use anydb_base::{LeaseOwnerId, TimeoutBudget, tso_physical_ms};
use ihash::HashSet;

use super::*;
use crate::table_lock::{
  TableLockAcquire, TableLockHolder, TableLockHolderId, TableLockScope, table_lock_mode_conflict,
};

/// Encoded width of one table-lock guard row: version plus active mode mask.
const TABLE_LOCK_GUARD_LEN: usize = 10;
/// Upper bound on per-core verified-empty table-lock scope entries.
const TABLE_LOCK_EMPTY_CACHE_MAX: usize = 4_096;
/// Identity of one table-lock scope within one catalog instance.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct TableLockScopeKey {
  org_id: u64,
  db_id: u64,
  table_id: u64,
}

/// Identity of one table-lock application awaiting durable confirmation.
#[derive(Clone, Copy, PartialEq, Eq)]
struct TableLockPending {
  /// Monotonic request identity inside one catalog instance.
  req_id: u64,
  /// Relation scope of the lock.
  scope: TableLockScope,
  /// Session and owner requesting the mode.
  holder: TableLockHolderId,
  /// Explicit tag describing whether `holder.owner_id` embeds a node id.
  owner_kind: LeaseOwnerKind,
  /// Requested mode rank.
  mode: u8,
  /// Modes this holder already owned before the request.
  old_mask: u8,
  /// Whether the owning acquisition call is still in progress.
  active: bool,
}

/// Per-catalog table-lock cache and pending-application cleanup queue.
#[derive(Default)]
pub(super) struct TableLockCache {
  /// Scopes verified to have neither guard nor holder rows.
  scopes: RefCell<HashSet<TableLockScopeKey>>,
  /// Unconfirmed applications that must be reconciled against storage.
  pending_li: RefCell<Vec<TableLockPending>>,
  /// Next pending request identity.
  next_req_id: Cell<u64>,
}

/// Historical field type name used by the catalog owner.
pub(super) type TableLockEmptyCache = TableLockCache;

impl TableLockCache {
  fn contains(&self, key: TableLockScopeKey) -> bool {
    self.scopes.borrow().contains(&key)
  }

  fn insert(&self, key: TableLockScopeKey) {
    let mut scopes = self.scopes.borrow_mut();
    if scopes.len() >= TABLE_LOCK_EMPTY_CACHE_MAX {
      scopes.clear();
    }
    scopes.insert(key);
  }

  fn remove(&self, key: TableLockScopeKey) {
    self.scopes.borrow_mut().remove(&key);
  }

  fn clear(&self) {
    self.scopes.borrow_mut().clear();
  }

  fn next_req_id(&self) -> u64 {
    let req_id = self.next_req_id.get();
    self.next_req_id.set(req_id.wrapping_add(1));
    req_id
  }

  fn push_pending(&self, pending: TableLockPending) {
    self.pending_li.borrow_mut().push(pending);
  }

  fn remove_pending(&self, req_id: u64) {
    self
      .pending_li
      .borrow_mut()
      .retain(|pending| pending.req_id != req_id);
  }

  fn abandon_pending(&self, req_id: u64) {
    let mut pending_li = self.pending_li.borrow_mut();
    if let Some(pending) = pending_li
      .iter_mut()
      .find(|pending| pending.req_id == req_id)
    {
      pending.active = false;
    }
  }

  fn pending_snapshot(&self) -> Vec<TableLockPending> {
    self
      .pending_li
      .borrow()
      .iter()
      .filter(|pending| !pending.active)
      .copied()
      .collect()
  }

  fn pending_scope_snapshot(&self, scope: TableLockScope) -> Vec<TableLockPending> {
    self
      .pending_li
      .borrow()
      .iter()
      .filter(|pending| !pending.active && pending.scope == scope)
      .copied()
      .collect()
  }
}

/// Marks an in-progress table-lock application abandoned when its future is
/// dropped before confirmation or explicit cleanup handoff.
struct TableLockPendingGuard<'a, B: KvClient> {
  /// Catalog owning the pending queue.
  catalog: &'a Catalog<B>,
  /// Request identity to hand to the cleanup queue on drop.
  req_id: u64,
}

impl<'a, B: KvClient> TableLockPendingGuard<'a, B> {
  fn new(catalog: &'a Catalog<B>, req_id: u64) -> Self {
    Self { catalog, req_id }
  }
}

impl<B: KvClient> Drop for TableLockPendingGuard<'_, B> {
  fn drop(&mut self) {
    self.catalog.table_lock_empty.abandon_pending(self.req_id);
  }
}

/// Cache key for one scope under the catalog's own instance cache.
fn table_lock_scope_key(scope: TableLockScope) -> TableLockScopeKey {
  TableLockScopeKey {
    org_id: scope.org_id,
    db_id: scope.db_id,
    table_id: scope.table_id,
  }
}

/// Whether `key` was previously verified to have neither guard nor holders.
fn table_lock_empty_cached<B: KvClient>(catalog: &Catalog<B>, key: TableLockScopeKey) -> bool {
  catalog.table_lock_empty.contains(key)
}

/// Records that `key` was scanned with no guard and no holder rows.
fn table_lock_cache_empty<B: KvClient>(catalog: &Catalog<B>, key: TableLockScopeKey) {
  catalog.table_lock_empty.insert(key);
}

/// Decoded guard row: CAS version and active mode mask.
type GuardState = (u64, u16);

/// Decodes one stored guard value.
///
/// `None` means no guard row exists; any present value must use the current
/// fixed width, so an old or malformed guard is rejected as corrupt data.
fn decode_guard(current: Option<&[u8]>) -> Result<Option<GuardState>> {
  let Some(raw) = current else {
    return Ok(None);
  };
  if raw.len() != TABLE_LOCK_GUARD_LEN {
    return Err(Error::CorruptValue);
  }
  let mut version = [0_u8; 8];
  version.copy_from_slice(&raw[..8]);
  Ok(Some((
    u64::from_be_bytes(version),
    u16::from_be_bytes([raw[8], raw[9]]),
  )))
}

/// Encodes one guard value with the given active mode mask.
fn encode_guard(current: Option<GuardState>, mask: u16) -> [u8; TABLE_LOCK_GUARD_LEN] {
  let mut out = [0_u8; TABLE_LOCK_GUARD_LEN];
  let version = current.map_or(0, |(version, _)| version).saturating_add(1);
  out[..8].copy_from_slice(&version.to_be_bytes());
  out[8..10].copy_from_slice(&mask.to_be_bytes());
  out
}

/// Encodes one mutation that writes the guard row with the proper assertion.
fn guard_put(key: &[u8], current: Option<GuardState>, mask: u16) -> MutationEntry {
  let assertion = if current.is_some() {
    Assertion::Exist
  } else {
    Assertion::NotExist
  };
  MutationEntry::put(key, &encode_guard(current, mask)).with_assertion(assertion)
}

/// Mode-mask bits that conflict with `mode`.
fn conflict_mode_mask(mode: u8) -> u16 {
  let mut mask = 0_u16;
  for other in 0_u8..8 {
    if table_lock_mode_conflict(other, mode) {
      mask |= 1_u16 << other;
    }
  }
  mask
}

impl<B: KvClient> Catalog<B> {
  /// Drops the verified-empty table-lock cache entry for one relation scope.
  pub fn invalidate_table_lock_empty(&self, scope: TableLockScope) {
    self
      .table_lock_empty
      .remove(table_lock_scope_key(scope));
  }

  /// Drops every verified-empty table-lock cache entry in this catalog instance.
  pub fn clear_table_lock_empty(&self) {
    self.table_lock_empty.clear();
  }

  /// Whether the compute node behind `owner_id` no longer holds a live lease.
  ///
  /// A missing node lease is treated as live, matching the advisory conflict
  /// path: only an explicitly expired heartbeat lets a holder be reclaimed.
  async fn table_lock_owner_gone(
    &self,
    owner_id: LeaseOwnerId,
    owner_kind: LeaseOwnerKind,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let node_id = match owner_kind {
      LeaseOwnerKind::Opaque => return Ok(false),
      LeaseOwnerKind::Node => match decode_node_owner(owner_id) {
        Some(node_id) => node_id,
        None => return Ok(false),
      },
    };
    let Some(lease) = self.get_node_lease(node_id.get(), budget).await? else {
      return Ok(false);
    };
    Ok(!lease.is_live(now_ms) || lease.node_id != node_id)
  }

  /// Attempts to hold `mode` on one relation for `holder_id`.
  ///
  /// Each mode is one holder row, so a session accumulates the set of modes it
  /// acquired. Re-entering an already held mode is a no-op; any other mode adds
  /// its row and guard bit without removing the holder's existing modes.
  /// Conflicting holders whose node lease expired are reclaimed in the same
  /// transition. Concurrent transitions retry against the guard row until the
  /// budget expires.
  pub async fn acquire_table_lock(
    &self,
    scope: TableLockScope,
    holder: TableLockHolderId,
    mode: u8,
    budget: TimeoutBudget,
  ) -> Result<TableLockAcquire> {
    self
      .acquire_table_lock_with_owner_kind(scope, holder, LeaseOwnerKind::Opaque, mode, budget)
      .await
  }

  /// Attempts to hold `mode` on one relation with an explicit owner encoding tag.
  pub async fn acquire_table_lock_with_owner_kind(
    &self,
    scope: TableLockScope,
    holder: TableLockHolderId,
    owner_kind: LeaseOwnerKind,
    mode: u8,
    budget: TimeoutBudget,
  ) -> Result<TableLockAcquire> {
    let (outcome, _) = self
      .acquire_table_lock_grant_with_owner_kind(scope, holder, owner_kind, mode, budget)
      .await?;
    Ok(outcome)
  }

  /// Acquires one durable table lock and returns its acquisition generation.
  ///
  /// A fresh acquisition uses its commit attempt timestamp as the generation,
  /// so a re-acquisition by the same owner and session never reuses the prior
  /// holder row key. A conflict returns epoch `0`.
  pub async fn acquire_table_lock_grant(
    &self,
    scope: TableLockScope,
    holder: TableLockHolderId,
    mode: u8,
    budget: TimeoutBudget,
  ) -> Result<(TableLockAcquire, u64)> {
    self
      .acquire_table_lock_grant_with_owner_kind(scope, holder, LeaseOwnerKind::Opaque, mode, budget)
      .await
  }

  /// Acquires one durable table lock with an explicit owner encoding tag and
  /// returns its acquisition generation.
  pub async fn acquire_table_lock_grant_with_owner_kind(
    &self,
    scope: TableLockScope,
    holder: TableLockHolderId,
    owner_kind: LeaseOwnerKind,
    mode: u8,
    budget: TimeoutBudget,
  ) -> Result<(TableLockAcquire, u64)> {
    let TableLockScope {
      org_id,
      db_id,
      table_id,
    } = scope;
    let TableLockHolderId {
      holder_id,
      owner_id,
    } = holder;
    let guard_key = table_lock_guard_key(org_id, db_id, table_id);
    let prefix = table_lock_holder_prefix(org_id, db_id, table_id);
    let end = strinc(&prefix).ok_or(Error::CorruptKey)?;
    self
      .drain_table_lock_pending_scope(scope, budget)
      .await?;
    let mut cas_attempt = 0_u32;
    loop {
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Kv(KvError::Base(AnydbBaseError::Timeout(kind))));
      }
      let start_ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(start_ts);
      let guard_raw = self.get_at(&guard_key, start_ts, budget).await?;
      let guard = decode_guard(guard_raw.as_deref())?;
      let pair_li = self.scan_at(&prefix, &end, start_ts, budget).await?;
      let mut own_mask = 0_u8;
      let mut own_epoch = None;
      let mut conflict = false;
      let mut stale_key_li = Vec::new();
      for (key, raw) in &pair_li {
        let Some((_, _, _, row_owner, row_holder, row_mode, row_epoch)) =
          parse_table_lock_holder_key(key)
        else {
          continue;
        };
        let Ok(row) = TableLockHolder::decode(raw) else {
          continue;
        };
        if row.owner_id != row_owner || row.mode != row_mode || row.epoch != row_epoch {
          continue;
        }
        if row_owner == owner_id && row_holder == holder_id {
          own_mask |= 1_u8 << row_mode;
          if row_mode == mode {
            own_epoch = Some(row_epoch);
          }
          continue;
        }
        if table_lock_mode_conflict(row.mode, mode) {
          if self
            .table_lock_owner_gone(row.owner_id, row.owner_kind, now_ms, budget)
            .await?
          {
            stale_key_li.push(key.clone());
          } else {
            conflict = true;
            break;
          }
        }
      }
      if conflict {
        return Ok((TableLockAcquire::Conflict, 0));
      }
      let already_owned = own_mask & (1_u8 << mode) != 0;
      if already_owned && stale_key_li.is_empty() {
        let epoch = own_epoch.ok_or(Error::CorruptValue)?;
        return Ok((TableLockAcquire::Acquired, epoch));
      }
      let next_epoch = if already_owned {
        own_epoch.ok_or(Error::CorruptValue)?
      } else {
        start_ts
      };
      let next_key = table_lock_holder_key(scope, holder, mode, next_epoch);
      let next = TableLockHolder {
        owner_id,
        owner_kind,
        mode,
        epoch: next_epoch,
      };
      let mut mutation_li = Vec::with_capacity(2_usize.saturating_add(stale_key_li.len()));
      for key in &stale_key_li {
        mutation_li.push(MutationEntry::delete(key).with_assertion(Assertion::Exist));
      }
      let mut mode_mask = 0_u16;
      for (key, _) in &pair_li {
        if stale_key_li.contains(key) {
          continue;
        }
        if let Some((_, _, _, _, _, row_mode, _)) = parse_table_lock_holder_key(key) {
          mode_mask |= 1_u16 << row_mode;
        }
      }
      mode_mask |= 1_u16 << mode;
      if !already_owned {
        mutation_li.push(
          MutationEntry::put(&next_key, &next.encode()).with_assertion(Assertion::NotExist),
        );
      }
      mutation_li.push(guard_put(&guard_key, guard, mode_mask));
      // Evict any cached empty-scope entry before writing so local read-only
      // conflict checks observe this lock even before CDC delivers updates.
      self.table_lock_empty.remove(table_lock_scope_key(scope));
      let pending = TableLockPending {
        req_id: self.table_lock_empty.next_req_id(),
        scope,
        holder,
        owner_kind,
        mode,
        old_mask: own_mask,
        active: true,
      };
      self.table_lock_empty.push_pending(pending);
      let pending_guard = TableLockPendingGuard::new(self, pending.req_id);
      match self
        .mutate_at(start_ts, mutation_li, &guard_key, budget)
        .await
      {
        Ok(_) => {
          return match self.confirm_table_lock_pending(pending, budget).await? {
            TableLockAcquire::Acquired => Ok((TableLockAcquire::Acquired, next_epoch)),
            TableLockAcquire::Conflict => Ok((TableLockAcquire::Conflict, 0)),
          };
        }
        Err(Error::Kv(err)) if is_cas_conflict(&err) && cas_attempt < UPDATE_CONFLICT_RETRY_MAX => {
          self.table_lock_empty.remove_pending(pending.req_id);
          drop(pending_guard);
          cas_attempt = cas_attempt.saturating_add(1);
          hio::maybe_yield().await;
        }
        Err(err) => {
          return match self.reconcile_table_lock_pending(pending, budget).await {
            Ok(()) => Err(err),
            Err(cleanup_err) => Err(cleanup_err),
          };
        }
      }
    }
  }

  /// Confirms one committed application while the owning node lease is live.
  ///
  /// A recheck failure or an expired node lease reconciles the same pending
  /// record against storage, releasing only a mode this request added.
  async fn confirm_table_lock_pending(
    &self,
    pending: TableLockPending,
    budget: TimeoutBudget,
  ) -> Result<TableLockAcquire> {
    let check_ts = match self.backend.tso().await {
      Ok(ts) => ts,
      Err(err) => {
        self.reconcile_table_lock_pending(pending, budget).await?;
        return Err(Error::Kv(err));
      }
    };
    let gone = match self
      .table_lock_owner_gone(
        pending.holder.owner_id,
        pending.owner_kind,
        tso_physical_ms(check_ts),
        budget,
      )
      .await
    {
      Ok(gone) => gone,
      Err(err) => {
        self.reconcile_table_lock_pending(pending, budget).await?;
        return Err(err);
      }
    };
    if gone {
      self.reconcile_table_lock_pending(pending, budget).await?;
      return Ok(TableLockAcquire::Conflict);
    }
    self.table_lock_empty.remove_pending(pending.req_id);
    Ok(TableLockAcquire::Acquired)
  }

  /// Verifies that one durable holder row still matches the acquisition
  /// generation and that its owning node lease is live.
  pub async fn verify_table_lock_grant(
    &self,
    scope: TableLockScope,
    holder: TableLockHolderId,
    mode: u8,
    epoch: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let owner_id = holder.owner_id;
    let key = table_lock_holder_key(scope, holder, mode, epoch);
    let start_ts = self.backend.tso().await?;
    let Some(raw) = self.get_at(&key, start_ts, budget).await? else {
      return Ok(false);
    };
    let Ok(row) = TableLockHolder::decode(&raw) else {
      return Ok(false);
    };
    if row.owner_id != owner_id || row.mode != mode || row.epoch != epoch {
      return Ok(false);
    }
    Ok(
      !self
        .table_lock_owner_gone(owner_id, row.owner_kind, tso_physical_ms(start_ts), budget)
        .await?,
    )
  }

  /// Reconciles one unconfirmed application against the durable holder rows.
  ///
  /// The request only added a holder row when its mode was absent from the old
  /// mode set, so pre-existing modes of the same holder are never released.
  /// Success proves no row from this request remains; failure leaves the
  /// pending record for the cleanup queue to retry.
  async fn reconcile_table_lock_pending(
    &self,
    pending: TableLockPending,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if pending.old_mask & (1_u8 << pending.mode) == 0 {
      self
        .release_table_lock_inner(
          pending.scope,
          pending.holder,
          pending.mode,
          budget,
        )
        .await?;
    }
    self.table_lock_empty.remove_pending(pending.req_id);
    Ok(())
  }

  /// Retries cleanup queue entries targeting `scope` before a new transition.
  async fn drain_table_lock_pending_scope(
    &self,
    scope: TableLockScope,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let pending_li = self.table_lock_empty.pending_scope_snapshot(scope);
    for pending in pending_li {
      self.reconcile_table_lock_pending(pending, budget).await?;
    }
    Ok(())
  }

  /// Retries every queued unconfirmed application until it is reconciled.
  ///
  /// Returns whether at least one pending record was resolved. Failed entries
  /// stay queued for the next call.
  pub async fn flush_table_lock_pending(&self, budget: TimeoutBudget) -> Result<bool> {
    let pending_li = self.table_lock_empty.pending_snapshot();
    let mut resolved = false;
    let mut first_err = None;
    for pending in pending_li {
      match self.reconcile_table_lock_pending(pending, budget).await {
        Ok(()) => resolved = true,
        Err(err) => {
          first_err.get_or_insert(err);
        }
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(resolved),
    }
  }

  /// Checks whether any live holder conflicts with `mode` without writing.
  ///
  /// Reads the guard summary with one point lookup and scans holder rows only
  /// when the summary advertises a potentially conflicting mode.
  pub async fn check_table_lock_conflict(
    &self,
    scope: TableLockScope,
    holder: TableLockHolderId,
    mode: u8,
    budget: TimeoutBudget,
  ) -> Result<TableLockAcquire> {
    let TableLockScope {
      org_id,
      db_id,
      table_id,
    } = scope;
    let prefix = table_lock_holder_prefix(org_id, db_id, table_id);
    let end = strinc(&prefix).ok_or(Error::CorruptKey)?;
    let guard_key = table_lock_guard_key(org_id, db_id, table_id);
    self
      .drain_table_lock_pending_scope(scope, budget)
      .await?;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let guard_raw = self.get_at(&guard_key, start_ts, budget).await?;
    let guard = decode_guard(guard_raw.as_deref())?;
    if let Some((_, mask)) = guard {
      if mask & conflict_mode_mask(mode) == 0 {
        return Ok(TableLockAcquire::Acquired);
      }
    } else {
      let cache_key = table_lock_scope_key(scope);
      if table_lock_empty_cached(self, cache_key) {
        return Ok(TableLockAcquire::Acquired);
      }
    }
    let pair_li = self.scan_at(&prefix, &end, start_ts, budget).await?;
    for (key, raw) in &pair_li {
      let Some((_, _, _, row_owner, row_holder, _, _)) = parse_table_lock_holder_key(key) else {
        continue;
      };
      if row_owner == holder.owner_id && row_holder == holder.holder_id {
        continue;
      }
      let Ok(existing) = TableLockHolder::decode(raw) else {
        continue;
      };
      if !table_lock_mode_conflict(existing.mode, mode) {
        continue;
      }
      if !self
        .table_lock_owner_gone(existing.owner_id, existing.owner_kind, now_ms, budget)
        .await?
      {
        return Ok(TableLockAcquire::Conflict);
      }
    }
    if guard.is_none() && pair_li.is_empty() {
      table_lock_cache_empty(self, table_lock_scope_key(scope));
    }
    Ok(TableLockAcquire::Acquired)
  }

  /// Releases one holder row and drops the table guard when it was the last.
  pub async fn release_table_lock(
    &self,
    scope: TableLockScope,
    holder: TableLockHolderId,
    mode: u8,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    self
      .drain_table_lock_pending_scope(scope, budget)
      .await?;
    self
      .release_table_lock_inner(scope, holder, mode, budget)
      .await
  }

  /// Deletes one mode row and recomputes the guard without queue draining.
  async fn release_table_lock_inner(
    &self,
    scope: TableLockScope,
    holder: TableLockHolderId,
    mode: u8,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let TableLockScope {
      org_id,
      db_id,
      table_id,
    } = scope;
    let TableLockHolderId {
      holder_id,
      owner_id,
    } = holder;
    let guard_key = table_lock_guard_key(org_id, db_id, table_id);
    let prefix = table_lock_holder_prefix(org_id, db_id, table_id);
    let end = strinc(&prefix).ok_or(Error::CorruptKey)?;
    let mut cas_attempt = 0_u32;
    loop {
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Kv(KvError::Base(AnydbBaseError::Timeout(kind))));
      }
      let start_ts = self.backend.tso().await?;
      let guard_raw = self.get_at(&guard_key, start_ts, budget).await?;
      let guard = decode_guard(guard_raw.as_deref())?;
      let pair_li = self.scan_at(&prefix, &end, start_ts, budget).await?;
      let mut target_key = None;
      let mut other_exists = false;
      let mut mode_mask = 0_u16;
      for (key, _) in &pair_li {
        let Some((_, _, _, row_owner, row_holder, row_mode, _)) =
          parse_table_lock_holder_key(key)
        else {
          continue;
        };
        if row_owner == owner_id && row_holder == holder_id && row_mode == mode {
          target_key = Some(key.clone());
          continue;
        }
        other_exists = true;
        mode_mask |= 1_u16 << row_mode;
      }
      let Some(holder_key) = target_key else {
        return Ok(false);
      };
      let mut mutation_li = Vec::with_capacity(2);
      mutation_li.push(MutationEntry::delete(&holder_key).with_assertion(Assertion::Exist));
      if other_exists {
        mutation_li.push(guard_put(&guard_key, guard, mode_mask));
      } else if guard.is_some() {
        mutation_li.push(MutationEntry::delete(&guard_key).with_assertion(Assertion::Exist));
      }
      match self
        .mutate_at(start_ts, mutation_li, &guard_key, budget)
        .await
      {
        Ok(_) => return Ok(true),
        Err(Error::Kv(err)) if is_cas_conflict(&err) && cas_attempt < UPDATE_CONFLICT_RETRY_MAX => {
          cas_attempt = cas_attempt.saturating_add(1);
          hio::maybe_yield().await;
        }
        Err(err) => return Err(err),
      }
    }
  }
}
