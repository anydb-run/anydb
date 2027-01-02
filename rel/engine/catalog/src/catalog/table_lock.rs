//! Durable cross-core table locks.
//!
//! Holder rows and one CAS guard row per relation live beside advisory leases
//! in `SYS_ADVISORY_LOCK`, so a release delete reaches every waiting core
//! through the existing advisory invalidation wakeup. The guard row carries the
//! active mode mask so point conflict checks avoid a holder prefix scan unless
//! a potentially conflicting mode is present. Every durable transition reads
//! the holder set and the guard at one `start_ts` and writes both, so the
//! store's optimistic conflict detection serializes concurrent acquisitions and
//! releases instead of relying on any process-global lock.
//!
//! Autocommit statements whose modes are mutually compatible at the weak end
//! of the matrix (ACCESS SHARE, ROW SHARE, ROW EXCLUSIVE) do not write durable
//! holder rows. Every holder row carries an acquisition generation that the
//! owning statement can assert before it commits.

use std::time::Duration;

use anydb_base::{LeaseOwnerId, TimeoutBudget, now_ms, tso_physical_ms};
use anydb_spi_kv::WriteCond;
use hio_exec::{cold_pin, maybe_yield};

pub(super) use super::table_lock_cache::TableLockCache;
use super::{
  table_lock_cache::{
    GuardState, ROW_EXCLUSIVE_MODE, TABLE_LOCK_GUARD_LEN, TableLockPending, decode_guard,
    table_lock_scope_key,
  },
  *,
};
use crate::{
  lease::LeaseOwnerKind,
  table_lock::{
    TABLE_LOCK_MODE_CNT, TableLockAcquire, TableLockHolder, TableLockHolderId, TableLockScope,
    table_lock_mode_conflict,
  },
};

/// Decoded and key-verified durable table-lock holder record.
struct CheckedTableLockHolder {
  owner_id: LeaseOwnerId,
  owner_kind: LeaseOwnerKind,
  holder_id: u64,
  mode: u8,
  epoch: u64,
}

/// Decodes one holder row and verifies that key components match the value.
fn decode_checked_holder(key: &[u8], raw: &[u8]) -> Result<CheckedTableLockHolder> {
  let Some((_, _, _, row_owner, row_holder, row_mode, row_epoch)) =
    parse_table_lock_holder_key(key)
  else {
    return Err(Error::CorruptKey);
  };
  let row = TableLockHolder::decode(raw)?;
  if row.owner_id != row_owner || row.mode != row_mode || row.epoch != row_epoch {
    return Err(Error::CorruptValue);
  }
  Ok(CheckedTableLockHolder {
    owner_id: row.owner_id,
    owner_kind: row.owner_kind,
    holder_id: row_holder,
    mode: row.mode,
    epoch: row.epoch,
  })
}

/// Marks an in-progress table-lock application abandoned when its future is
/// dropped before confirmation or explicit cleanup handoff.
struct TableLockPendingGuard<'a, B: KvStore> {
  /// Catalog owning the pending queue.
  catalog: &'a Catalog<B>,
  /// Request identity to hand to the cleanup queue on drop.
  req_id: u64,
}

impl<'a, B: KvStore> TableLockPendingGuard<'a, B> {
  fn new(catalog: &'a Catalog<B>, req_id: u64) -> Self {
    Self { catalog, req_id }
  }
}

impl<B: KvStore> Drop for TableLockPendingGuard<'_, B> {
  fn drop(&mut self) {
    self.catalog.table_lock_empty.abandon_pending(self.req_id);
  }
}

/// Encodes one guard value with the given active mode mask.
fn encode_guard(current: Option<GuardState>, mask: u16) -> [u8; TABLE_LOCK_GUARD_LEN] {
  let mut out = [0_u8; TABLE_LOCK_GUARD_LEN];
  let version = current.map_or(0, |(version, _)| version).saturating_add(1);
  out[..8].copy_from_slice(&version.to_be_bytes());
  out[8..10].copy_from_slice(&mask.to_be_bytes());
  out
}

/// Encodes one mutation that writes the guard row with the proper precondition.
fn guard_put(key: &[u8], current: Option<GuardState>, mask: u16) -> CatalogMutation {
  let cond = if current.is_some() {
    WriteCond::IfPresent
  } else {
    WriteCond::IfAbsent
  };
  CatalogMutation::put(key, &encode_guard(current, mask)).with_cond(cond)
}

impl<B: KvStore> Catalog<B> {
  /// Drops the cached table-lock state for one relation scope.
  pub fn invalidate_table_lock_empty(&self, scope: TableLockScope) {
    self.table_lock_empty.remove(table_lock_scope_key(scope));
  }

  /// Drops every cached table-lock scope entry owned by `org_id`.
  pub fn invalidate_table_lock_org(&self, org_id: u64) {
    self.table_lock_empty.remove_org(org_id);
  }

  /// Drops every cached table-lock scope entry in this catalog instance.
  pub fn clear_table_lock_empty(&self) {
    self.table_lock_empty.clear();
  }

  /// Updates the node lease window backing the zero-RPC table-lock snapshot.
  pub fn set_table_lock_snapshot_lease(&self, expire_ts_ms: u64, tso_wall_offset_ms: i64) {
    let tso_now_ms = i128::from(now_ms()).saturating_add(i128::from(tso_wall_offset_ms));
    let ttl = u64::try_from(i128::from(expire_ts_ms).saturating_sub(tso_now_ms))
      .ok()
      .filter(|&ms| ms > 0)
      .map(Duration::from_millis);
    self.table_lock_empty.set_lease_ttl(ttl);
  }

  /// Expires the zero-RPC table-lock snapshot and clears cached scope entries.
  pub fn expire_table_lock_snapshot(&self) {
    self.table_lock_empty.expire_lease();
  }

  /// Applies one CDC-delivered table-lock update to the local snapshot.
  ///
  /// `Some(0)` marks the scope empty, `Some(mask)` installs the guard's active
  /// mode mask, and `None` invalidates the scope so the next check verifies
  /// against the store.
  pub fn apply_table_lock_cdc(&self, scope: TableLockScope, guard_mask: Option<u16>) {
    let key = table_lock_scope_key(scope);
    match guard_mask {
      Some(mask) => self.table_lock_empty.insert_mask(key, mask),
      None => self.table_lock_empty.remove(key),
    }
  }

  /// Whether the compute node behind `owner_id` no longer holds a live lease.
  ///
  /// A missing node lease means the node shut down and published its lease
  /// deletion, so its remaining table locks are reclaimable; only an opaque
  /// holder without a node lease stays live.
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
      return Ok(true);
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
    if mode >= TABLE_LOCK_MODE_CNT {
      return Err(Error::CorruptValue);
    }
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
    let end = prefix_end(&prefix).ok_or(Error::CorruptKey)?;
    self.drain_table_lock_pending_scope(scope, budget).await?;
    let mut cas_attempt = 0_u32;
    loop {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let start_ts = hlc_to_tso_u64(txn.start_ts())?;
      let now_ms = tso_physical_ms(start_ts);
      let guard_raw = txn.get(&guard_key, deadline).await?;
      let guard = decode_guard(guard_raw.as_deref())?;
      let pair_li = scan_txn_pairs(&txn, &prefix, &end, budget).await?;
      let mut own_mask = 0_u8;
      let mut own_epoch = None;
      let mut conflict = false;
      let mut stale_key_li = Vec::new();
      for (key, raw) in &pair_li {
        let row = decode_checked_holder(key, raw)?;
        if row.owner_id == owner_id && row.holder_id == holder_id {
          own_mask |= 1_u8 << row.mode;
          if row.mode == mode {
            own_epoch = Some(row.epoch);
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
        mutation_li.push(CatalogMutation::delete(key).with_cond(WriteCond::IfPresent));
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
        mutation_li
          .push(CatalogMutation::put(&next_key, &next.encode()).with_cond(WriteCond::IfAbsent));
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
      match self.commit_txn(txn, mutation_li, budget).await {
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
          maybe_yield().await;
        }
        Err(err) => {
          return match cold_pin(|| self.reconcile_table_lock_pending(pending, budget)).await {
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
  #[inline(never)]
  async fn confirm_table_lock_pending(
    &self,
    pending: TableLockPending,
    budget: TimeoutBudget,
  ) -> Result<TableLockAcquire> {
    let check_ms = match self.store_now_ms(budget).await {
      Ok(ms) => ms,
      Err(err) => {
        cold_pin(|| self.reconcile_table_lock_pending(pending, budget)).await?;
        return Err(err);
      }
    };
    let gone = match self
      .table_lock_owner_gone(
        pending.holder.owner_id,
        pending.owner_kind,
        check_ms,
        budget,
      )
      .await
    {
      Ok(gone) => gone,
      Err(err) => {
        cold_pin(|| self.reconcile_table_lock_pending(pending, budget)).await?;
        return Err(err);
      }
    };
    if gone {
      cold_pin(|| self.reconcile_table_lock_pending(pending, budget)).await?;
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
    let deadline = budget.effective_deadline_checked()?;
    let owner_id = holder.owner_id;
    let key = table_lock_holder_key(scope, holder, mode, epoch);
    let txn = self.begin_txn(budget).await?;
    let now_ms = txn.start_ts().physical_ms;
    let Some(raw) = txn.get(&key, deadline).await? else {
      return Ok(false);
    };
    let row = decode_checked_holder(&key, &raw)?;
    Ok(
      !self
        .table_lock_owner_gone(owner_id, row.owner_kind, now_ms, budget)
        .await?,
    )
  }

  /// Reconciles one unconfirmed application against the durable holder rows.
  ///
  /// The request only added a holder row when its mode was absent from the old
  /// mode set, so pre-existing modes of the same holder are never released.
  /// Success proves no row from this request remains; failure leaves the
  /// pending record for the cleanup queue to retry.
  #[cold]
  #[inline(never)]
  async fn reconcile_table_lock_pending(
    &self,
    pending: TableLockPending,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if pending.old_mask & (1_u8 << pending.mode) == 0 {
      cold_pin(|| {
        self.release_table_lock_inner(pending.scope, pending.holder, pending.mode, budget)
      })
      .await?;
    }
    self.table_lock_empty.remove_pending(pending.req_id);
    Ok(())
  }

  /// Retries cleanup queue entries targeting `scope` before a new transition.
  #[inline]
  async fn drain_table_lock_pending_scope(
    &self,
    scope: TableLockScope,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !self.table_lock_empty.has_pending_scope(scope) {
      return Ok(());
    }
    cold_pin(|| self.drain_table_lock_pending_scope_slow(scope, budget)).await
  }

  /// Drains pending cleanup entries for `scope` on the cold recovery path.
  #[cold]
  #[inline(never)]
  async fn drain_table_lock_pending_scope_slow(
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

  /// Whether `mode` is a weak table-lock mode (`ACCESS SHARE`, `ROW SHARE`,
  /// `ROW EXCLUSIVE`) and `scope` is warm, pending-free, and conflict-free
  /// under a live node lease.
  #[must_use]
  pub fn can_skip_durable_weak_table_lock(&self, scope: TableLockScope, mode: u8) -> bool {
    let cache_key = table_lock_scope_key(scope);
    mode <= ROW_EXCLUSIVE_MODE
      && self.table_lock_empty.lease_live()
      && !self.table_lock_empty.has_pending_scope(scope)
      && self.table_lock_empty.is_mode_clear(cache_key, mode)
  }

  /// Checks whether any live holder conflicts with `mode` without writing.
  ///
  /// When the node lease is live and the CDC-maintained snapshot already knows
  /// `scope` has no conflicting lock for a weak mode (`ACCESS SHARE`,
  /// `ROW SHARE`, `ROW EXCLUSIVE`), skips pending draining, `tso()` and
  /// `get_at`. Cold tables, active conflicts, strong modes and expired leases
  /// verify against the store.
  pub async fn check_table_lock_conflict(
    &self,
    scope: TableLockScope,
    holder: TableLockHolderId,
    mode: u8,
    budget: TimeoutBudget,
  ) -> Result<TableLockAcquire> {
    if self.can_skip_durable_weak_table_lock(scope, mode) {
      return Ok(TableLockAcquire::Acquired);
    }
    let cache_key = table_lock_scope_key(scope);
    let TableLockScope {
      org_id,
      db_id,
      table_id,
    } = scope;
    let prefix = table_lock_holder_prefix(org_id, db_id, table_id);
    let end = prefix_end(&prefix).ok_or(Error::CorruptKey)?;
    let guard_key = table_lock_guard_key(org_id, db_id, table_id);
    self.drain_table_lock_pending_scope(scope, budget).await?;
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let now_ms = txn.start_ts().physical_ms;
    let guard_raw = txn.get(&guard_key, deadline).await?;
    let guard = decode_guard(guard_raw.as_deref())?;
    if let Some((_, mask)) = guard {
      self.table_lock_empty.insert_mask(cache_key, mask);
      if mask & table_lock_cache::conflict_mode_mask(mode) == 0 {
        return Ok(TableLockAcquire::Acquired);
      }
    } else if self.table_lock_empty.contains_empty(cache_key) {
      return Ok(TableLockAcquire::Acquired);
    }
    let pair_li = scan_txn_pairs(&txn, &prefix, &end, budget).await?;
    for (key, raw) in &pair_li {
      let existing = decode_checked_holder(key, raw)?;
      if existing.owner_id == holder.owner_id && existing.holder_id == holder.holder_id {
        continue;
      }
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
      self.table_lock_empty.insert_empty(cache_key);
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
    self.drain_table_lock_pending_scope(scope, budget).await?;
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
    if mode >= TABLE_LOCK_MODE_CNT {
      return Err(Error::CorruptValue);
    }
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
    let end = prefix_end(&prefix).ok_or(Error::CorruptKey)?;
    let mut cas_attempt = 0_u32;
    loop {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let guard_raw = txn.get(&guard_key, deadline).await?;
      let guard = decode_guard(guard_raw.as_deref())?;
      let pair_li = scan_txn_pairs(&txn, &prefix, &end, budget).await?;
      let mut target_key = None;
      let mut other_exists = false;
      let mut mode_mask = 0_u16;
      for (key, raw) in &pair_li {
        let checked = decode_checked_holder(key, raw)?;
        if checked.owner_id == owner_id && checked.holder_id == holder_id && checked.mode == mode {
          target_key = Some(key.clone());
          continue;
        }
        other_exists = true;
        mode_mask |= 1_u16 << checked.mode;
      }
      let cache_key = table_lock_scope_key(scope);
      let Some(holder_key) = target_key else {
        if let Some((_, mask)) = guard {
          self.table_lock_empty.insert_mask(cache_key, mask);
        } else if !other_exists {
          self.table_lock_empty.insert_empty(cache_key);
        }
        return Ok(false);
      };
      let mut mutation_li = Vec::with_capacity(2);
      mutation_li.push(CatalogMutation::delete(&holder_key).with_cond(WriteCond::IfPresent));
      if other_exists {
        mutation_li.push(guard_put(&guard_key, guard, mode_mask));
      } else if guard.is_some() {
        mutation_li.push(CatalogMutation::delete(&guard_key).with_cond(WriteCond::IfPresent));
      }
      // Evict cached scope state before committing so concurrent local checks re-verify,
      // then restore the exact post-commit mask once commit succeeds (for non-CDC deployments).
      let cache_gen = self.table_lock_empty.remove_stamped(cache_key);
      match self.commit_txn(txn, mutation_li, budget).await {
        Ok(_) => {
          let committed_mask = if other_exists { mode_mask } else { 0 };
          self
            .table_lock_empty
            .restore_if_unchanged(cache_key, cache_gen, committed_mask);
          return Ok(true);
        }
        Err(Error::Kv(err)) if is_cas_conflict(&err) && cas_attempt < UPDATE_CONFLICT_RETRY_MAX => {
          cas_attempt = cas_attempt.saturating_add(1);
          maybe_yield().await;
        }
        Err(err) => return Err(err),
      }
    }
  }
}
