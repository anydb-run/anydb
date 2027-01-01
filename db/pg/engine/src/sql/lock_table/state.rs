//! Session-local table-lock state, savepoint snapshots and durable transitions.

use std::{cell::RefCell, mem, rc::Rc};

use anydb_base::{DatabaseId, LeaseOwnerId, LockStrength, LockWait, OrgId, TableId, now_instant};
use anydb_catalog::{
  Catalog, Error as CatalogError, SchemaFence, TableLockHolderId, TableLockScope,
  check_schema_fence, table_lock_holder_key,
};
use anydb_pg_parser::TableLockMode;
use anydb_pg_proto::pg_error;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::super::{diag::store_error_diag, *};
use crate::engine::EngineTableLocks;

/// Relation identity of one held table lock.
pub(super) type TableLockKey = (u64, u64, u64);

/// One durable table-lock transition from the persisted mode set to the
/// session's desired mode set.
#[derive(Debug, Clone, Copy)]
enum TableLockOp {
  /// Delete one holder row.
  Release {
    /// Relation identity.
    key: TableLockKey,
    /// Session owning the row.
    holder: u64,
    /// Mode rank stored in the row.
    mode: u8,
  },
}

/// Records one table whose autocommit weak-lock fast path skipped holder rows.
pub(super) fn local_record_weak_lock(
  locks: &RefCell<EngineTableLocks>,
  session: u64,
  key: TableLockKey,
) {
  let mut guard = locks.borrow_mut();
  let state = guard.sessions.entry(session).or_default();
  if !state.weak_guard_li.contains(&key) {
    state.weak_guard_li.push(key);
  }
}

/// Drains the weak fast-path tables of one session that need a commit fence.
fn take_weak_guard_li(locks: &RefCell<EngineTableLocks>, session: u64) -> Vec<TableLockKey> {
  let mut guard = locks.borrow_mut();
  let Some(state) = guard.sessions.get_mut(&session) else {
    return Vec::new();
  };
  mem::take(&mut state.weak_guard_li)
}

fn restore_weak_guard_li(locks: &RefCell<EngineTableLocks>, session: u64, rest: &[TableLockKey]) {
  if rest.is_empty() {
    return;
  }
  let mut guard = locks.borrow_mut();
  let Some(state) = guard.sessions.get_mut(&session) else {
    return;
  };
  let mut merged = Vec::with_capacity(rest.len().saturating_add(state.weak_guard_li.len()));
  merged.extend_from_slice(rest);
  merged.append(&mut state.weak_guard_li);
  state.weak_guard_li = merged;
}

/// Rank of one lock mode from weakest to strongest.
pub(super) const fn mode_rank(mode: TableLockMode) -> u8 {
  match mode {
    TableLockMode::AccessShare => 0,
    TableLockMode::RowShare => 1,
    TableLockMode::RowExclusive => 2,
    TableLockMode::ShareUpdateExclusive => 3,
    TableLockMode::Share => 4,
    TableLockMode::ShareRowExclusive => 5,
    TableLockMode::Exclusive => 6,
    TableLockMode::AccessExclusive => 7,
  }
}

/// Whether this session already holds `mode` on `key`.
pub(super) fn local_has_mode(
  locks: &RefCell<EngineTableLocks>,
  session: u64,
  key: TableLockKey,
  mode: u8,
) -> bool {
  locks
    .borrow()
    .sessions
    .get(&session)
    .and_then(|state| state.held.get(&key))
    .is_some_and(|held| held & (1_u8 << mode) != 0)
}

/// Whether this session tracks any durable table locks or deferred weak guards.
pub(super) fn local_has_durable_guards(locks: &RefCell<EngineTableLocks>, session: u64) -> bool {
  locks
    .borrow()
    .sessions
    .get(&session)
    .is_some_and(|state| !state.held.is_empty() || !state.weak_guard_li.is_empty())
}

/// Records one acquired mode rank, its generation, and commit upper-bound TSO.
pub(super) fn local_add_mode(
  locks: &RefCell<EngineTableLocks>,
  session: u64,
  key: TableLockKey,
  mode: u8,
  epoch: u64,
  acquired_ts: u64,
) {
  let bit = 1_u8 << mode;
  let mut guard = locks.borrow_mut();
  let state = guard.sessions.entry(session).or_default();
  *state.held.entry(key).or_insert(0) |= bit;
  *state.durable.entry(key).or_insert(0) |= bit;
  state.epoch.insert((key, mode), epoch);
  state
    .acquired_ts
    .entry((key, mode))
    .and_modify(|prev| *prev = (*prev).max(acquired_ts))
    .or_insert(acquired_ts);
}

/// Drops one session entry once no lock state remains.
fn prune_session(locks: &RefCell<EngineTableLocks>, session: u64) {
  let mut guard = locks.borrow_mut();
  let empty = guard.sessions.get(&session).is_some_and(|state| {
    state.held.is_empty()
      && state.durable.is_empty()
      && state.savepoints.is_empty()
      && state.epoch.is_empty()
  });
  if empty {
    guard.sessions.remove(&session);
  }
}

/// Builds the durable transitions needed to match the desired session modes.
fn build_durable_op_li(locks: &RefCell<EngineTableLocks>, session: u64) -> Vec<TableLockOp> {
  let guard = locks.borrow();
  let Some(state) = guard.sessions.get(&session) else {
    return Vec::new();
  };
  let mut op_li = Vec::new();
  for (&key, &durable) in &state.durable {
    let held = state.held.get(&key).copied().unwrap_or(0);
    let mut drop_mask = durable & !held;
    while drop_mask != 0 {
      let mode = drop_mask.trailing_zeros() as u8;
      drop_mask &= drop_mask - 1;
      op_li.push(TableLockOp::Release {
        key,
        holder: session,
        mode,
      });
    }
  }
  op_li
}

/// Runs one durable table-lock transition against the registry.
async fn apply_durable_op<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  op: TableLockOp,
  owner: LeaseOwnerId,
  budget: TimeoutBudget,
) -> Result<(), CatalogError> {
  match op {
    TableLockOp::Release {
      key: (org_id, db_id, table_id),
      holder,
      mode,
    } => {
      let _ = catalog
        .release_table_lock(
          TableLockScope {
            org_id,
            db_id,
            table_id,
          },
          TableLockHolderId {
            holder_id: holder,
            owner_id: owner,
          },
          mode,
          budget,
        )
        .await?;
    }
  }
  Ok(())
}

/// Records a successfully applied durable transition.
fn record_durable_op(locks: &RefCell<EngineTableLocks>, session: u64, op: TableLockOp) {
  let mut guard = locks.borrow_mut();
  let Some(state) = guard.sessions.get_mut(&session) else {
    return;
  };
  match op {
    TableLockOp::Release { key, mode, .. } => {
      let empty = match state.durable.get_mut(&key) {
        Some(mask) => {
          *mask &= !(1_u8 << mode);
          *mask == 0
        }
        None => false,
      };
      if empty {
        state.durable.remove(&key);
      }
      state.epoch.remove(&(key, mode));
      state.acquired_ts.remove(&(key, mode));
    }
  }
}

/// Durable holder-row assertions paired with their acquisition upper-bound TSO.
fn local_guard_li(
  locks: &RefCell<EngineTableLocks>,
  session: u64,
  owner: LeaseOwnerId,
) -> Vec<(Vec<u8>, u64)> {
  let guard = locks.borrow();
  let Some(state) = guard.sessions.get(&session) else {
    return Vec::new();
  };
  let mut out = Vec::new();
  for (&(org_id, db_id, table_id), &mask) in &state.held {
    let mut bits = mask;
    while bits != 0 {
      let mode = bits.trailing_zeros() as u8;
      bits &= bits - 1;
      let Some(&epoch) = state.epoch.get(&((org_id, db_id, table_id), mode)) else {
        continue;
      };
      let acquired_ts = state
        .acquired_ts
        .get(&((org_id, db_id, table_id), mode))
        .copied()
        .unwrap_or(0);
      let key = table_lock_holder_key(
        TableLockScope {
          org_id,
          db_id,
          table_id,
        },
        TableLockHolderId {
          holder_id: session,
          owner_id: owner,
        },
        mode,
        epoch,
      );
      out.push((key, acquired_ts));
    }
  }
  out
}

/// Reconciles one session's durable rows with its desired modes, keeping any
/// failed transitions as the remaining difference for a later retry.
async fn reconcile_session<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  locks: &RefCell<EngineTableLocks>,
  session: u64,
  owner: LeaseOwnerId,
  budget: TimeoutBudget,
) -> (bool, Option<Box<PgDiag>>) {
  let op_li = build_durable_op_li(locks, session);
  if op_li.is_empty() {
    prune_session(locks, session);
    return (false, None);
  }
  let mut first_err = None;
  for op in op_li {
    if let Err(err) = apply_durable_op(catalog, op, owner, budget).await {
      first_err.get_or_insert_with(|| catalog_diag(err));
    } else {
      record_durable_op(locks, session, op);
    }
  }
  prune_session(locks, session);
  (true, first_err)
}

/// Drops one newly acquired local mode and releases its durable holder row.
pub(super) struct ReleaseModeReq<'a, B: KvStore + Clone + 'static> {
  pub(super) catalog: &'a Catalog<B>,
  pub(super) locks: &'a RefCell<EngineTableLocks>,
  pub(super) session: u64,
  pub(super) owner: LeaseOwnerId,
  pub(super) key: TableLockKey,
  pub(super) mode: u8,
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn release_acquired_mode<B: KvStore + Clone + 'static>(
  req: ReleaseModeReq<'_, B>,
) -> PgResult<()> {
  let ReleaseModeReq {
    catalog,
    locks,
    session,
    owner,
    key,
    mode,
    budget,
  } = req;
  {
    let mut guard = locks.borrow_mut();
    if let Some(state) = guard.sessions.get_mut(&session) {
      if let Some(mask) = state.held.get_mut(&key) {
        *mask &= !(1_u8 << mode);
        if *mask == 0 {
          state.held.remove(&key);
        }
      }
      state.epoch.remove(&(key, mode));
    }
  }
  let (_, err) = reconcile_session(catalog, locks, session, owner, budget).await;
  match err {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

/// Releases every remaining table lock of one engine core and drains pending cleanup.
pub(crate) async fn flush_engine_table_locks<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &Rc<EngineCtx<B, P>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let pending_tasks = mem::take(&mut engine.cluster.table_locks.borrow_mut().disconnect_tasks);
  for handle in pending_tasks {
    let _ = handle.await;
  }
  let session_li: Vec<u64> = {
    let mut guard = engine.cluster.table_locks.borrow_mut();
    let key_li: Vec<u64> = guard.sessions.keys().copied().collect();
    for &session in &key_li {
      if let Some(state) = guard.sessions.get_mut(&session) {
        state.held.clear();
        state.savepoints.clear();
        state.epoch.clear();
        state.weak_guard_li.clear();
        if !state.durable.is_empty() {
          state.orphan = true;
        } else {
          guard.sessions.remove(&session);
        }
      }
    }
    key_li
  };
  let catalog = engine.catalog.kv.as_ref();
  let owner = engine.cluster.advisory.owner_id();
  let mut first_err = None;
  for session in session_li {
    let (_, err) =
      reconcile_session(catalog, &engine.cluster.table_locks, session, owner, budget).await;
    if let Some(err) = err {
      first_err.get_or_insert(err);
    }
  }
  if let Err(err) = catalog.flush_table_lock_pending(budget).await {
    log::warn!("table lock pending cleanup failed: {err}");
  }
  engine.cluster.lock_wake.signal();
  match first_err {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Releases every transaction-scoped table lock locally and starts the
  /// durable cleanup when the session disconnects.
  pub(in crate::sql) fn release_table_locks(&self) {
    let session = self.advisory_session();
    let (present, has_durable) = {
      let mut guard = self.engine.cluster.table_locks.borrow_mut();
      let Some(state) = guard.sessions.get_mut(&session) else {
        return;
      };
      state.held.clear();
      state.savepoints.clear();
      state.epoch.clear();
      state.weak_guard_li.clear();
      let has_durable = !state.durable.is_empty();
      if has_durable {
        state.orphan = true;
      } else {
        guard.sessions.remove(&session);
      }
      (true, has_durable)
    };
    if !present || !has_durable {
      return;
    }
    let wake = Rc::clone(&self.engine.cluster.lock_wake);
    let task_wake = Rc::clone(&wake);
    let weak_engine = Rc::downgrade(&self.engine);
    let catalog = Rc::clone(&self.engine.catalog.kv);
    let owner = self.engine.cluster.advisory.owner_id();
    let spawned = hio_exec::try_spawn_local(async move {
      if let Some(engine) = weak_engine.upgrade() {
        let (_, err) = reconcile_session(
          catalog.as_ref(),
          &engine.cluster.table_locks,
          session,
          owner,
          TimeoutBudget::empty(),
        )
        .await;
        if let Some(err) = err {
          log::warn!("table lock disconnect release failed: {}", err.message);
        }
      }
      if let Err(err) = catalog
        .flush_table_lock_pending(TimeoutBudget::empty())
        .await
      {
        log::warn!("table lock pending cleanup failed: {}", err);
      }
      task_wake.signal();
    });
    if let Ok(handle) = spawned {
      // A live reactor drains durable rows and unconfirmed applications
      // immediately so waiters wake without waiting for the next statement on
      // this core.
      let mut guard = self.engine.cluster.table_locks.borrow_mut();
      guard
        .disconnect_tasks
        .retain(|existing| !existing.is_finished());
      guard.disconnect_tasks.push(handle);
      return;
    }
    // Without a reactor the orphan entry is retried best-effort by the next
    // statement on this core and reclaimed by the node lease if none runs.
    wake.signal();
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> super::TableLockSession<'_, B, P> {
  /// Releases every held table lock durably at a transaction boundary.
  pub(crate) async fn release(&self, budget: TimeoutBudget) -> PgResult<()> {
    let session = self.session;
    let has_durable = {
      let mut guard = self.engine.cluster.table_locks.borrow_mut();
      guard.disconnect_tasks.retain(|h| !h.is_finished());
      if let Some(state) = guard.sessions.get_mut(&session) {
        state.held.clear();
        state.savepoints.clear();
        state.weak_guard_li.clear();
        state.orphan = false;
        let durable = !state.durable.is_empty();
        if !durable && state.epoch.is_empty() {
          guard.sessions.remove(&session);
        }
        Some(durable)
      } else {
        None
      }
    };
    let Some(has_durable) = has_durable else {
      return self.flush_pending_only(budget).await;
    };
    let owner = self.engine.cluster.advisory.owner_id();
    let kv = self.engine.catalog.kv.as_ref();
    let (mut touched, first_err) = if has_durable {
      reconcile_session(kv, &self.engine.cluster.table_locks, session, owner, budget).await
    } else {
      (false, None)
    };
    match kv.flush_table_lock_pending(budget).await {
      Ok(true) => touched = true,
      Ok(false) => {}
      Err(err) => log::warn!("table lock pending cleanup failed: {err}"),
    }
    if touched {
      self.engine.cluster.lock_wake.signal();
    }
    first_err.map_or(Ok(()), Err)
  }

  async fn flush_pending_only(&self, budget: TimeoutBudget) -> PgResult<()> {
    match self
      .engine
      .catalog
      .kv
      .flush_table_lock_pending(budget)
      .await
    {
      Ok(true) => self.engine.cluster.lock_wake.signal(),
      Ok(false) => {}
      Err(err) => log::warn!("table lock pending cleanup failed: {err}"),
    }
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Whether this session holds any table lock state or pending core cleanup.
  pub(in crate::sql) fn has_table_lock_work(&self) -> bool {
    let guard = self.engine.cluster.table_locks.borrow();
    if !guard.disconnect_tasks.is_empty() {
      return true;
    }
    if guard.sessions.is_empty() {
      return false;
    }
    guard.sessions.contains_key(&self.advisory_session())
      || guard
        .sessions
        .values()
        .any(|s| s.orphan && !s.durable.is_empty())
  }

  /// Whether this session currently has an active entry in `table_locks`.
  pub(in crate::sql) fn has_session_table_locks(&self) -> bool {
    let guard = self.engine.cluster.table_locks.borrow();
    !guard.sessions.is_empty() && guard.sessions.contains_key(&self.advisory_session())
  }

  /// Flushes durable table-lock transitions of this session before a
  /// statement, retrying detached sessions best-effort without blocking it.
  pub(in crate::sql) async fn flush_table_lock_releases(
    &self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let session = self.advisory_session();
    let (need_session, orphan_li) = {
      let mut guard = self.engine.cluster.table_locks.borrow_mut();
      guard.disconnect_tasks.retain(|h| !h.is_finished());
      let need_session = guard.sessions.contains_key(&session);
      let orphan_li: Vec<u64> = if guard.sessions.len() > usize::from(need_session) {
        guard
          .sessions
          .iter()
          .filter_map(|(&s, st)| (s != session && st.orphan && !st.durable.is_empty()).then_some(s))
          .collect()
      } else {
        Vec::new()
      };
      (need_session, orphan_li)
    };
    let owner = self.engine.cluster.advisory.owner_id();
    let kv = self.engine.catalog.kv.as_ref();
    let (mut touched, first_err) = if need_session {
      reconcile_session(kv, &self.engine.cluster.table_locks, session, owner, budget).await
    } else {
      (false, None)
    };
    match kv.flush_table_lock_pending(budget).await {
      Ok(true) => touched = true,
      Ok(false) => {}
      Err(err) => log::warn!("table lock pending cleanup failed: {err}"),
    }
    if touched {
      self.engine.cluster.lock_wake.signal();
    }
    for orphan in orphan_li {
      let (orphan_touched, orphan_err) =
        reconcile_session(kv, &self.engine.cluster.table_locks, orphan, owner, budget).await;
      if let Some(err) = orphan_err {
        log::warn!("orphan table lock release failed: {}", err.message);
      }
      if orphan_touched {
        self.engine.cluster.lock_wake.signal();
      }
    }
    first_err.map_or(Ok(()), Err)
  }

  /// Validates every held table-lock holder row live before executing a
  /// statement, without taking pre-commit KV locks that would block stale-lease
  /// reclamation while a long statement runs.
  pub(in crate::sql) async fn guard_statement_table_locks(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let session = self.advisory_session();
    let owner = self.engine.cluster.advisory.owner_id();
    let guard_li = local_guard_li(&self.engine.cluster.table_locks, session, owner);
    let weak_key_li = take_weak_guard_li(&self.engine.cluster.table_locks, session);
    let now = now_instant();
    for (idx, &(org_id, db_id, table_id)) in weak_key_li.iter().enumerate() {
      let Some(meta) = self
        .engine
        .catalog
        .dir
        .borrow()
        .table_by_id(
          OrgId::new(org_id),
          DatabaseId::new(db_id),
          TableId::new(table_id),
        )
        .map(|entry| entry.meta.clone())
      else {
        continue;
      };
      let fence = SchemaFence::from_meta(&meta);
      if self.engine.is_schema_fence_fresh(&fence, now) {
        continue;
      }
      // Re-verify against authoritative storage only when the node lease proof
      // is missing or stale, then refresh the local proof instead of wiping it.
      if let Err(err) = check_schema_fence(&self.engine.backend, &fence, budget).await {
        restore_weak_guard_li(
          &self.engine.cluster.table_locks,
          session,
          &weak_key_li[idx..],
        );
        return Err(pg_error("40001", err.to_string()));
      }
      self.engine.record_schema_fence_verified(&fence, now);
    }
    if guard_li.is_empty() {
      return Ok(());
    }
    if self.txn.shared.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await?;
      self.txn.shared = Some(SqlTxnOwner::new(txn));
    }
    let backend = self.engine.catalog.kv.backend();
    let guard_refs: Vec<&[u8]> = guard_li.iter().map(|(key, _)| key.as_slice()).collect();
    let deadline = budget
      .effective_deadline_checked()
      .map_err(|err| Box::new(err.to_diag()))?;
    let raw_li = backend
      .batch_get(&guard_refs, None, deadline)
      .await
      .map_err(kv_diag)?;
    if raw_li.iter().any(Option::is_none) {
      return Err(pg_error(
        "40001",
        "table lock holder was lost before commit",
      ));
    }
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> super::TableLockSession<'_, B, P> {
  /// Verifies and locks every held table-lock holder row in batched requests
  /// immediately before transaction commit so an expired/reclaimed holder aborts
  /// write publication without serial RTTs.
  pub(crate) async fn guard_commit(
    &self,
    txn: &mut SqlTxn<B>,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let session = self.session;
    let owner = self.engine.cluster.advisory.owner_id();
    let guard_li = local_guard_li(&self.engine.cluster.table_locks, session, owner);
    if guard_li.is_empty() {
      return Ok(());
    }
    let has_writes = txn.is_flushed() || txn.overlay().is_some_and(|overlay| !overlay.is_empty());
    let mut lock_li = Vec::new();
    let mut late_li = Vec::new();
    if has_writes {
      let txn_start_ts = txn.start_ts();
      for (key, acquired_ts) in guard_li {
        if acquired_ts <= txn_start_ts {
          lock_li.push(key);
        } else {
          // Holder row committed after this explicit transaction's `start_ts`, so
          // verify it live rather than reading invisibly at `start_ts`.
          late_li.push(key);
        }
      }
    } else {
      late_li.extend(guard_li.into_iter().map(|(key, _)| key));
    }
    if !lock_li.is_empty() {
      let val_li = txn
        .batch_get_for_update(&lock_li, LockStrength::Update, LockWait::Block)
        .await
        .map_err(store_error_diag)?;
      if val_li.iter().any(Option::is_none) {
        return Err(pg_error(
          "40001",
          "table lock holder was lost before commit",
        ));
      }
    }
    if !late_li.is_empty() {
      let backend = self.engine.catalog.kv.backend();
      let late_refs: Vec<&[u8]> = late_li.iter().map(Vec::as_slice).collect();
      let deadline = budget
        .effective_deadline_checked()
        .map_err(|err| Box::new(err.to_diag()))?;
      let raw_li = backend
        .batch_get(&late_refs, None, deadline)
        .await
        .map_err(kv_diag)?;
      if raw_li.iter().any(Option::is_none) {
        return Err(pg_error(
          "40001",
          "table lock holder was lost before commit",
        ));
      }
    }
    Ok(())
  }

  /// Records the current table-lock set at a savepoint.
  pub(crate) fn savepoint(&self, name: &str) {
    let mut guard = self.engine.cluster.table_locks.borrow_mut();
    let state = guard.sessions.entry(self.session).or_default();
    let snapshot = state.held.clone();
    state.savepoints.push((name.to_owned(), snapshot));
  }

  /// Discards the target savepoint and every savepoint established after it.
  pub(crate) fn release_savepoint(&self, name: &str) {
    let mut guard = self.engine.cluster.table_locks.borrow_mut();
    if let Some(state) = guard.sessions.get_mut(&self.session)
      && let Some(pos) = state
        .savepoints
        .iter()
        .rposition(|(saved, _)| saved == name)
    {
      state.savepoints.truncate(pos);
    }
  }

  /// Restores the table-lock set of one savepoint, releasing and downgrading
  /// the durable rows acquired after it.
  pub(crate) async fn rollback_to(&self, name: &str, budget: TimeoutBudget) -> PgResult<()> {
    let session = self.session;
    let info = {
      let guard = self.engine.cluster.table_locks.borrow();
      let Some(state) = guard.sessions.get(&session) else {
        return Ok(());
      };
      let Some(pos) = state
        .savepoints
        .iter()
        .rposition(|(saved, _)| saved == name)
      else {
        return Ok(());
      };
      (pos, state.savepoints[pos].1.clone())
    };
    let (pos, snapshot) = info;
    {
      let mut guard = self.engine.cluster.table_locks.borrow_mut();
      if let Some(state) = guard.sessions.get_mut(&session) {
        state.held = snapshot;
        state.epoch.retain(|(key, mode), _| {
          state
            .held
            .get(key)
            .is_some_and(|mask| mask & (1_u8 << mode) != 0)
        });
        state.savepoints.truncate(pos + 1);
      }
    }
    let owner = self.engine.cluster.advisory.owner_id();
    let kv = self.engine.catalog.kv.as_ref();
    let (mut touched, first_err) =
      reconcile_session(kv, &self.engine.cluster.table_locks, session, owner, budget).await;
    match kv.flush_table_lock_pending(budget).await {
      Ok(true) => touched = true,
      Ok(false) => {}
      Err(err) => log::warn!("table lock pending cleanup failed: {err}"),
    }
    if touched {
      self.engine.cluster.lock_wake.signal();
    }
    first_err.map_or(Ok(()), Err)
  }
}
