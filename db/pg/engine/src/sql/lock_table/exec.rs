//! Table-lock resolution, acquisition and `LOCK TABLE` statement execution.

use anydb_base::{DatabaseId, TableId, now_instant};
use anydb_catalog::{SchemaFence, TableLockScope, check_schema_fence};
use anydb_pg_parser::{NodeId, Stmt, StmtId, TableLockMode};
use anydb_pg_proto::pg_error;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use hio_sync::AbortToken;
use ihash::HashMap;

use super::{
  super::{
    prelude::*,
    text::{ast_writes, is_ddl_stmt},
    *,
  },
  collect::{LockTargetKind, statement_lock_reqs},
  state::{
    TableLockKey, local_guard_li, local_has_durable_guards, local_has_mode, local_record_weak_lock,
    mode_rank, restore_weak_guard_li, take_weak_guard_li,
  },
};
use crate::engine::OrgId;

/// Sorted `(table_id, mode_mask)` pairs captured for a compiled plan.
type TableLockReqSlice = Box<[(TableId, u8)]>;

/// Precomputed static table-lock requirements cached on a compiled plan.
#[derive(Debug, Clone, Default)]
pub(in crate::sql) struct CachedTableLockMeta {
  /// Sorted `(table_id, mode_mask)` pairs, or `None` when dynamic lock fallback is required.
  pub(in crate::sql) req_li: Option<TableLockReqSlice>,
  /// Whether the statement mutates data.
  pub(in crate::sql) is_write: bool,
}

mod acquire;
mod resolve;

pub(in crate::sql) use self::resolve::select_has_into;
pub(super) use self::resolve::{lock_parts, node_list_parts};
use self::{
  acquire::{
    LockAcquireReq, acquire_lock, arm_lock_budget, check_read_lock_conflict, lock_cancel_diag,
    lock_timeout_diag,
  },
  resolve::{
    check_lock_privilege, lock_target_only, resolve_index_table_li, resolve_lock_table,
    resolve_materialized_view_table,
  },
};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Precomputes static table-lock requirements once at plan bind time.
  pub(in crate::sql) fn build_cached_table_lock_meta(&self, sql: &str) -> CachedTableLockMeta {
    let Ok(parsed) = parse(sql) else {
      return CachedTableLockMeta::default();
    };
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return CachedTableLockMeta::default();
    };
    self.build_cached_table_lock_meta_parsed(&parsed, stmt_id)
  }

  /// Precomputes static table-lock requirements from an already-parsed AST.
  pub(in crate::sql) fn build_cached_table_lock_meta_parsed(
    &self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
  ) -> CachedTableLockMeta {
    if parsed.stmt_li.len() != 1 {
      return CachedTableLockMeta::default();
    }
    if select_has_into(parsed, stmt_id)
      || is_ddl_stmt(parsed.stmt(stmt_id))
      || matches!(parsed.stmt(stmt_id), Stmt::Copy(_))
    {
      return CachedTableLockMeta::default();
    }
    let is_write = ast_writes(parsed, stmt_id);
    let mut raw_li = Vec::new();
    statement_lock_reqs(&parsed.arena, stmt_id, &mut raw_li);
    if raw_li.is_empty() {
      return CachedTableLockMeta {
        req_li: Some(Box::new([])),
        is_write,
      };
    }
    let search_li = util::effective_search_path(Some(&self.guc.map));
    let mut req_map: HashMap<TableId, u8> = HashMap::default();
    for (parts, mode, target) in raw_li {
      let resolved = match target {
        LockTargetKind::Relation => {
          resolve_lock_table(&self.engine, &self.identity.auth, &parts, &search_li)
            .map(|meta| vec![meta])
        }
        LockTargetKind::MaterializedView => {
          resolve_materialized_view_table(&self.engine, &self.identity.auth, &parts, &search_li)
            .map(|meta| vec![meta])
        }
        LockTargetKind::Index => {
          resolve_index_table_li(&self.engine, &self.identity.auth, &parts, &search_li)
        }
      };
      let Ok(meta_li) = resolved else {
        return CachedTableLockMeta::default();
      };
      let bit = 1_u8 << mode_rank(mode);
      for meta in meta_li {
        req_map
          .entry(meta.table_id)
          .and_modify(|held| *held |= bit)
          .or_insert(bit);
      }
    }
    let mut req_li: Vec<(TableId, u8)> = req_map.into_iter().collect();
    req_li.sort_unstable_by_key(|(table_id, _)| table_id.get());
    CachedTableLockMeta {
      req_li: Some(req_li.into_boxed_slice()),
      is_write,
    }
  }

  /// Attempts the synchronous weak-lock fast path using cached table-lock metadata.
  ///
  /// Returns `None` when the caller must fall back to [`Self::acquire_sql_table_locks`].
  pub(in crate::sql) fn try_acquire_cached_weak_locks(
    &mut self,
    meta: &CachedTableLockMeta,
    allow_implicit_write: bool,
    budget: TimeoutBudget,
  ) -> Option<PgResult<()>> {
    let req_li = meta.req_li.as_deref()?;
    let locks = &self.engine.cluster.table_locks;
    let session = self.advisory_session();
    let org_id = OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    let in_txn = self.txn.state == TransactionStatus::InTransaction;
    if req_li.is_empty() {
      if !in_txn || (!self.txn.explicit && self.txn.shared.is_none()) {
        return (!local_has_durable_guards(locks, session)).then_some(Ok(()));
      }
      return Some(Ok(()));
    }
    if in_txn && (self.txn.explicit || self.txn.shared.is_some()) {
      if local_has_durable_guards(locks, session) {
        return None;
      }
      let all_held = req_li.iter().all(|&(table_id, mode_mask)| {
        let key = (org_id.get(), db_id.get(), table_id.get());
        let mut bits = mode_mask;
        while bits != 0 {
          let rank = bits.trailing_zeros() as u8;
          bits &= bits - 1;
          if !local_has_mode(locks, session, key, rank) {
            return false;
          }
        }
        true
      });
      return all_held.then_some(Ok(()));
    }
    if in_txn && meta.is_write && !allow_implicit_write {
      return None;
    }
    let weak_mode_mask = (1_u8 << mode_rank(TableLockMode::AccessShare))
      | (1_u8 << mode_rank(TableLockMode::RowShare))
      | (1_u8 << mode_rank(TableLockMode::RowExclusive));
    if req_li
      .iter()
      .any(|&(_, mode_mask)| mode_mask & !weak_mode_mask != 0)
    {
      return None;
    }
    self.engine.sync_worker_lease_from_summary();
    let all_weak_clear = req_li.iter().all(|&(table_id, mode_mask)| {
      let key = (org_id.get(), db_id.get(), table_id.get());
      let scope = TableLockScope {
        org_id: org_id.get(),
        db_id: db_id.get(),
        table_id: table_id.get(),
      };
      let mut bits = mode_mask;
      while bits != 0 {
        let rank = bits.trailing_zeros() as u8;
        bits &= bits - 1;
        if local_has_mode(locks, session, key, rank) {
          continue;
        }
        if !self
          .engine
          .catalog
          .kv
          .can_skip_durable_weak_table_lock(scope, rank)
        {
          return false;
        }
      }
      true
    });
    if !all_weak_clear {
      return None;
    }
    if self.cancel_token().is_some_and(|tok| tok.is_aborted()) {
      return Some(Err(lock_cancel_diag()));
    }
    let lock_ms = self.effective_timeout().lock_ms;
    let lock_budget = arm_lock_budget(budget, lock_ms);
    let now = now_instant();
    if lock_budget.effective_deadline().is_some() && lock_budget.expired_kind(now).is_some() {
      return None;
    }
    if local_has_durable_guards(locks, session) {
      return None;
    }
    let dir = self.engine.catalog.dir.borrow();
    for &(table_id, _) in req_li {
      let table = dir.table_by_id(org_id, db_id, table_id)?;
      let fence = SchemaFence::from_meta(&table.meta);
      if !self.engine.is_schema_fence_fresh(&fence, now) {
        return None;
      }
    }
    drop(dir);
    if in_txn && meta.is_write {
      for &(table_id, _) in req_li {
        let key = (org_id.get(), db_id.get(), table_id.get());
        local_record_weak_lock(locks, session, key);
      }
    }
    Some(Ok(()))
  }

  /// Acquires the implicit table locks of one DML or DDL statement.
  pub(in crate::sql) async fn acquire_statement_table_locks(
    &mut self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let mut raw_li = Vec::new();
    statement_lock_reqs(&parsed.arena, stmt_id, &mut raw_li);
    if raw_li.is_empty() {
      return Ok(());
    }
    let search_li = util::effective_search_path(Some(&self.guc.map));
    let mut req_map: HashMap<TableLockKey, (String, u8)> = HashMap::default();
    for (parts, mode, target) in raw_li {
      let resolved = match target {
        LockTargetKind::Relation => {
          resolve_lock_table(&self.engine, &self.identity.auth, &parts, &search_li)
            .map(|meta| vec![meta])
        }
        LockTargetKind::MaterializedView => {
          resolve_materialized_view_table(&self.engine, &self.identity.auth, &parts, &search_li)
            .map(|meta| vec![meta])
        }
        LockTargetKind::Index => {
          resolve_index_table_li(&self.engine, &self.identity.auth, &parts, &search_li)
        }
      };
      let Ok(meta_li) = resolved else {
        continue;
      };
      let bit = 1_u8 << mode_rank(mode);
      for meta in meta_li {
        let key = (
          self.identity.auth.tenant_id.get(),
          self.identity.auth.db_id.get(),
          meta.table_id.get(),
        );
        let name = meta.name.as_str().to_owned();
        req_map
          .entry(key)
          .and_modify(|(_, held)| *held |= bit)
          .or_insert((name, bit));
      }
    }
    let mut req_li: Vec<(TableLockKey, String, u8)> = req_map
      .into_iter()
      .map(|(key, (name, mask))| (key, name, mask))
      .collect();
    req_li.sort_unstable_by_key(|(key, ..)| *key);
    let locks = &self.engine.cluster.table_locks;
    let session = self.advisory_session();
    let cancel = self.cancel_token();
    let lock_ms = self.effective_timeout().lock_ms;
    let budget = arm_lock_budget(budget, lock_ms);
    let access_share_rank = mode_rank(TableLockMode::AccessShare);
    let access_share_mask = 1_u8 << access_share_rank;
    let weak_mode_mask = access_share_mask
      | (1_u8 << mode_rank(TableLockMode::RowShare))
      | (1_u8 << mode_rank(TableLockMode::RowExclusive));
    let is_ddl = is_ddl_stmt(parsed.stmt(stmt_id));
    let autocommit = self.txn.state == TransactionStatus::Idle
      && !self.txn.explicit
      && !select_has_into(parsed, stmt_id)
      && !is_ddl;
    let autocommit_read_only = autocommit && !ast_writes(parsed, stmt_id);
    if autocommit {
      self.engine.sync_worker_lease_from_summary();
    }
    let autocommit_weak_clear = autocommit
      && !req_li.is_empty()
      && req_li
        .iter()
        .all(|((org_id, db_id, table_id), _, mode_mask)| {
          if *mode_mask & !weak_mode_mask != 0 {
            return false;
          }
          let key = (*org_id, *db_id, *table_id);
          let scope = TableLockScope {
            org_id: *org_id,
            db_id: *db_id,
            table_id: *table_id,
          };
          let mut bits = *mode_mask;
          while bits != 0 {
            let rank = bits.trailing_zeros() as u8;
            bits &= bits - 1;
            if local_has_mode(locks, session, key, rank) {
              continue;
            }
            if !self
              .engine
              .catalog
              .kv
              .can_skip_durable_weak_table_lock(scope, rank)
            {
              return false;
            }
          }
          true
        });
    if autocommit_weak_clear {
      if cancel.as_ref().is_some_and(AbortToken::is_aborted) {
        return Err(lock_cancel_diag());
      }
      if budget.effective_deadline().is_some()
        && let Some(kind) = budget.expired_kind_now()
        && let Some((_, rel_name, _)) = req_li.first()
      {
        return Err(lock_timeout_diag(kind, rel_name));
      }
      for (key, ..) in &req_li {
        local_record_weak_lock(locks, session, *key);
      }
      return Ok(());
    }
    for ((org_id, db_id, table_id), name, mut mode_mask) in req_li {
      let key = (org_id, db_id, table_id);
      if autocommit_read_only && mode_mask == access_share_mask {
        if local_has_mode(locks, session, key, access_share_rank) {
          continue;
        }
        check_read_lock_conflict(
          self.engine.as_ref(),
          LockAcquireReq {
            org_id,
            db_id,
            session,
            table_id,
            mode: access_share_rank,
            nowait: false,
            rel_name: &name,
            bump_strong_version: false,
          },
          budget,
          cancel.as_ref(),
        )
        .await?;
        continue;
      }
      while mode_mask != 0 {
        let rank = mode_mask.trailing_zeros() as u8;
        mode_mask &= mode_mask - 1;
        if local_has_mode(locks, session, key, rank) {
          continue;
        }
        acquire_lock(
          self.engine.as_ref(),
          LockAcquireReq {
            org_id,
            db_id,
            session,
            table_id,
            mode: rank,
            nowait: false,
            rel_name: &name,
            bump_strong_version: !is_ddl,
          },
          budget,
          cancel.as_ref(),
        )
        .await?;
      }
    }
    Ok(())
  }

  /// Executes one `LOCK TABLE` statement inside an explicit transaction.
  pub(in crate::sql) async fn exec_lock_table(
    &mut self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let Stmt::Lock(lock) = parsed.stmt(stmt_id) else {
      return Err(internal("statement is not LOCK TABLE"));
    };
    if !self.txn.explicit || self.txn.state != TransactionStatus::InTransaction {
      return Err(no_txn_diag("LOCK TABLE"));
    }
    let mode = lock.mode;
    let nowait = lock.nowait;
    let table_node_li: Vec<NodeId> = parsed.arena.list_slice(lock.table_li).to_vec();
    let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let search_li = util::effective_search_path(Some(&self.guc.map));
    let mut target_map: HashMap<u64, String> = HashMap::default();
    for node_id in table_node_li {
      let parts = lock_parts(&parsed.arena, node_id);
      let meta = match resolve_lock_table(&self.engine, &self.identity.auth, &parts, &search_li) {
        Ok(meta) => meta,
        Err(err) if err.sqlstate == SQLSTATE_UNDEFINED_TABLE => {
          resolve_materialized_view_table(&self.engine, &self.identity.auth, &parts, &search_li)
            .map_err(|_| err)?
        }
        Err(err) => return Err(err),
      };
      check_lock_privilege(
        self.engine.as_ref(),
        &self.identity.auth,
        Some(&catalog),
        &meta,
        mode,
        self.backend_pid(),
      )?;
      let only = lock_target_only(&parsed.arena, node_id);
      let mut queue = vec![(meta.table_id.get(), meta.name.as_str().to_owned())];
      while let Some((table_id, name)) = queue.pop() {
        target_map.entry(table_id).or_insert(name);
        if only {
          continue;
        }
        for route in self.engine.tier2.partition_child_li(
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          TableId::new(table_id),
        ) {
          queue.push((route.table_id, route.child_name));
        }
      }
    }
    // Lock in deterministic table order so a multi-table statement never
    // deadlocks against another one taking the same tables in reverse order.
    let mut target_li: Vec<(u64, String)> = target_map.into_iter().collect();
    target_li.sort_unstable_by_key(|(table_id, _)| *table_id);
    let session = self.advisory_session();
    let cancel = self.cancel_token();
    let lock_ms = self.effective_timeout().lock_ms;
    let budget = arm_lock_budget(budget, lock_ms);
    for (table_id, name) in target_li {
      acquire_lock(
        self.engine.as_ref(),
        LockAcquireReq {
          org_id: self.identity.auth.tenant_id.get(),
          db_id: self.identity.auth.db_id.get(),
          session,
          table_id,
          mode: mode_rank(mode),
          nowait,
          rel_name: &name,
          bump_strong_version: true,
        },
        budget,
        cancel.as_ref(),
      )
      .await?;
    }
    self.output.out_tag = String::from("LOCK TABLE");
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> BridgeCtx<'_, B, P> {
  /// Nested DDL bypasses statement dispatch. Lock the resolved table once,
  /// with the caller's PID and without publishing a separate descriptor bump.
  pub(in crate::sql) async fn lock_type_change(&self, meta: &TableMeta) -> PgResult<()> {
    if self.backend_pid <= 0 {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "a type change requires a session-owned table lock",
      ));
    }
    let session = u64::try_from(self.backend_pid).unwrap_or(0);
    let key = (meta.org_id.get(), meta.db_id.get(), meta.table_id.get());
    let mode = mode_rank(TableLockMode::AccessExclusive);
    if local_has_mode(&self.engine.cluster.table_locks, session, key, mode) {
      return Ok(());
    }
    acquire_lock(
      self.engine,
      LockAcquireReq {
        org_id: key.0,
        db_id: key.1,
        session,
        table_id: key.2,
        mode,
        nowait: false,
        rel_name: meta.name.as_str(),
        bump_strong_version: false,
      },
      arm_lock_budget(self.budget, self.lock_timeout_ms),
      Some(self.abort),
    )
    .await?;
    let dir = self.engine.catalog.dir.borrow();
    let current = dir.table_in(meta.org_id, meta.db_id, meta.schema_id, meta.name.as_str());
    if current.is_none_or(|entry| {
      entry.meta.table_id != meta.table_id
        || entry.meta.phys_table_id != meta.phys_table_id
        || entry.meta.table_version != meta.table_version
    }) {
      return Err(pg_error(
        "40001",
        "table changed while waiting for ALTER TABLE",
      ));
    }
    Ok(())
  }
}

/// Typed guard failure carrying whether autocommit retry without re-acquiring
/// locks is meaningful.
pub(in crate::sql) struct TableLockGuardFailure {
  pub diag: Box<PgDiag>,
  pub retryable: bool,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Validates held table-lock guards before statement execution, returning a
  /// structured failure indicating whether autocommit retry can converge.
  pub(in crate::sql) async fn guard_statement_table_locks_typed(
    &mut self,
    budget: TimeoutBudget,
  ) -> Result<(), TableLockGuardFailure> {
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
      if let Err(err) = check_schema_fence(&self.engine.backend, &fence, budget).await {
        restore_weak_guard_li(
          &self.engine.cluster.table_locks,
          session,
          &weak_key_li[idx..],
        );
        return Err(TableLockGuardFailure {
          diag: pg_error("40001", err.to_string()),
          retryable: false,
        });
      }
      self.engine.record_schema_fence_verified(&fence, now);
    }
    if guard_li.is_empty() {
      return Ok(());
    }
    if self.txn.shared.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await
        .map_err(|diag| TableLockGuardFailure {
          retryable: super::super::plan_run::is_retryable_autocommit_insert_diag(&diag),
          diag,
        })?;
      self.txn.shared = Some(SqlTxnOwner::new(txn));
    }
    let backend = self.engine.catalog.kv.backend();
    let guard_refs: Vec<&[u8]> = guard_li.iter().map(|(key, _)| key.as_slice()).collect();
    let deadline = budget
      .effective_deadline_checked()
      .map_err(|err| TableLockGuardFailure {
        diag: Box::new(err.to_diag()),
        retryable: false,
      })?;
    let raw_li = backend
      .batch_get(&guard_refs, None, deadline)
      .await
      .map_err(|err| {
        let diag = kv_diag(err);
        TableLockGuardFailure {
          retryable: super::super::plan_run::is_retryable_autocommit_insert_diag(&diag),
          diag,
        }
      })?;
    if raw_li.iter().any(Option::is_none) {
      return Err(TableLockGuardFailure {
        diag: pg_error("40001", "table lock holder was lost before commit"),
        retryable: false,
      });
    }
    Ok(())
  }

  /// Validates held table-lock guards before statement execution.
  pub(in crate::sql) async fn guard_statement_table_locks(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    self
      .guard_statement_table_locks_typed(budget)
      .await
      .map_err(|failure| failure.diag)
  }
}
