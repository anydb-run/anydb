//! Atomic multi-table physical swap and owned-sequence reset commit.

use anydb_autoid::{AutoIdKey, AutoIdSlot};
use anydb_base::{DatabaseId, hlc_to_tso_u64, now_ms};
use anydb_catalog::{
  Catalog, CatalogMutation, Error as CatalogError, SchemaDiff, SchemaDiffKind, SchemaVer,
  SchemaVerState, autoid_key, commit_txn_mutations, gc_task_open_key, is_cas_conflict, obj_key,
  schema_diff_key, schema_ver_key, seq_key,
};
use anydb_ddl::{GcQueue, GcTask, SchemaEpoch, physical_range_li};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond};
use anydb_spi_type::DeadlineMs;
use anydb_store::ssi_table_range;
use catalog_store::codec::encode_seq_payload;
use log::warn;
use ordkey::next_key;

use super::super::super::prelude::*;
use crate::sql::exec_bridge::kv_diag;

/// Retries one atomic truncate commit before surfacing a CAS conflict.
const TRUNCATE_CAS_RETRY_CNT: u32 = 8;

/// Validated reset target of one sequence owned by a truncated table.
pub(super) struct SequenceResetPlan {
  /// Schema owning the sequence.
  pub(super) schema_id: SchemaId,
  /// Sequence name.
  pub(super) name: String,
  /// Sequence entry carrying the new durable cursor.
  pub(super) entry: SequenceEntry,
  /// Distributed allocator key bound to this sequence.
  pub(super) auto_key: AutoIdKey,
  /// Watermark written so the next allocation returns `entry.meta.start`.
  pub(super) watermark: i64,
}

/// One table whose physical identity is swapped by the atomic truncate commit.
pub(super) struct TruncatedTable {
  /// Descriptor observed before the commit, used for retired storage cleanup.
  pub(super) old_meta: TableMeta,
  /// Descriptor published by the commit.
  pub(super) new_meta: TableMeta,
}

/// Committed result shared by every table and owned sequence of one `TRUNCATE`.
pub(super) struct TruncateCommitOutcome {
  /// Commit timestamp of the single catalog transaction.
  pub(super) commit_ts: u64,
  /// Published table descriptors in target order.
  pub(super) table_li: Vec<TruncatedTable>,
  /// Post-commit schema barrier error deferred until local caches sync.
  pub(super) barrier_err: Option<Box<PgDiag>>,
}

/// Appends the raw auto-id watermark and reset marker to `mutation_li`.
async fn push_autoid_reset_mutations(
  txn: &impl KvTxn,
  auto_key: AutoIdKey,
  watermark: i64,
  deadline: Option<DeadlineMs>,
  mutation_li: &mut Vec<CatalogMutation>,
) -> PgResult<()> {
  let raw_auto_key = autoid_key(
    auto_key.org_id(),
    auto_key.db_id(),
    auto_key.kind(),
    auto_key.object_id(),
    auto_key.sub_id(),
  );
  let marker_key = autoid_key(
    auto_key.org_id(),
    auto_key.db_id(),
    auto_key.kind(),
    auto_key.object_id(),
    auto_key.sub_id() | AutoIdSlot::RESET_MARKER_BIT,
  );
  let seen = txn.get(&raw_auto_key, deadline).await.map_err(kv_diag)?;
  let cond = if seen.is_some() {
    WriteCond::IfPresent
  } else {
    WriteCond::IfAbsent
  };
  let bytes = watermark.to_be_bytes();
  mutation_li.push(CatalogMutation::put(&raw_auto_key, &bytes).with_cond(cond));
  mutation_li.push(CatalogMutation::put(&marker_key, &bytes));
  Ok(())
}

/// Input parameters for [`commit_truncate_atomic`].
pub(super) struct TruncateCommitReq<'a> {
  /// Target tables participating in the atomic physical swap.
  pub(super) exec_li: &'a [TableMeta],
  /// Owned sequences whose durable cursors reset alongside the swap.
  pub(super) seq_reset_li: &'a [SequenceResetPlan],
  /// Distributed column auto-id keys whose watermarks reset alongside the swap.
  pub(super) col_autoid_li: &'a [AutoIdKey],
  /// Whether `CASCADE` was requested.
  pub(super) cascade: bool,
  /// Whether `RESTART IDENTITY` was requested.
  pub(super) restart_identity: bool,
  /// Execution timeout budget.
  pub(super) budget: TimeoutBudget,
}

/// Swaps every physical table identity and resets every planned sequence in one
/// catalog transaction so partial `TRUNCATE` state never becomes visible.
pub(super) async fn commit_truncate_atomic<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  req: TruncateCommitReq<'_>,
) -> PgResult<TruncateCommitOutcome> {
  let TruncateCommitReq {
    exec_li,
    seq_reset_li,
    col_autoid_li,
    cascade,
    restart_identity,
    budget,
  } = req;
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  if exec_li.is_empty() && seq_reset_li.is_empty() && col_autoid_li.is_empty() {
    return Ok(TruncateCommitOutcome {
      commit_ts: 0,
      table_li: Vec::new(),
      barrier_err: None,
    });
  }
  // `SYS_AUTOID` lives on the control-plane backend while catalog rows live on
  // the data-plane backend. Separate stores have no common transaction, so an
  // atomic owned-sequence reset cannot be promised and is rejected before any
  // irreversible write.
  if engine.store.split_system && (!seq_reset_li.is_empty() || !col_autoid_li.is_empty()) {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "TRUNCATE ... RESTART IDENTITY requires one shared catalog transaction",
    ));
  }
  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let now = now_ms();
  let mut new_phys_li = Vec::with_capacity(exec_li.len());
  for _ in exec_li {
    new_phys_li.push(
      engine
        .reserve_database_phys_table_id(org_id, db_id, now, budget)
        .await
        .map_err(engine_diag)?,
    );
  }
  let mut task_id_li = Vec::with_capacity(exec_li.len());
  for _ in exec_li {
    let raw = engine
      .catalog
      .sys_id
      .next_gc_task_id(now, budget)
      .await
      .map_err(|err| engine_diag(err.into()))?;
    let task_id = u64::try_from(raw).map_err(|_| {
      pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "GC task identifier overflow",
      )
    })?;
    task_id_li.push(task_id);
  }
  let mut retry = 0_u32;
  loop {
    let deadline = budget
      .effective_deadline_checked()
      .map_err(|err| engine_diag(err.into()))?;
    let backend = engine.catalog.kv.backend();
    let txn = backend.begin(deadline).await.map_err(kv_diag)?;
    let start_ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(engine_diag(err.into()));
      }
    };
    let prep: PgResult<_> = async {
      let ver_key = schema_ver_key(org_id.get(), db_id.get());
      let ver_raw = txn.get(&ver_key, deadline).await.map_err(kv_diag)?;
      let state = SchemaVerState::decode(ver_raw.as_deref()).map_err(catalog_diag)?;
      let mut current_li = Vec::with_capacity(exec_li.len());
      for meta in exec_li {
        let key = obj_key(
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        );
        let Some(raw) = txn.get(&key, deadline).await.map_err(kv_diag)? else {
          return Err(pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            format!(
              "table \"{}\" disappeared before truncate",
              meta.name.as_str()
            ),
          ));
        };
        let (current, ext_li, stored_epoch) =
          TableMeta::decode_with_ext_epoch(&raw).map_err(catalog_diag)?;
        if current.phys_table_id != meta.phys_table_id {
          return Err(pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            "concurrent ddl changed the physical table identity",
          ));
        }
        if current.table_version != meta.table_version {
          return Err(pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            "concurrent ddl changed the table descriptor",
          ));
        }
        current_li.push((current, ext_li, stored_epoch));
      }
      let stored_epoch = current_li
        .iter()
        .map(|(_, _, epoch)| *epoch)
        .max()
        .unwrap_or(0);
      let next_epoch = engine
        .db_epoch(org_id, db_id)
        .max(executor.catalog_epoch(org_id, db_id))
        .max(stored_epoch)
        .max(1);
      let base_version = state
        .db_ver
        .map_or(1, |db_ver| db_ver.version.saturating_add(1));
      let mut mutation_li = Vec::new();
      let mut table_li = Vec::with_capacity(exec_li.len());
      let mut task_li = Vec::with_capacity(exec_li.len());
      for (idx, (meta, (current, ext_li, _))) in exec_li.iter().zip(current_li).enumerate() {
        let old_phys = current.phys_table_id;
        let new_phys = new_phys_li.get(idx).copied().ok_or_else(|| {
          pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            "missing replacement physical table identity",
          )
        })?;
        let mut next = current;
        next.table_version = next.table_version.saturating_add(1);
        next.phys_table_id = new_phys;
        let obj = obj_key(
          next.org_id.get(),
          next.db_id.get(),
          next.schema_id.get(),
          next.table_id.get(),
        );
        let encoded = next
          .encode_with_ext(next_epoch, &ext_li)
          .map_err(catalog_diag)?;
        mutation_li.push(CatalogMutation::put(&obj, &encoded).with_cond(WriteCond::IfPresent));
        let task_id = task_id_li.get(idx).copied().ok_or_else(|| {
          pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            "missing GC task identifier",
          )
        })?;
        let mut task = GcTask::new(
          task_id,
          next.org_id.get(),
          start_ts,
          old_phys,
          physical_range_li(old_phys),
        );
        task.stamp_keyspace(executor.keyspace(), executor.keyspace_slot());
        let open_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
        let task_raw = task.encode().map_err(|err| engine_diag(err.into()))?;
        mutation_li.push(CatalogMutation::put(&open_key, &task_raw).with_cond(WriteCond::IfAbsent));
        let version = base_version.saturating_add(idx as u64);
        let payload =
          Catalog::<B>::encode_truncate_diff_payload(&next, old_phys, cascade, restart_identity);
        let diff = SchemaDiff {
          version,
          kind: SchemaDiffKind::Alter,
          org_id,
          db_id,
          schema_id: next.schema_id,
          old_schema_id: None,
          table_id: next.table_id,
          old_table_id: None,
          payload,
        };
        let diff_key = schema_diff_key(org_id.get(), db_id.get(), version);
        let diff_raw = diff.encode().map_err(catalog_diag)?;
        mutation_li.push(CatalogMutation::put(&diff_key, &diff_raw).with_cond(WriteCond::IfAbsent));
        table_li.push(TruncatedTable {
          old_meta: meta.clone(),
          new_meta: next,
        });
        task_li.push(task);
      }
      if !exec_li.is_empty() {
        let last_version = base_version.saturating_add((exec_li.len() - 1) as u64);
        let ver = SchemaVer {
          version: last_version,
          updated_ts_ms: start_ts,
        };
        let cond = if state.db_ver.is_some() {
          WriteCond::IfPresent
        } else {
          WriteCond::IfAbsent
        };
        mutation_li.push(CatalogMutation::put(&ver_key, &ver.encode()).with_cond(cond));
      }
      for plan in seq_reset_li {
        let seq_oid = u64::from(plan.entry.meta.pg_oid.get());
        let seq_obj_key = seq_key(org_id.get(), db_id.get(), plan.schema_id.get(), seq_oid);
        let seq_raw = txn.get(&seq_obj_key, deadline).await.map_err(kv_diag)?;
        if seq_raw.is_none() {
          return Err(pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!(
              "cannot restart identity sequence \"{}\": missing catalog entry",
              plan.name
            ),
          ));
        }
        let obj = catalog_store::meta_obj(
          catalog_store::MetaKey {
            org_id,
            db_id,
            schema_id: plan.schema_id,
            object_id: seq_oid,
          },
          plan.entry.meta.name.as_str(),
          plan.entry.meta.pg_oid.get(),
          encode_seq_payload(&plan.entry),
        );
        let obj_raw = obj.encode().map_err(catalog_diag)?;
        mutation_li
          .push(CatalogMutation::put(&seq_obj_key, &obj_raw).with_cond(WriteCond::IfPresent));
        push_autoid_reset_mutations(
          &txn,
          plan.auto_key,
          plan.watermark,
          deadline,
          &mut mutation_li,
        )
        .await?;
      }
      for &auto_key in col_autoid_li {
        push_autoid_reset_mutations(&txn, auto_key, 0, deadline, &mut mutation_li).await?;
      }
      Ok((mutation_li, table_li, task_li, next_epoch))
    }
    .await;
    let (mutation_li, table_li, task_li, next_epoch) = match prep {
      Ok(ok) => ok,
      Err(diag) => {
        let _ = txn.rollback().await;
        return Err(diag);
      }
    };
    match commit_txn_mutations(backend, txn, mutation_li, budget).await {
      Ok(commit_ts) => {
        let queue = GcQueue::new();
        let gc_backend = engine.kv_backend();
        for mut task in task_li {
          task.drop_ts = commit_ts;
          if let Err(err) = queue.finalise(&gc_backend, &task, budget).await {
            warn!(
              "GC task {} stayed open after truncate committed: {err}",
              task.task_id
            );
          }
        }
        let mut barrier_err = None;
        if !table_li.is_empty() {
          let fence = SchemaEpoch {
            org_id,
            db_id,
            epoch: commit_ts,
          };
          let abort_source = AbortSource::new();
          let abort = abort_source.token();
          if let Err(err) = executor
            .schema_barrier_with_local_commit(fence, budget, &abort)
            .await
          {
            barrier_err = Some(engine_diag(err.into()));
          }
          for table in &table_li {
            purge_ssi_range(engine, table.old_meta.phys_table_id, budget).await;
          }
        }
        engine.advance_db_epoch(org_id, db_id, next_epoch);
        return Ok(TruncateCommitOutcome {
          commit_ts,
          table_li,
          barrier_err,
        });
      }
      Err(CatalogError::Kv(kv)) if is_cas_conflict(&kv) && retry < TRUNCATE_CAS_RETRY_CNT => {
        retry = retry.saturating_add(1);
        hio_exec::maybe_yield().await;
      }
      Err(err) => return Err(catalog_diag(err)),
    }
  }
}

/// Removes every SSI range-epoch key of one retired physical table in batches.
async fn purge_ssi_range<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  phys_table_id: i64,
  budget: TimeoutBudget,
) {
  const SSI_DELETE_PAGE: usize = 1_024;
  let (begin, end) = ssi_table_range(phys_table_id).to_kv_bounds();
  let mut cursor = begin;
  loop {
    let deadline = match budget.effective_deadline_checked() {
      Ok(deadline) => deadline,
      Err(err) => {
        warn!("SSI epochs of truncated table {phys_table_id} stayed for GC: {err}");
        return;
      }
    };
    let backend = engine.kv_backend();
    let txn = match backend.begin(deadline).await {
      Ok(txn) => txn,
      Err(err) => {
        warn!("SSI epochs of truncated table {phys_table_id} stayed for GC: {err}");
        return;
      }
    };
    let page = match txn
      .scan(
        &KeyRange::forward(cursor.clone(), end.clone(), SSI_DELETE_PAGE),
        deadline,
      )
      .await
    {
      Ok(page) => page,
      Err(err) => {
        let _ = txn.rollback().await;
        warn!("SSI epochs of truncated table {phys_table_id} stayed for GC: {err}");
        return;
      }
    };
    let full_page = page.len() == SSI_DELETE_PAGE;
    let last = page.last().map(|pair| pair.key.clone());
    if page.is_empty() {
      let _ = txn.rollback().await;
      break;
    }
    let mutation_li: Vec<CatalogMutation> = page
      .into_iter()
      .map(|pair| CatalogMutation::delete(&pair.key))
      .collect();
    if let Err(err) = commit_txn_mutations(&backend, txn, mutation_li, budget).await {
      warn!("SSI epochs of truncated table {phys_table_id} stayed for GC: {err}");
      return;
    }
    if !full_page {
      break;
    }
    let Some(last_key) = last else {
      break;
    };
    let next = next_key(&last_key);
    if (!end.is_empty() && next >= end) || next <= cursor {
      break;
    }
    cursor = next;
  }
}
