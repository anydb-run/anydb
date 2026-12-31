//! `TRUNCATE` storage swap orchestration and sequence/extension rebinding.

use anydb_autoid::{AutoIdKey, AutoIdKind};
use anydb_base::DatabaseId;
use anydb_exec::delete_stats_table;
use anydb_pg_sysview::SetvalRequest;
use anydb_spi_kv::KvStore;
use ihash::{HashSet, HashSetExt};

use super::super::{context::DdlCtx, prelude::*};
use crate::{
  auth::role_member_pair_li,
  engine::{OrgId, auto_id_key_for_column},
};

mod commit;
mod rebind;
mod target;

use commit::{SequenceResetPlan, TruncateCommitReq, commit_truncate_atomic};
use rebind::fire_truncate_trigger_li;
pub(crate) use rebind::rebind_ext_after_truncate;
use target::resolve_truncate_targets;

/// Largest watermark accepted by one auto-increment identifier domain.
fn auto_id_type_max(kind: AutoIdKind) -> i64 {
  match kind {
    AutoIdKind::Int2 => i16::MAX as i64,
    AutoIdKind::Int4 => i32::MAX as i64,
    AutoIdKind::Int8 => i64::MAX,
    _ => i64::MAX,
  }
}

/// Validates and collects all owned sequences that `RESTART IDENTITY` will
/// reset before any physical table swap is committed.
async fn prepare_sequence_resets<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  target_li: &[TableMeta],
  budget: TimeoutBudget,
) -> PgResult<Vec<SequenceResetPlan>> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  engine
    .ensure_db_loaded(org_id, db_id, budget)
    .await
    .map_err(engine_diag)?;
  let target_ids: HashSet<TableId> = target_li.iter().map(|t| t.table_id).collect();
  let mut seq_seen: HashSet<(SchemaId, String)> = HashSet::new();
  let mut seq_reset_li = Vec::new();
  let dir = engine.catalog.dir.borrow();
  for entry in dir.sequence_li(org_id, db_id) {
    let Some((table_id, col_id)) = entry.owned_by else {
      continue;
    };
    if !target_ids.contains(&table_id) {
      continue;
    }
    let name = entry.meta.name.to_string();
    if entry.meta.min_value > entry.meta.max_value {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!(
          "cannot restart identity sequence \"{name}\": invalid bounds {}..{}",
          entry.meta.min_value, entry.meta.max_value
        ),
      ));
    }
    if entry.meta.increment <= 0 {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!(
          "cannot restart identity sequence \"{name}\": increment {} must be positive",
          entry.meta.increment
        ),
      ));
    }
    if dir
      .sequence_in(org_id, db_id, entry.meta.schema_id, &name)
      .is_none()
    {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!("cannot restart identity sequence \"{name}\": missing catalog entry"),
      ));
    }
    if entry.meta.start < entry.meta.min_value || entry.meta.start > entry.meta.max_value {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!(
          "cannot restart identity sequence \"{name}\": start {} is out of bounds {}..{}",
          entry.meta.start, entry.meta.min_value, entry.meta.max_value
        ),
      ));
    }
    let (auto_key, auto_kind) = if entry.binds_column_auto_id {
      let owner = target_li
        .iter()
        .find(|target| target.table_id == table_id)
        .ok_or_else(|| {
          pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!("cannot restart identity sequence \"{name}\": owning table missing"),
          )
        })?;
      auto_id_key_for_column(owner, col_id).map_err(engine_diag)?
    } else {
      (
        AutoIdKey::column(org_id.get(), db_id.get(), 0, entry.meta.pg_oid.get()),
        AutoIdKind::Int8,
      )
    };
    let watermark = entry.meta.start.saturating_sub(1);
    if entry.meta.start > auto_id_type_max(auto_kind) {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!("cannot restart identity sequence \"{name}\": restart value exceeds column range"),
      ));
    }
    if !seq_seen.insert((entry.meta.schema_id, name.clone())) {
      continue;
    }
    let mut next_entry = entry.clone();
    next_entry.current_val = entry.meta.start;
    next_entry.called = false;
    next_entry.revision = entry.revision.saturating_add(1);
    seq_reset_li.push(SequenceResetPlan {
      schema_id: entry.meta.schema_id,
      name,
      entry: next_entry,
      auto_key,
      watermark,
    });
  }
  Ok(seq_reset_li)
}

/// Whether one column default expression calls `nextval(...)`.
fn default_is_nextval(col: &ColumnMeta) -> bool {
  let Some(OwnedDatum::Text(expr)) = col.default_val.as_ref() else {
    return false;
  };
  let lower = expr.as_str().to_ascii_lowercase();
  lower.match_indices("nextval").any(|(start, _)| {
    lower[start.saturating_add("nextval".len())..]
      .trim_start()
      .starts_with('(')
  })
}

/// Collects per-column identity keys not covered by an owned-sequence plan.
fn prepare_column_autoid_resets(
  exec_li: &[TableMeta],
  seq_reset_li: &[SequenceResetPlan],
) -> PgResult<Vec<AutoIdKey>> {
  let covered: HashSet<AutoIdKey> = seq_reset_li.iter().map(|plan| plan.auto_key).collect();
  let mut seen: HashSet<AutoIdKey> = HashSet::new();
  let mut col_autoid_li = Vec::new();
  for meta in exec_li {
    for col in &meta.column_li {
      if col.dropped {
        continue;
      }
      let is_identity = meta.identity_col == Some(col.col_id);
      if !is_identity && !default_is_nextval(col) {
        continue;
      }
      let (key, _) = auto_id_key_for_column(meta, col.col_id).map_err(engine_diag)?;
      if covered.contains(&key) || !seen.insert(key) {
        continue;
      }
      col_autoid_li.push(key);
    }
  }
  Ok(col_autoid_li)
}

/// Truncates one or more tables via O(1) physical identity swaps in one catalog
/// transaction after enforcing inherited `TRUNCATE` privileges, resolving
/// incoming foreign keys under `RESTRICT`/`CASCADE`, and validating owned
/// sequences prior to physical writes.
pub(crate) async fn exec_truncate<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  trunc: &TruncateStmt,
  bridge: Option<&BridgeCtx<'_, B, P>>,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    budget,
    ..
  } = *ctx;
  let snapshot = engine
    .org_snapshot(OrgId::new(auth.tenant_id.get()), budget)
    .await
    .map_err(engine_diag)?;
  let role_member_li = role_member_pair_li(&snapshot).to_vec();
  let cat = EmbedCatalog {
    role_li: snapshot.role_li.clone(),
    role_member_li,
    ..EmbedCatalog::default()
  };
  let backend_pid = ctx
    .temp_owner
    .and_then(|pid| i32::try_from(pid).ok())
    .unwrap_or_else(|| bridge.map_or(0, |b| b.backend_pid));
  let follow_fk = trunc.cascade || bridge.is_none_or(BridgeCtx::foreign_key_checks);
  let (target_li, exec_li) = resolve_truncate_targets(ctx, trunc, &cat, backend_pid, follow_fk)?;
  let (seq_reset_li, col_autoid_li) = if trunc.restart_identity {
    let seq_reset_li = prepare_sequence_resets(engine, auth, &target_li, budget).await?;
    let col_autoid_li = prepare_column_autoid_resets(&exec_li, &seq_reset_li)?;
    (seq_reset_li, col_autoid_li)
  } else {
    (Vec::new(), Vec::new())
  };
  if (!seq_reset_li.is_empty() || !col_autoid_li.is_empty()) && engine.store.split_system {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "TRUNCATE ... RESTART IDENTITY requires one shared catalog transaction",
    ));
  }
  fire_truncate_trigger_li(bridge, &target_li, TriggerTiming::Before).await?;
  let mut purge_plan_li = Vec::with_capacity(exec_li.len());
  for meta in &exec_li {
    purge_plan_li.push(
      engine
        .prepare_partition_child_shared_purge(auth, meta, budget)
        .await?,
    );
  }
  let outcome = commit_truncate_atomic(
    engine,
    auth,
    TruncateCommitReq {
      exec_li: &exec_li,
      seq_reset_li: &seq_reset_li,
      col_autoid_li: &col_autoid_li,
      cascade: trunc.cascade,
      restart_identity: trunc.restart_identity,
      budget,
    },
  )
  .await?;

  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let mut cleanup_err: Option<Box<PgDiag>> = outcome.barrier_err;
  for table in &outcome.table_li {
    let next_meta = &table.new_meta;
    engine
      .catalog
      .stats_cache
      .evict_phys_table(org_id, db_id, table.old_meta.phys_table_id);
    engine.catalog.kv.cache().remove(TableKey::new(
      org_id,
      db_id,
      next_meta.schema_id,
      next_meta.table_id,
    ));
    engine
      .catalog
      .table_store
      .borrow_mut()
      .remove(&next_meta.table_id);
    engine.catalog.auto_id.0.invalidate_table(
      auth.tenant_id.get(),
      auth.db_id.get(),
      next_meta.table_id.get(),
    );
    let mut dir = engine.catalog.dir.borrow_mut();
    if let Some(mut embed) = dir.table_by_id(org_id, db_id, next_meta.table_id).cloned() {
      embed.meta = next_meta.clone();
      dir.insert_table(org_id, db_id, next_meta.name.as_str().to_owned(), embed);
    }
    drop(dir);
    if let Err(diag) = rebind_ext_after_truncate(engine, auth, next_meta) {
      cleanup_err.get_or_insert(diag);
    }
  }
  for plan in &seq_reset_li {
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_sequence(org_id, db_id, plan.entry.clone());
    engine.catalog.auto_id.0.invalidate(plan.auto_key);
    engine.catalog.sys_id.invalidate(plan.auto_key);
    let req = SetvalRequest {
      org_id,
      db_id,
      schema_id: plan.schema_id,
      name: plan.name.clone(),
      value: plan.entry.meta.start,
      is_called: false,
    };
    engine
      .catalog
      .sequence
      .borrow_mut()
      .push_setval_done(req.clone());
    if let Some(bridge) = bridge {
      bridge.sequence.borrow_mut().push_setval_done(req);
    }
  }
  for &auto_key in &col_autoid_li {
    engine.catalog.auto_id.0.invalidate(auto_key);
    engine.catalog.sys_id.invalidate(auto_key);
  }
  for (idx, table) in outcome.table_li.iter().enumerate() {
    let old_meta = &table.old_meta;
    if let Some(Some((root_id, handle_li))) = purge_plan_li.get(idx)
      && let Err(diag) = engine
        .purge_partition_child_shared_indexes(auth, *root_id, handle_li, budget)
        .await
    {
      cleanup_err.get_or_insert(diag);
    }
    if let Err(err) = engine
      .delete_table_storage_usage(old_meta, auth, outcome.commit_ts, budget)
      .await
    {
      cleanup_err.get_or_insert_with(|| engine_diag(err));
    }
    if let Err(err) = delete_stats_table(
      &engine.catalog.kv,
      org_id,
      db_id,
      old_meta.phys_table_id,
      budget,
    )
    .await
    {
      cleanup_err.get_or_insert_with(|| store_diag(err));
    }
  }
  if let Some(diag) = cleanup_err {
    return Err(diag);
  }
  fire_truncate_trigger_li(bridge, &target_li, TriggerTiming::After).await?;
  Ok(())
}
