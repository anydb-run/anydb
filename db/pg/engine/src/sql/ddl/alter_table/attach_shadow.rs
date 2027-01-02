//! Common pre-checks and shadow physical-table staging for `ATTACH PARTITION`.

use anydb_base::DatabaseId;
use anydb_catalog::{CatalogMutation, commit_txn_mutations, gc_task_open_key};
use anydb_ddl::{GcQueue, GcTask, physical_range_li};
use anydb_exec::encode_pk_handle_for_col_li;
use anydb_index::IndexSpec;
use anydb_spi_kv::WriteCond;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{EngineId, KeyspaceSlot};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::*;
use crate::{engine::OrgId, sql::ddl::acl_check};

/// Validates child ownership, lineage, persistence matching, identity absence,
/// and strict parent-to-child column compatibility for every `ATTACH PARTITION`.
pub(super) async fn check_attach_common<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &DdlCtx<'_, '_, B, P>,
  parent: &TableMeta,
  child: &TableMeta,
) -> PgResult<()> {
  acl_check::require_owner_or_inherited(
    ctx.engine,
    ctx.auth,
    child.owner,
    "table",
    &child.name,
    ctx.budget,
  )
  .await?;
  let (org, db) = (parent.org_id, parent.db_id);
  if let Some(existing_parent) = ctx.engine.tier2.parent_of_child(org, db, child.table_id) {
    if existing_parent == parent.table_id && parent.foreign_key_li.is_empty() {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_OBJECT,
        format!(
          "partition \"{}\" is already attached to \"{}\"",
          child.name, parent.name
        ),
      ));
    }
    return Err(pg_error(
      SQLSTATE_WRONG_OBJECT_TYPE,
      format!("relation \"{}\" is already a partition", child.name),
    ));
  }
  if parent.temporary != child.temporary || (child.temporary && child.schema_id != parent.schema_id)
  {
    return Err(pg_error(
      SQLSTATE_WRONG_OBJECT_TYPE,
      "partition persistence must match its parent",
    ));
  }
  if child.identity_col.is_some() {
    return Err(pg_error(
      "55000",
      "the new partition may not contain an identity column",
    ));
  }
  let mut child_col = HashMap::with_capacity(child.column_li.len());
  for col in child.column_li.iter().filter(|col| !col.dropped) {
    child_col.insert(col.name.as_str(), col);
  }
  for col in parent.column_li.iter().filter(|col| !col.dropped) {
    let Some(other) = child_col.remove(col.name.as_str()) else {
      let sqlstate = if col.not_null {
        SQLSTATE_INVALID_OBJECT_DEFINITION
      } else {
        "42804"
      };
      return Err(pg_error(
        sqlstate,
        format!(
          "child table \"{}\" is missing column \"{}\"",
          child.name, col.name
        ),
      ));
    };
    if col.pg_type != other.pg_type
      || col.typmod != other.typmod
      || col.elem_type != other.elem_type
      || col.enum_type_oid != other.enum_type_oid
    {
      return Err(pg_error(
        "42804",
        format!(
          "child table \"{}\" has different type for column \"{}\"",
          child.name, col.name
        ),
      ));
    }
    if col.attgenerated != other.attgenerated {
      return Err(pg_error(
        "42804",
        format!(
          r#"column "{}" of partition "{}" has a different generation kind"#,
          col.name, child.name
        ),
      ));
    }
  }
  if let Some(name) = child_col.keys().next() {
    return Err(pg_error(
      "42804",
      format!(r#"column "{name}" is not present in the partitioned table"#),
    ));
  }
  Ok(())
}

/// Parameters for [`populate_shadow_partition`].
pub(super) struct ShadowPopulateReq<'a> {
  pub(super) old_store: &'a TableStore,
  pub(super) shadow_meta: &'a mut TableMeta,
  pub(super) new_pk_col_li: Option<&'a [ColId]>,
  pub(super) row_li: &'a [ChildRowPair],
}

/// Allocates a shadow `phys_table_id` and writes all child rows plus every
/// B-Tree index entry (existing and newly inherited) before touching the catalog.
pub(super) async fn populate_shadow_partition<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  req: ShadowPopulateReq<'_>,
  budget: TimeoutBudget,
) -> PgResult<(i64, Vec<(Handle, Handle)>)> {
  let ShadowPopulateReq {
    old_store,
    shadow_meta,
    new_pk_col_li,
    row_li,
  } = req;
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let now_ms = tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?);
  let shadow_phys_id = engine
    .reserve_database_phys_table_id(org_id, db_id, now_ms, budget)
    .await
    .map_err(store_diag)?;
  shadow_meta.phys_table_id = shadow_phys_id;

  let shadow_store =
    TableStore::new(shadow_meta.clone(), handle_col(shadow_meta)).map_err(store_diag)?;
  let sec_specs: Vec<(String, bool, IndexSpec)> = shadow_meta
    .index_li
    .iter()
    .filter(|idx| idx.is_btree() && (!idx.key_col_li.is_empty() || idx.expr_raw.is_some()))
    .map(|idx| {
      Ok((
        idx.name.to_string(),
        idx.unique,
        compile_index_spec(shadow_meta, idx)?,
      ))
    })
    .collect::<PgResult<Vec<_>>>()?;

  let mut handle_pair_li = Vec::with_capacity(row_li.len());
  for (raw_key, val_li) in row_li {
    let old_handle = old_store.decode_row_handle(raw_key).map_err(store_diag)?;
    let new_handle = match new_pk_col_li {
      Some(pk_col_li) => {
        let mut pk_val_li = Vec::with_capacity(pk_col_li.len());
        for cid in pk_col_li {
          let val = val_li
            .iter()
            .find(|(id, _)| *id == *cid)
            .map(|(_, datum)| datum)
            .ok_or_else(|| {
              pg_error(
                SQLSTATE_INTERNAL_ERROR,
                "existing row is missing primary key column",
              )
            })?;
          pk_val_li.push(val);
        }
        encode_pk_handle_for_col_li(shadow_meta, pk_col_li, &pk_val_li).map_err(|err| {
          pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!("failed to encode primary key handle: {err}"),
          )
        })?
      }
      None => old_handle.clone(),
    };
    handle_pair_li.push((old_handle, new_handle));
  }

  let cfg = SqlTxnCfg::new()
    .with_keyspace_id(engine.store.keyspace.id())
    .with_budget(budget)
    .with_owner(Some(auth.principal_id.get()));
  let mut txn = SqlTxn::begin(engine.backend.clone(), cfg)
    .await
    .map_err(store_diag)?;
  txn.ensure_write_xid().await.map_err(store_diag)?;

  let mut seen_li: Vec<HashSet<Vec<u8>>> = sec_specs
    .iter()
    .map(|(_, unique, _)| {
      if *unique {
        HashSet::with_capacity(row_li.len())
      } else {
        HashSet::default()
      }
    })
    .collect();

  for ((_, val_li), (_, new_handle)) in row_li.iter().zip(&handle_pair_li) {
    shadow_store
      .insert(&mut txn, new_handle, val_li)
      .map_err(store_diag)?;
    if !sec_specs.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      for ((idx_name, unique, spec), seen) in sec_specs.iter().zip(&mut seen_li) {
        let Some(entry) = spec
          .entry(&idx_row, new_handle)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        else {
          continue;
        };
        if *unique
          && spec
            .value_is_strict_unique(&entry.value)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
          && !seen.insert(entry.key.clone())
        {
          return Err(pg_error(
            SQLSTATE_UNIQUE_VIOLATION,
            format!("could not create unique index \"{idx_name}\""),
          ));
        }
        txn.put(&entry.key, &entry.value).map_err(store_diag)?;
      }
    }
  }
  let outcome = txn.commit().await.map_err(store_diag)?;
  engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
  Ok((shadow_phys_id, handle_pair_li))
}

/// Schedules GC reclamation for an uncommitted shadow physical table range.
pub(super) async fn enqueue_shadow_gc<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  shadow_phys_id: i64,
  budget: TimeoutBudget,
) {
  let range_li = physical_range_li(shadow_phys_id);
  if range_li.is_empty() {
    return;
  }
  let Ok(task_id) = engine.store.tso.tso().await else {
    return;
  };
  let Ok(start_ts) = engine.store.tso.tso().await else {
    return;
  };
  let mut task = GcTask::new(
    task_id,
    auth.tenant_id.get(),
    start_ts,
    shadow_phys_id,
    range_li,
  );
  task.stamp_keyspace(&engine.store.keyspace, KeyspaceSlot::Engine(EngineId::PG));
  let Ok(encoded) = task.encode() else {
    return;
  };
  let gc_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
  let mutation_li = vec![CatalogMutation::put(&gc_key, &encoded).with_cond(WriteCond::IfAbsent)];
  let Ok(deadline) = budget.effective_deadline_checked() else {
    return;
  };
  let backend = engine.kv_backend();
  let Ok(txn) = backend.begin(deadline).await else {
    return;
  };
  let Ok(commit_ts) = commit_txn_mutations(&backend, txn, mutation_li, budget).await else {
    return;
  };
  task.drop_ts = commit_ts;
  if let Err(err) = GcQueue::new().finalise(&backend, &task, budget).await {
    log::warn!(
      "GC task {} stayed open after failed shadow attach cleanup: {err}",
      task.task_id
    );
  }
}
