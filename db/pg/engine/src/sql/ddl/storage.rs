//! Table storage teardown, partition detach staging, and TRUNCATE execution.

use anydb_autoid::AutoIdKey;
use anydb_kv::KvClient;
use anydb_sysview::SetvalRequest;

use super::{
  context::{DdlCtx, node_id_part_li, resolve_object_schema},
  prelude::*,
};
use crate::{
  auth::role_member_pair_li,
  engine::{EmbedCatalog, PRIV_TRUNCATE, auto_id_key_for_column},
  sql::exec_bridge::check_one_table_priv,
};

/// Storage table component of one table's column auto-id keys.
fn auto_id_table_key(meta: &TableMeta) -> PgResult<u64> {
  AutoIdKey::column_table_component(meta.table_id.get(), meta.phys_table_id)
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))
}

/// Removes one sequence's durable `SYS_AUTOID` row and resident windows.
pub(super) async fn remove_sequence_watermark<B: KvClient>(
  engine: &EngineCtx<B>,
  key: AutoIdKey,
  budget: TimeoutBudget,
) -> PgResult<()> {
  engine
    .catalog
    .auto_id
    .0
    .remove_budget(key, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  engine.catalog.sys_id.invalidate(key);
  Ok(())
}

#[inline(never)]
pub(super) async fn drop_one_table_in<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  let Some(embed) = engine
    .catalog
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, name)
    .cloned()
  else {
    return Ok(false);
  };
  drop_table_storage(engine, auth, schema_id, embed, budget).await?;
  Ok(true)
}

#[inline(never)]
pub(super) async fn drop_table_storage<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  embed: EmbedTable,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let tid = embed.meta.table_id.get();
  let table_key = auto_id_table_key(&embed.meta)?;
  // Collect dependent object ids without mutating Tier-2 state, so a failed
  // storage commit leaves the in-memory catalog untouched.
  let policy_id_li = engine.tier2.policy_id_li_for_table(tid);
  let trigger_id_li = engine.tier2.trigger_id_li_for_table(tid);
  // A `SERIAL`/identity sequence records its owning column, so dropping the
  // table also drops every sequence owned by it and never leaves an orphan
  // that points at a missing table. The durable watermark of each sequence is
  // removed together with its catalog row.
  let owned_seq_li: Vec<(SchemaId, LocalHipStr<'static>, u32, AutoIdKey)> = {
    let dir = engine.catalog.dir.borrow();
    let mut out = Vec::new();
    for entry in dir.sequence_li(auth.tenant_id, auth.db_id) {
      let Some((table_id, col_id)) = entry.owned_by else {
        continue;
      };
      if table_id != embed.meta.table_id {
        continue;
      }
      let key = if entry.binds_column_auto_id {
        auto_id_key_for_column(&embed.meta, col_id)
          .map_err(engine_diag)?
          .0
      } else {
        AutoIdKey::column(
          auth.tenant_id.get(),
          auth.db_id.get(),
          0,
          entry.meta.pg_oid.get(),
        )
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
      };
      out.push((
        entry.meta.schema_id,
        entry.meta.name.clone(),
        entry.meta.pg_oid.get(),
        key,
      ));
    }
    out
  };

  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  executor
    .drop_table(&embed.meta, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;

  // Evict local caches immediately after the descriptor drop commits and
  // converges, so a transient cleanup error cannot leave a dropped table live.
  engine.catalog.kv.cache().remove(TableKey::new(
    auth.tenant_id,
    auth.db_id,
    schema_id,
    embed.meta.table_id,
  ));
  engine
    .catalog
    .acl
    .borrow_mut()
    .drop_table_acl(auth.tenant_id, auth.db_id, embed.meta.table_id);
  engine.catalog.dir.borrow_mut().drop_table_in(
    auth.tenant_id,
    auth.db_id,
    schema_id,
    embed.meta.name.as_str(),
  );
  engine
    .catalog
    .table_store
    .borrow_mut()
    .remove(&embed.meta.table_id);
  engine
    .catalog
    .auto_id
    .0
    .invalidate_table(auth.tenant_id.get(), auth.db_id.get(), table_key);
  // The DDL executor purges the durable column rows by logical table id. An
  // embedded table keys them by physical id, so purge the exact component too.
  engine
    .catalog
    .auto_id
    .0
    .remove_table_budget(auth.tenant_id.get(), auth.db_id.get(), table_key, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let _ = engine.tier2.take_table_policy_id_li(tid);
  let _ = engine.tier2.take_table_trigger_id_li(tid);
  engine.tier2.drop_table_gin(tid);
  engine.tier2.drop_table_hnsw(tid);
  engine.tier2.drop_policy(tid, None);
  engine.tier2.drop_table_trigger(tid);

  for policy_id in policy_id_li {
    catalog_store::delete_policy_row(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      schema_id,
      policy_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
  }
  for trigger_id in trigger_id_li {
    catalog_store::delete_trigger_row(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      schema_id,
      trigger_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
  }
  catalog_store::delete_table_acl_li(
    &engine.catalog.kv,
    auth.tenant_id,
    auth.db_id,
    embed.meta.table_id,
    budget,
  )
  .await
  .map_err(engine_diag)?;
  for (seq_schema, seq_name, seq_oid, seq_key) in owned_seq_li {
    catalog_store::delete_sequence_row(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      seq_schema,
      seq_oid,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    engine.catalog.dir.borrow_mut().drop_sequence_in(
      auth.tenant_id,
      auth.db_id,
      seq_schema,
      &seq_name,
    );
    engine.catalog.sequence.borrow_mut().invalidate_seq(
      auth.tenant_id,
      auth.db_id,
      seq_schema,
      &seq_name,
    );
    remove_sequence_watermark(engine, seq_key, budget).await?;
  }
  Ok(())
}

/// Deletes every catalog and resident sequence owned by one dropped column.
pub(super) async fn drop_owned_sequence_li<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_id: TableId,
  col_id: ColId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let table_meta = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, table_id)
    .map(|table| table.meta.clone());
  let owned_seq_li: Vec<(SchemaId, LocalHipStr<'static>, u32, AutoIdKey)> = {
    let dir = engine.catalog.dir.borrow();
    let mut out = Vec::new();
    for entry in dir.sequence_li(auth.tenant_id, auth.db_id) {
      let Some((owner_table, owner_col)) = entry.owned_by else {
        continue;
      };
      if owner_table != table_id || owner_col != col_id {
        continue;
      }
      let key = if entry.binds_column_auto_id {
        match &table_meta {
          Some(meta) => auto_id_key_for_column(meta, col_id).map_err(engine_diag)?.0,
          None => {
            log::warn!(
              "table {} left the resident view before dropping sequence {}",
              table_id.get(),
              entry.meta.name.as_str()
            );
            AutoIdKey::column(
              auth.tenant_id.get(),
              auth.db_id.get(),
              0,
              entry.meta.pg_oid.get(),
            )
            .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
          }
        }
      } else {
        AutoIdKey::column(
          auth.tenant_id.get(),
          auth.db_id.get(),
          0,
          entry.meta.pg_oid.get(),
        )
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
      };
      out.push((
        entry.meta.schema_id,
        entry.meta.name.clone(),
        entry.meta.pg_oid.get(),
        key,
      ));
    }
    out
  };
  for (seq_schema, seq_name, seq_oid, seq_key) in owned_seq_li {
    catalog_store::delete_sequence_row(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      seq_schema,
      seq_oid,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    engine.catalog.dir.borrow_mut().drop_sequence_in(
      auth.tenant_id,
      auth.db_id,
      seq_schema,
      &seq_name,
    );
    engine.catalog.sequence.borrow_mut().invalidate_seq(
      auth.tenant_id,
      auth.db_id,
      seq_schema,
      &seq_name,
    );
    remove_sequence_watermark(engine, seq_key, budget).await?;
  }
  Ok(())
}

/// Persists a parent's partition snapshot without `table_name` before the
/// in-memory scheme is detached from the dropped child.
pub(super) async fn stage_partition_detach<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(parent_name) = engine
    .tier2
    .parent_of_child(auth.tenant_id, auth.db_id, table_name)
  else {
    return Ok(());
  };
  let parent = engine
    .catalog
    .dir
    .borrow()
    .table(auth.tenant_id, auth.db_id, &parent_name)
    .map(|entry| {
      (
        entry.meta.schema_id,
        entry.meta.table_id.get(),
        entry.meta.name.to_string(),
      )
    });
  let Some((parent_schema, parent_id, parent_name)) = parent else {
    return Ok(());
  };
  let Some(mut snapshot) =
    engine
      .tier2
      .part_snapshot_for_table(auth.tenant_id, auth.db_id, parent_id)
  else {
    return Ok(());
  };
  snapshot
    .child_li
    .retain(|(name, ..)| !name.eq_ignore_ascii_case(table_name));
  engine
    .persist_table_with_part(
      TableRef {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        schema_id: parent_schema,
        name: &parent_name,
      },
      Some(&snapshot),
      budget,
    )
    .await
    .map_err(store_diag)?;
  Ok(())
}

/// Truncates one or more tables via O(1) physical identity swap after enforcing
/// inherited `TRUNCATE` privileges, optionally resetting owned sequences and
/// auto-increment watermarks.
pub(super) async fn exec_truncate<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  trunc: &TruncateStmt,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    search_li,
    budget,
    ..
  } = *ctx;
  let mut target_meta_li: Vec<TableMeta> = Vec::new();
  let mut push_unique = |meta: TableMeta| {
    if !target_meta_li
      .iter()
      .any(|existing| existing.table_id == meta.table_id)
    {
      target_meta_li.push(meta);
    }
  };
  for id in arena.list_slice(trunc.table_li) {
    let part_li = node_id_part_li(arena, *id);
    let Some(tname) = part_li.last().cloned() else {
      continue;
    };
    let resolved = resolve_object_schema(engine, auth, &part_li, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    });
    let meta = resolved
      .and_then(|(schema_id, name)| {
        engine
          .catalog
          .dir
          .borrow()
          .table_in(auth.tenant_id, auth.db_id, schema_id, &name)
          .map(|e| e.meta.clone())
      })
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{tname}\" does not exist"),
        )
      })?;
    if engine
      .tier2
      .is_partitioned(auth.tenant_id, auth.db_id, &tname)
    {
      let parent_has_ext = !engine
        .tier2
        .gin_snapshot_li_for_table(meta.table_id.get())
        .is_empty()
        || !engine
          .tier2
          .hnsw_snapshot_li_for_table(meta.table_id.get())
          .is_empty();
      if parent_has_ext {
        push_unique(meta.clone());
      }
      let dir = engine.catalog.dir.borrow();
      for route in engine
        .tier2
        .partition_child_li(auth.tenant_id, auth.db_id, &tname)
      {
        if let Some(child) = dir.table(auth.tenant_id, auth.db_id, &route.child_name) {
          push_unique(child.meta.clone());
        }
      }
    } else {
      push_unique(meta);
    }
  }
  let snapshot = engine
    .tenant_snapshot(auth.tenant_id, budget)
    .await
    .map_err(engine_diag)?;
  let role_member_li = role_member_pair_li(&snapshot).to_vec();
  let cat = EmbedCatalog {
    role_li: snapshot.role_li.clone(),
    role_member_li,
    ..EmbedCatalog::default()
  };
  for meta in &target_meta_li {
    check_one_table_priv(engine, auth, Some(&cat), meta, PRIV_TRUNCATE)?;
  }

  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let mut updated_meta_li = Vec::with_capacity(target_meta_li.len());
  for meta in target_meta_li {
    let outcome = executor
      .truncate_table(&meta, budget)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    let mut next_meta = meta;
    next_meta.table_version = outcome.table_version;
    if let Some(new_phys) = outcome.new_phys_table_id {
      next_meta.phys_table_id = new_phys;
    }
    if let Some(new_scope) = outcome.new_scope_id {
      next_meta.scope_id = Some(ScopeId::new(new_scope));
    }
    let table_key = auto_id_table_key(&next_meta)?;
    engine.catalog.kv.cache().remove(TableKey::new(
      auth.tenant_id,
      auth.db_id,
      next_meta.schema_id,
      next_meta.table_id,
    ));
    engine
      .catalog
      .table_store
      .borrow_mut()
      .remove(&next_meta.table_id);
    engine
      .catalog
      .auto_id
      .0
      .invalidate_table(auth.tenant_id.get(), auth.db_id.get(), table_key);

    rebind_ext_after_truncate(engine, auth, &next_meta)?;

    if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
      auth.tenant_id,
      auth.db_id,
      next_meta.schema_id,
      next_meta.name.as_str(),
    ) {
      slot.meta = next_meta.clone();
    }
    updated_meta_li.push(next_meta);
  }

  if trunc.restart_identity {
    let mut seq_reset_li = Vec::new();
    for meta in &updated_meta_li {
      executor
        .restart_identity(meta, budget)
        .await
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      engine.catalog.auto_id.0.invalidate_table(
        auth.tenant_id.get(),
        auth.db_id.get(),
        auto_id_table_key(meta)?,
      );
      // Ownership is the single source of truth: a renamed table still resets
      // its identity sequences, while an unrelated same-named sequence with no
      // owner is left untouched.
      for (schema_id, seq_name, min_val) in engine
        .catalog
        .dir
        .borrow()
        .sequence_li(auth.tenant_id, auth.db_id)
        .filter(|entry| {
          entry
            .owned_by
            .is_some_and(|(table_id, _)| table_id == meta.table_id)
        })
        .map(|entry| {
          (
            entry.meta.schema_id,
            entry.meta.name.to_string(),
            entry.min_value,
          )
        })
        .collect::<Vec<_>>()
      {
        let key = (schema_id, seq_name, min_val);
        if !seq_reset_li.contains(&key) {
          seq_reset_li.push(key);
        }
      }
    }
    for (schema_id, seq_name, min_val) in seq_reset_li {
      engine
        .reset_sequence(
          &SetvalRequest {
            tenant_id: auth.tenant_id,
            db_id: auth.db_id,
            schema_id,
            name: seq_name,
            value: min_val,
            is_called: false,
          },
          budget,
        )
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
  }
  Ok(())
}

pub(super) fn rebind_ext_after_truncate<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
) -> PgResult<()> {
  let tid = meta.table_id.get();
  let gin_li = engine.tier2.gin_snapshot_li_for_table(tid);
  let hnsw_li = engine.tier2.hnsw_snapshot_li_for_table(tid);
  if gin_li.is_empty() && hnsw_li.is_empty() {
    return Ok(());
  }
  // The truncate swap already persisted the descriptor and its extension
  // payload. Re-encoding the same payload through a second CAS would only bump
  // the version again, so the cache invalidation below is all that remains.
  engine.catalog.kv.cache().remove(TableKey::new(
    auth.tenant_id,
    auth.db_id,
    meta.schema_id,
    meta.table_id,
  ));

  for gin in gin_li {
    let expression = meta
      .column(gin.col_id)
      .is_none_or(|c| c.pg_type != SqlType::TsVector);
    engine
      .tier2
      .register_gin_named(GinSpec {
        table_id: tid,
        index_id: gin.index_id,
        phys_table_id: meta.phys_table_id,
        scope_id: meta.scope_id,
        col_id: gin.col_id,
        tokenizer: gin.tokenizer,
        expression,
        index_name: gin.index_name,
      })
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }
  for hnsw in hnsw_li {
    let backend = engine.kv_backend();
    let kv_spec = KvHnsw {
      phys_table_id: meta.phys_table_id,
      index_id: IndexId::new(hnsw.index_id),
      scope_id: meta.scope_id,
    };
    let index = KvHnswIndex::new(backend, kv_spec, hnsw.metric, 4096)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    engine.tier2.register_hnsw_built(HnswBuiltReq {
      table_id: tid,
      index_id: hnsw.index_id,
      col_id: hnsw.col_id,
      metric: hnsw.metric,
      index_name: hnsw.index_name,
      index,
    });
  }
  Ok(())
}
