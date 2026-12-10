//! Table storage teardown, partition detach staging, and TRUNCATE execution.

use anydb_catalog::{commit_mutation_li_at, gc_task_key};
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_sysview::SetvalRequest;
use ihash::HashMap;

use super::{
  context::{DdlCtx, KeyPair, node_id_part_li, resolve_object_schema},
  prelude::*,
};
use crate::{
  engine::{EmbedCatalog, PRIV_TRUNCATE},
  sql::exec_bridge::check_one_table_priv,
};

#[inline(never)]
pub(super) async fn drop_one_table_in<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  let Some(embed) = engine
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

/// Every secondary index stored under one physical table.
///
/// Plain B-tree indexes live in [`TableMeta::index_li`]; GIN and HNSW indexes
/// are registered only in Tier-2 state, so both sources must be merged before
/// a Mode A scope can be destroyed range by range.
pub(super) fn physical_index_id_li<B: KvClient>(
  engine: &EngineCtx<B>,
  meta: &TableMeta,
) -> Vec<i64> {
  let table_id = meta.table_id.get();
  let mut out: Vec<i64> = meta
    .index_li
    .iter()
    .filter_map(|index| i64::try_from(index.index_id.get()).ok())
    .collect();
  for gin in engine.tier2.gin_snapshot_li_for_table(table_id) {
    if let Ok(id) = i64::try_from(gin.index_id)
      && !out.contains(&id)
    {
      out.push(id);
    }
  }
  for hnsw in engine.tier2.hnsw_snapshot_li_for_table(table_id) {
    if let Ok(id) = i64::try_from(hnsw.index_id)
      && !out.contains(&id)
    {
      out.push(id);
    }
  }
  out
}

/// Encoded key range of one dropped secondary index.
pub(super) fn index_gc_range(
  phys_table_id: i64,
  scope_id: Option<ScopeId>,
  index_id: i64,
) -> Option<KeyPair> {
  let range = index_scope_range(phys_table_id, index_id, scope_id);
  let start = match range.begin {
    KeyBound::Included(key) | KeyBound::Excluded(key) => key.to_vec(),
    KeyBound::Unbounded => return None,
  };
  let end = match range.end {
    KeyBound::Included(key) | KeyBound::Excluded(key) => key.to_vec(),
    KeyBound::Unbounded => return None,
  };
  (!start.is_empty() && !end.is_empty()).then_some((start, end))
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
  // Collect dependent object ids without mutating Tier-2 state, so a failed
  // storage commit leaves the in-memory catalog untouched.
  let policy_id_li = engine.tier2.policy_id_li_for_table(tid);
  let trigger_id_li = engine.tier2.trigger_id_li_for_table(tid);

  // `DdlExecutor::drop_table` queues every `physical_range_li` for Mode B tables
  // and `scope_range_li` for `embed.meta.index_li` on Mode A tables. Collect
  // any extra Mode A Tier-2 index ranges (GIN/HNSW not yet in `index_li`)
  // before the descriptor is removed so they are never orphaned.
  let mut extra_scope_range_li = Vec::new();
  if embed.meta.scope_id.is_some() {
    for index_id in physical_index_id_li(engine, &embed.meta) {
      let already_in_meta = embed
        .meta
        .index_li
        .iter()
        .any(|idx| i64::try_from(idx.index_id.get()).ok() == Some(index_id));
      if !already_in_meta
        && let Some(pair) = index_gc_range(embed.meta.phys_table_id, embed.meta.scope_id, index_id)
      {
        extra_scope_range_li.push(pair);
      }
    }
  }

  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  executor
    .drop_table(&embed.meta, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;

  // Evict local caches immediately after the descriptor drop commits and
  // converges, so a transient cleanup error cannot leave a dropped table live.
  engine.catalog.cache().remove(TableKey::new(
    auth.tenant_id,
    auth.db_id,
    schema_id,
    embed.meta.table_id,
  ));
  engine
    .acl
    .borrow_mut()
    .drop_table_acl(auth.tenant_id, auth.db_id, embed.meta.table_id);
  engine.dir.borrow_mut().drop_table_in(
    auth.tenant_id,
    auth.db_id,
    schema_id,
    embed.meta.name.as_str(),
  );
  engine.table_store.borrow_mut().remove(&embed.meta.table_id);
  engine
    .auto_id
    .0
    .invalidate_table(auth.tenant_id.get(), auth.db_id.get(), tid);
  let _ = engine.tier2.take_table_policy_id_li(tid);
  let _ = engine.tier2.take_table_trigger_id_li(tid);
  engine.tier2.drop_table_gin(tid);
  engine.tier2.drop_table_hnsw(tid);
  engine.tier2.drop_policy(tid, None);
  engine.tier2.drop_table_trigger(tid);

  for policy_id in policy_id_li {
    catalog_store::delete_policy_row(
      &engine.catalog,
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
      &engine.catalog,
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
    &engine.catalog,
    auth.tenant_id,
    auth.db_id,
    embed.meta.table_id,
    budget,
  )
  .await
  .map_err(engine_diag)?;
  if !extra_scope_range_li.is_empty() {
    enqueue_extra_gc(engine, auth, &embed.meta, extra_scope_range_li, budget).await?;
  }
  Ok(())
}

async fn enqueue_extra_gc<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
  range_li: Vec<KeyPair>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let backend = engine.kv_backend();
  let task_id = engine.tso.tso().await.map_err(store_diag)?;
  let start_ts = engine.tso.tso().await.map_err(store_diag)?;
  let mut task = GcTask::new(
    task_id,
    auth.tenant_id.get(),
    start_ts,
    meta.phys_table_id,
    meta.scope_id.map(ScopeId::get),
    range_li,
  );
  let gc_key = gc_task_key(task.tenant_id, task.task_id);
  let mutation_li = vec![
    MutationEntry::put(&gc_key, &task.encode().map_err(store_diag)?)
      .with_assertion(Assertion::NotExist),
  ];
  let commit_ts = commit_mutation_li_at(
    &backend,
    start_ts,
    mutation_li,
    &gc_key,
    budget,
    "internal_ddl",
  )
  .await
  .map_err(store_diag)?;
  task.drop_ts = commit_ts;
  if let Err(err) = GcQueue::new().finalise(&backend, &task, budget).await {
    log::warn!(
      "GC task {} stayed open after extra index cleanup committed: {err}",
      task.task_id
    );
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
        .dir
        .borrow()
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    });
    let meta = resolved
      .and_then(|(schema_id, name)| {
        engine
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
      let dir = engine.dir.borrow();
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
  let mut role_name_by_id: HashMap<RoleId, LocalHipStr<'static>> = HashMap::default();
  for role in &snapshot.role_li {
    role_name_by_id.insert(role.role_id, role.name.clone());
  }
  let role_member_li = snapshot
    .role_member_li
    .iter()
    .filter_map(|member| {
      Some((
        role_name_by_id.get(&member.role_id)?.clone(),
        role_name_by_id.get(&member.member_id)?.clone(),
      ))
    })
    .collect();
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
    let tid = next_meta.table_id.get();
    engine.catalog.cache().remove(TableKey::new(
      auth.tenant_id,
      auth.db_id,
      next_meta.schema_id,
      next_meta.table_id,
    ));
    engine.table_store.borrow_mut().remove(&next_meta.table_id);
    engine
      .auto_id
      .0
      .invalidate_table(auth.tenant_id.get(), auth.db_id.get(), tid);

    rebind_ext_after_truncate(engine, auth, executor.as_ref(), &mut next_meta, budget).await?;

    if let Some(slot) = engine.dir.borrow_mut().table_mut_in(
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
      engine.auto_id.0.invalidate_table(
        auth.tenant_id.get(),
        auth.db_id.get(),
        meta.table_id.get(),
      );
      let dir = engine.dir.borrow();
      for col in &meta.column_li {
        if col.dropped {
          continue;
        }
        let candidate = format!("{}_{}_seq", meta.name.as_str(), col.name.as_str());
        if let Some(entry) = dir.sequence_in(auth.tenant_id, auth.db_id, meta.schema_id, &candidate)
        {
          let key = (meta.schema_id, entry.meta.name.to_string(), entry.min_value);
          if !seq_reset_li.contains(&key) {
            seq_reset_li.push(key);
          }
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

pub(super) async fn rebind_ext_after_truncate<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  executor: &anydb_ddl::DdlExecutor<B>,
  meta: &mut TableMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let tid = meta.table_id.get();
  let mut gin_li = engine.tier2.gin_snapshot_li_for_table(tid);
  let mut hnsw_li = engine.tier2.hnsw_snapshot_li_for_table(tid);
  if gin_li.is_empty() && hnsw_li.is_empty() {
    return Ok(());
  }
  for gin in &mut gin_li {
    gin.phys_table_id = meta.phys_table_id;
  }
  for hnsw in &mut hnsw_li {
    hnsw.phys_table_id = meta.phys_table_id;
    hnsw.scope_id = meta.scope_id;
  }
  let (identity_col, fk_li) = engine
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, meta.table_id)
    .map_or((None, Vec::new()), |e| (e.identity_col, e.fk_li.clone()));
  let part_entry = engine
    .tier2
    .part_snapshot_for_table(auth.tenant_id, auth.db_id, tid);
  let ext_li =
    catalog_store::encode_table_ext(identity_col, &fk_li, part_entry.as_ref(), &gin_li, &hnsw_li);
  let outcome = executor
    .alter_table_with_ext(meta, &ext_li, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  meta.table_version = outcome.table_version;
  engine.catalog.cache().remove(TableKey::new(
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
