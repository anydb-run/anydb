//! Table storage teardown, partition detach staging, and TRUNCATE execution.

use anydb_sysview::SetvalRequest;
use ihash::HashMap;

use super::{
  context::{DdlCtx, KeyPair, SCAN_LIMIT, node_id_part_li, resolve_object_schema},
  prelude::*,
};
use crate::{
  engine::{EmbedCatalog, PRIV_TRUNCATE},
  sql::exec_bridge::check_one_table_priv,
};

#[inline(never)]
pub(super) async fn drop_one_table_in(
  engine: &EngineCtx,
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
pub(super) fn physical_index_id_li(engine: &EngineCtx, meta: &TableMeta) -> Vec<i64> {
  let table_id = meta.table_id.get();
  let mut out: Vec<i64> = meta
    .index_li
    .iter()
    .filter_map(|index| i64::try_from(index.index_id.get()).ok())
    .collect();
  for gin in engine.tier2.gin_snapshot_li_for_table(table_id) {
    if let Ok(id) = i64::try_from(gin.index_id) {
      out.push(id);
    }
  }
  for hnsw in engine.tier2.hnsw_snapshot_li_for_table(table_id) {
    if let Ok(id) = i64::try_from(hnsw.index_id) {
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
pub(super) async fn drop_table_storage(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  embed: EmbedTable,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let tid = embed.meta.table_id.get();
  // Collect dependent object ids without mutating Tier-2 state, so a failed
  // storage commit leaves the in-memory catalog untouched.
  let mut meta_del_li = Vec::new();
  for policy_id in engine.tier2.policy_id_li_for_table(tid) {
    meta_del_li.push((MetaKind::Policy, policy_id));
  }
  for trigger_id in engine.tier2.trigger_id_li_for_table(tid) {
    meta_del_li.push((MetaKind::Trigger, trigger_id));
  }
  // Queue every row and index range of the dropped table, including GIN and
  // HNSW indexes that live only in Tier-2 state, in the same transaction that
  // deletes the descriptor. A Mode B table is covered by one physical prefix;
  // a Mode A template needs one row range plus one range per index because the
  // scope datum follows a different marker.
  let index_id_li = physical_index_id_li(engine, &embed.meta);
  let range_li = match embed.meta.scope_id {
    Some(scope) => scope_range_li(embed.meta.phys_table_id, scope.get(), &index_id_li),
    None => physical_range_li(embed.meta.phys_table_id),
  };
  let task_id = engine.tso.tso().await.map_err(store_diag)?;
  let task = GcTask::new(
    task_id,
    auth.tenant_id.get(),
    0,
    embed.meta.phys_table_id,
    embed.meta.scope_id.map(|s| s.get()),
    range_li,
  );
  let committed = catalog_store::delete_table_with_gc(
    &engine.catalog,
    TableKey::new(auth.tenant_id, auth.db_id, schema_id, embed.meta.table_id),
    embed.meta.pg_oid,
    &meta_del_li,
    task,
    budget,
  )
  .await
  .map_err(engine_diag)?;
  catalog_store::delete_table_acl_li(
    &engine.catalog,
    auth.tenant_id,
    auth.db_id,
    embed.meta.table_id,
    budget,
  )
  .await
  .map_err(engine_diag)?;
  engine
    .acl
    .borrow_mut()
    .drop_table_acl(auth.tenant_id, auth.db_id, embed.meta.table_id);
  // Finalisation is stateless, so a local queue avoids holding the engine's
  // `RefCell` borrow across the storage round trip.
  if let Err(err) = GcQueue::new()
    .finalise(
      &engine.try_kv_backend().map_err(store_diag)?,
      &committed.task,
      budget,
    )
    .await
  {
    // The descriptor is gone; an open task is repaired by the next GC scan.
    log::warn!(
      "GC task {} stayed open after its DDL committed: {err}",
      committed.task.task_id
    );
  }
  // Storage committed, so the in-memory catalog can be updated safely.
  engine.dir.borrow_mut().drop_table_in(
    auth.tenant_id,
    auth.db_id,
    schema_id,
    embed.meta.name.as_str(),
  );
  engine.table_store.borrow_mut().remove(&embed.meta.table_id);
  let _ = engine.tier2.take_table_policy_id_li(tid);
  let _ = engine.tier2.take_table_trigger_id_li(tid);
  engine.tier2.drop_table_gin(tid);
  engine.tier2.drop_table_hnsw(tid);
  engine.tier2.drop_policy(tid, None);
  engine.tier2.drop_table_trigger(tid);
  Ok(())
}

/// Persists a parent's partition snapshot without `table_name` before the
/// in-memory scheme is detached from the dropped child.
pub(super) async fn stage_partition_detach(
  engine: &EngineCtx,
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

/// Truncates one or more tables after enforcing inherited `TRUNCATE` privileges
/// and optionally resets owned serial sequences.
pub(super) async fn exec_truncate(
  ctx: &DdlCtx<'_, '_>,
  txn: Option<Rc<Mutex<SqlTxn>>>,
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
  let Some(txn_rc) = txn else {
    return Err(internal("transaction missing for TRUNCATE"));
  };
  let mut target_meta_li = Vec::new();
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
      let dir = engine.dir.borrow();
      for route in engine
        .tier2
        .partition_child_li(auth.tenant_id, auth.db_id, &tname)
      {
        if let Some(child) = dir.table(auth.tenant_id, auth.db_id, &route.child_name) {
          target_meta_li.push(child.meta.clone());
        }
      }
    } else {
      target_meta_li.push(meta);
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
  let alloc = GinDocAllocator::new(engine.auto_id.as_ref());
  // Match the GIN allocator clock to the node TSO physical time.
  let now_ms = tso_physical_ms(engine.tso.tso().await.map_err(store_diag)?);
  let ctx = GinWriteCtx {
    tenant_id: auth.tenant_id,
    db_id: auth.db_id,
    now_ms,
    budget,
  };
  {
    let mut guard = txn_rc.lock().await;
    for meta in &target_meta_li {
      let handle = handle_col(meta);
      let store = TableStore::new(meta.clone(), handle).map_err(store_diag)?;
      let full_proj = store.full_projection();
      let pair_li = store
        .scan(&mut guard, None, None, SCAN_LIMIT, &full_proj)
        .await
        .map_err(store_diag)?;
      for (raw_key, _) in pair_li {
        let h = store.decode_row_handle(&raw_key).map_err(store_diag)?;
        store.delete(&mut guard, &h).await.map_err(store_diag)?;
        if let Some(op) = engine.tier2.gin_op_delete(meta.table_id.get(), &h) {
          let mut gin_store = TiKvGinStore::new(&mut guard);
          engine
            .tier2
            .gin_apply_op_li(&mut gin_store, &alloc, ctx, vec![op])
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
        }
      }
    }
  }
  if trunc.restart_identity {
    let mut seq_reset_li = Vec::new();
    {
      let dir = engine.dir.borrow();
      for meta in &target_meta_li {
        for col in &meta.column_li {
          if col.dropped {
            continue;
          }
          let candidate = format!("{}_{}_seq", meta.name.as_str(), col.name.as_str());
          if let Some(entry) =
            dir.sequence_in(auth.tenant_id, auth.db_id, meta.schema_id, &candidate)
          {
            let key = (meta.schema_id, entry.meta.name.to_string(), entry.min_value);
            if !seq_reset_li.contains(&key) {
              seq_reset_li.push(key);
            }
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
