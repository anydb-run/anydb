//! Table storage teardown and partition detach staging.

use super::{context::KeyPair, prelude::*};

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
  .map_err(store_diag)?;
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
