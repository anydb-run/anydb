//! Shared HNSW rekey helpers for primary-key transitions.

use anydb_base::{DatabaseId, OrgId};
use anydb_catalog::hnsw_intent_key;
use anydb_index::NodeWrite;
use anydb_spi_tenant::TenantPlaneSpi;

use super::{
  rekey::{HNSW_FLUSH_BATCH, RekeyCtx},
  *,
};
use crate::sql::dml_host::clear_hnsw_intent_li;

/// Root table descriptor owning shared HNSW indexes of a table or partition.
fn hnsw_root_meta(
  engine: &EngineCtx<impl KvStore + Clone + 'static, impl TenantPlaneSpi + 'static>,
  meta: &TableMeta,
) -> TableMeta {
  let tier2 = &engine.tier2;
  let (org_id, db_id) = (meta.org_id, meta.db_id);
  let mut root = meta.clone();
  for _ in 0..64 {
    let Some(parent_id) = tier2.parent_of_child(org_id, db_id, root.table_id) else {
      break;
    };
    let parent = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(org_id, db_id, parent_id)
      .map(|embed| embed.meta.clone());
    let Some(parent) = parent else {
      break;
    };
    root = parent;
  }
  root
}

/// Maps a root HNSW column id to the matching column id on a leaf partition.
fn root_col_for_leaf(meta: &TableMeta, root: &TableMeta, col_id: ColId) -> Option<ColId> {
  if meta.table_id == root.table_id {
    return Some(col_id);
  }
  let name = root.column(col_id)?.name.as_str();
  meta
    .column_li
    .iter()
    .find(|col| !col.dropped && col.name.as_str() == name)
    .map(|col| col.col_id)
}

/// Whether the table or its owning partition root carries an HNSW index.
fn has_hnsw(
  engine: &EngineCtx<impl KvStore + Clone + 'static, impl TenantPlaneSpi + 'static>,
  meta: &TableMeta,
) -> bool {
  let root = hnsw_root_meta(engine, meta);
  root
    .index_li
    .iter()
    .any(|idx| matches!(idx.kind, IndexKind::Hnsw { .. }) && idx.state.maintains_write())
}

/// Rejects primary-key rekeys on HNSW-indexed tables inside explicit transactions.
pub(super) fn reject_explicit_hnsw_rekey<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  bridge: Option<&BridgeCtx<'_, B, P>>,
  old_meta: &TableMeta,
  new_meta: &TableMeta,
) -> PgResult<()> {
  let explicit = bridge.is_some_and(|bridge| bridge.explicit_txn);
  if explicit && (has_hnsw(engine, old_meta) || has_hnsw(engine, new_meta)) {
    return Err(pg_error(
      SQLSTATE_ACTIVE_SQL_TRANSACTION,
      "primary-key rekey on a table with an HNSW index cannot run inside a transaction block",
    ));
  }
  Ok(())
}

/// HNSW index identities owned by one table descriptor.
fn hnsw_index_id_li(meta: &TableMeta) -> Vec<u64> {
  meta
    .index_li
    .iter()
    .filter(|idx| matches!(idx.kind, IndexKind::Hnsw { .. }))
    .map(|idx| idx.index_id.get())
    .collect()
}

/// Marker key of one `(table, index, handle)` HNSW synchronization intent.
fn hnsw_marker_key(
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: u64,
  index_id: u64,
  handle: &Handle,
) -> Vec<u8> {
  let space = match handle {
    Handle::Int(_) => 0_u8,
    Handle::Common(_) => 1_u8,
  };
  let raw = handle.encode_handle();
  hnsw_intent_key(org_id.get(), db_id.get(), table_id, index_id, space, &raw)
}

/// All marker keys of one rekey across the table's owning root HNSW indexes.
fn hnsw_rekey_marker_li(
  engine: &EngineCtx<impl KvStore + Clone + 'static, impl TenantPlaneSpi + 'static>,
  org_id: OrgId,
  db_id: DatabaseId,
  meta: &TableMeta,
  handle_pair_li: &[(Handle, Handle)],
) -> Vec<Vec<u8>> {
  let root = hnsw_root_meta(engine, meta);
  let table_id = root.table_id.get();
  let index_id_li = hnsw_index_id_li(&root);
  let mut out = Vec::new();
  for index_id in index_id_li {
    for (old_handle, new_handle) in handle_pair_li {
      if old_handle == new_handle {
        continue;
      }
      out.push(hnsw_marker_key(
        org_id, db_id, table_id, index_id, old_handle,
      ));
      out.push(hnsw_marker_key(
        org_id, db_id, table_id, index_id, new_handle,
      ));
    }
  }
  out
}

/// Stages rekey recovery intents inside the main-table commit transaction.
pub(super) fn stage_rekey_hnsw_intent_li<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  txn: &mut SqlTxn<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
  handle_pair_li: &[(Handle, Handle)],
) -> PgResult<()> {
  let marker_li = hnsw_rekey_marker_li(
    engine,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    meta,
    handle_pair_li,
  );
  if marker_li.is_empty() {
    return Ok(());
  }
  let version = txn.start_ts().to_be_bytes();
  for key in marker_li {
    txn.put(&key, &version).map_err(store_diag)?;
  }
  Ok(())
}

/// Moves every HNSW graph node of a rekeyed table from its old handle to its
/// new handle.
///
/// The graph cannot join `SqlTxn`, so this runs after the base-table
/// transaction committed (and explicit transaction blocks are rejected before
/// rekeying). All old nodes are tombstoned before any new node is written so
/// crossed handles never remove a node written for another row.
pub(super) async fn rekey_hnsw_after_commit<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: RekeyCtx<'_, B, P>,
  row_li: &[ChildRowPair],
  handle_pair_li: &[(Handle, Handle)],
) -> PgResult<()> {
  let RekeyCtx {
    engine,
    auth,
    meta,
    budget,
  } = ctx;
  let root = hnsw_root_meta(engine, meta);
  let table_id = root.table_id.get();
  let target_set: HashSet<u64> = hnsw_index_id_li(&root).into_iter().collect();
  let mut key_li: Vec<(u64, u64)> = engine
    .tier2
    .hnsw_map
    .borrow()
    .iter()
    .filter(|((tid, iid), _)| *tid == table_id && target_set.contains(iid))
    .map(|(key, _)| *key)
    .collect();
  if key_li.is_empty() {
    return Ok(());
  }
  key_li.sort_unstable();
  let mut result: PgResult<()> = Ok(());
  for key in key_li {
    let Some((index, col_id)) = engine
      .tier2
      .hnsw_map
      .borrow()
      .get(&key)
      .map(|entry| (Rc::clone(&entry.index), entry.col_id))
    else {
      continue;
    };
    let mut index = index.lock().await;
    let step: PgResult<()> = async {
      for (old_handle, new_handle) in handle_pair_li {
        if old_handle == new_handle {
          continue;
        }
        if let Some(node) = index
          .node_of_handle(old_handle, budget)
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        {
          index
            .mark_tombstone(node, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
      }
      // Flush tombstones before binding new handles so old common-handle nodes
      // release their forward/reverse mapping rows before an implicit row id
      // claims the same numeric node id.
      while index
        .flush_delta(HNSW_FLUSH_BATCH, budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        > 0
      {}
      for ((_, val_li), (old_handle, new_handle)) in row_li.iter().zip(handle_pair_li) {
        if old_handle == new_handle {
          continue;
        }
        let Some(leaf_col_id) = root_col_for_leaf(meta, &root, col_id) else {
          continue;
        };
        let Some(vector) = val_li.iter().find_map(|(cid, val)| {
          if *cid != leaf_col_id {
            return None;
          }
          match val {
            OwnedDatum::Vector(vector) => Some(vector.as_slice()),
            _ => None,
          }
        }) else {
          continue;
        };
        let node = index
          .bind_node(new_handle, budget)
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        let write_li = [NodeWrite {
          node,
          vector,
          neighbor_li: &[],
        }];
        index
          .put_and_enqueue_batch(&write_li, budget)
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      }
      while index
        .flush_delta(HNSW_FLUSH_BATCH, budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        > 0
      {}
      Ok(())
    }
    .await;
    if let Err(err) = step {
      result = Err(err);
      break;
    }
  }
  if result.is_ok() {
    let marker_li = hnsw_rekey_marker_li(
      engine,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta,
      handle_pair_li,
    );
    clear_hnsw_intent_li(engine, &marker_li, budget).await?;
  }
  result
}
