//! Row rekeying for primary-key backfills.

use anydb_base::{DatabaseId, OrgId};
use anydb_fts::store::KvGinStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::{
  rekey_hnsw::{reject_explicit_hnsw_rekey, rekey_hnsw_after_commit, stage_rekey_hnsw_intent_li},
  resolve::scan_rows_with_ctx,
  *,
};
use crate::{engine, tier2::GinOp};

/// Nodes merged per bounded post-commit HNSW flush step.
pub(super) const HNSW_FLUSH_BATCH: usize = 256;

/// Shared engine, session and table context of one rekey operation.
pub(super) struct RekeyCtx<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(super) engine: &'a EngineCtx<B, P>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) meta: &'a TableMeta,
  pub(super) budget: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> Clone for RekeyCtx<'_, B, P> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> Copy for RekeyCtx<'_, B, P> {}

/// Rebuilds one GIN document's handle after a primary-key change.
///
/// All old handles are deleted before any new one is upserted so crossed
/// handles (a new handle equal to another row's old handle) never remove a
/// freshly written document.
async fn rekey_gin_in_txn<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: RekeyCtx<'_, B, P>,
  row_li: &[ChildRowPair],
  handle_pair_li: &[(Handle, Handle)],
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
  let RekeyCtx {
    engine,
    auth,
    meta,
    budget,
  } = ctx;
  let table_id = meta.table_id.get();
  let col_li = engine.tier2.gin_col_id_li(table_id);
  if col_li.is_empty() {
    return Ok(());
  }
  let mut op_li = Vec::with_capacity(handle_pair_li.len().saturating_mul(2));
  for (old_handle, new_handle) in handle_pair_li {
    if old_handle != new_handle {
      op_li.push(GinOp::Delete {
        table_id,
        handle: old_handle.clone(),
      });
    }
  }
  for ((_, val_li), (old_handle, new_handle)) in row_li.iter().zip(handle_pair_li) {
    if old_handle == new_handle {
      continue;
    }
    let mut text_li = Vec::new();
    for (cid, val) in val_li {
      if col_li.contains(cid)
        && let OwnedDatum::Text(text) = val
      {
        text_li.push((*cid, text.to_string()));
      }
    }
    if !text_li.is_empty() {
      op_li.push(GinOp::Upsert {
        table_id,
        handle: new_handle.clone(),
        text_li,
      });
    }
  }
  if op_li.is_empty() {
    return Ok(());
  }
  let tso_ms = tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?);
  let write_ctx = GinWriteCtx {
    org_id: engine::OrgId::new(auth.tenant_id.get()),
    db_id: DatabaseId::new(auth.db_id.get()),
    tso_ms,
    budget,
  };
  let alloc = GinDocAllocator::new(engine.catalog.auto_id.as_ref());
  let mut store = KvGinStore::new(txn);
  engine
    .tier2
    .gin_apply_op_li(&mut store, &alloc, write_ctx, op_li)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))
}

/// Rekeys child GIN and local HNSW indexes after an atomic shadow attach commits.
pub(in super::super) async fn rekey_shadow_ext_after_attach<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  meta: &TableMeta,
  row_li: &[ChildRowPair],
  handle_pair_li: &[(Handle, Handle)],
  budget: TimeoutBudget,
) -> PgResult<()> {
  if row_li.is_empty() || handle_pair_li.is_empty() {
    return Ok(());
  }
  let has_local_gin = !engine.tier2.gin_col_id_li(meta.table_id.get()).is_empty();
  if has_local_gin {
    let cfg = SqlTxnCfg::new()
      .with_keyspace_id(engine.store.keyspace.id())
      .with_budget(budget)
      .with_owner(Some(auth.principal_id.get()));
    let mut txn = SqlTxn::begin(engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    txn.ensure_write_xid().await.map_err(store_diag)?;
    rekey_gin_in_txn(
      RekeyCtx {
        engine,
        auth,
        meta,
        budget,
      },
      row_li,
      handle_pair_li,
      &mut txn,
    )
    .await?;
    let outcome = txn.commit().await.map_err(store_diag)?;
    engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
  }
  rekey_hnsw_after_commit(
    RekeyCtx {
      engine,
      auth,
      meta,
      budget,
    },
    row_li,
    handle_pair_li,
  )
  .await
}

pub(super) async fn rekey_rows_with_ctx<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  req: RekeyRowsReq<'_, '_, B, P>,
) -> PgResult<()> {
  let RekeyRowsReq {
    engine,
    auth,
    bridge,
    old_meta,
    old_store,
    new_meta,
    pk_col_li,
    row_li,
    budget,
  } = req;
  let new_store = TableStore::new(new_meta.clone(), handle_col(new_meta)).map_err(store_diag)?;
  let sec_spec_li = collect_btree_sec_specs(old_meta, new_meta)?;
  reject_explicit_hnsw_rekey(engine, bridge, old_meta, new_meta)?;
  if let Some(bridge) = bridge
    && bridge.explicit_txn
  {
    let mut txn = bridge.txn.lease().map_err(store_diag)?;
    apply_rekey_in_txn(
      engine,
      auth,
      budget,
      ApplyRekeyReq {
        old_store,
        new_meta,
        new_store: &new_store,
        pk_col_li,
        row_li,
        sec_spec_li: &sec_spec_li,
      },
      &mut txn,
    )
    .await?;
  } else {
    let cfg = SqlTxnCfg::new()
      .with_keyspace_id(engine.store.keyspace.id())
      .with_budget(budget)
      .with_owner(Some(auth.principal_id.get()));
    let mut eph = SqlTxn::begin(engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    let handle_pair_li = apply_rekey_in_txn(
      engine,
      auth,
      budget,
      ApplyRekeyReq {
        old_store,
        new_meta,
        new_store: &new_store,
        pk_col_li,
        row_li,
        sec_spec_li: &sec_spec_li,
      },
      &mut eph,
    )
    .await?;
    stage_rekey_hnsw_intent_li(engine, &mut eph, auth, new_meta, &handle_pair_li)?;
    let outcome = eph.commit().await.map_err(store_diag)?;
    engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
    rekey_hnsw_after_commit(
      RekeyCtx {
        engine,
        auth,
        meta: new_meta,
        budget,
      },
      row_li,
      &handle_pair_li,
    )
    .await?;
  }
  Ok(())
}

pub(in super::super) async fn rekey_back_to_implicit<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  bridge: Option<&BridgeCtx<'_, B, P>>,
  pk_meta: &TableMeta,
  implicit_meta: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  reject_explicit_hnsw_rekey(engine, bridge, pk_meta, implicit_meta)?;
  let pk_store = TableStore::new(pk_meta.clone(), handle_col(pk_meta)).map_err(store_diag)?;
  let implicit_store =
    TableStore::new(implicit_meta.clone(), handle_col(implicit_meta)).map_err(store_diag)?;
  let full_proj = pk_store.full_projection();
  let row_li = scan_rows_with_ctx(engine, bridge, &pk_store, &full_proj, budget).await?;
  if row_li.is_empty() {
    return Ok(());
  }
  let mut row_id_li = Vec::with_capacity(row_li.len());
  for _ in 0..row_li.len() {
    row_id_li.push(
      engine
        .alloc_row_id(implicit_meta.org_id, implicit_meta.db_id, budget)
        .await
        .map_err(store_diag)?,
    );
  }
  let sec_spec_li = collect_btree_sec_specs(pk_meta, implicit_meta)?;
  if let Some(bridge) = bridge
    && bridge.explicit_txn
  {
    let mut txn = bridge.txn.lease().map_err(store_diag)?;
    apply_rekey_back_in_txn(
      ApplyRekeyBackReq {
        ctx: RekeyCtx {
          engine,
          auth,
          meta: implicit_meta,
          budget,
        },
        pk_store: &pk_store,
        implicit_store: &implicit_store,
        row_li: &row_li,
        row_id_li: &row_id_li,
        sec_spec_li: &sec_spec_li,
      },
      &mut txn,
    )
    .await?;
  } else {
    let cfg = SqlTxnCfg::new()
      .with_keyspace_id(engine.store.keyspace.id())
      .with_budget(budget)
      .with_owner(Some(auth.principal_id.get()));
    let mut eph = SqlTxn::begin(engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    let handle_pair_li = apply_rekey_back_in_txn(
      ApplyRekeyBackReq {
        ctx: RekeyCtx {
          engine,
          auth,
          meta: implicit_meta,
          budget,
        },
        pk_store: &pk_store,
        implicit_store: &implicit_store,
        row_li: &row_li,
        row_id_li: &row_id_li,
        sec_spec_li: &sec_spec_li,
      },
      &mut eph,
    )
    .await?;
    stage_rekey_hnsw_intent_li(engine, &mut eph, auth, pk_meta, &handle_pair_li)?;
    let outcome = eph.commit().await.map_err(store_diag)?;
    engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
    rekey_hnsw_after_commit(
      RekeyCtx {
        engine,
        auth,
        meta: pk_meta,
        budget,
      },
      &row_li,
      &handle_pair_li,
    )
    .await?;
  }
  Ok(())
}

pub(super) struct ApplyRekeyBackReq<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  ctx: RekeyCtx<'a, B, P>,
  pk_store: &'a TableStore,
  implicit_store: &'a TableStore,
  row_li: &'a [ChildRowPair],
  row_id_li: &'a [i64],
  sec_spec_li: &'a [(IndexSpec, IndexSpec)],
}

pub(super) async fn apply_rekey_back_in_txn<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  req: ApplyRekeyBackReq<'_, B, P>,
  txn: &mut SqlTxn<B>,
) -> PgResult<Vec<(Handle, Handle)>> {
  let ApplyRekeyBackReq {
    ctx,
    pk_store,
    implicit_store,
    row_li,
    row_id_li,
    sec_spec_li,
  } = req;
  // Resolve all handles before touching storage so a malformed key cannot
  // leave earlier rows deleted.
  let mut handle_pair_li = Vec::with_capacity(row_li.len());
  for ((raw_key, _), row_id) in row_li.iter().zip(row_id_li.iter().copied()) {
    let old_handle = pk_store.decode_row_handle(raw_key).map_err(store_diag)?;
    handle_pair_li.push((old_handle, Handle::Int(row_id)));
  }
  // Delete every old row and old index entry before writing any new one. The
  // old and new physical tables can share the same `phys_table_id`, and the
  // new row handle of one row may equal the old handle of another row (for
  // example when primary keys cross the implicit row ids), so a single
  // delete-then-insert loop would remove the row or index entry written for a
  // previously processed row.
  txn.ensure_write_xid().await.map_err(store_diag)?;
  for ((_, val_li), (old_handle, _)) in row_li.iter().zip(&handle_pair_li) {
    let _ = pk_store.delete(txn, old_handle).await.map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      delete_sec_li(txn, &idx_row, old_handle, sec_spec_li)?;
    }
  }
  for ((_, val_li), (_, new_handle)) in row_li.iter().zip(&handle_pair_li) {
    implicit_store
      .insert(txn, new_handle, val_li)
      .map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      put_sec_li(txn, &idx_row, new_handle, sec_spec_li)?;
    }
  }
  rekey_gin_in_txn(ctx, row_li, &handle_pair_li, txn).await?;
  Ok(handle_pair_li)
}

pub(in super::super) fn collect_btree_sec_specs(
  old_meta: &TableMeta,
  new_meta: &TableMeta,
) -> PgResult<Vec<(IndexSpec, IndexSpec)>> {
  let mut sec_spec_li = Vec::new();
  for old_idx in &old_meta.index_li {
    if !old_idx.is_btree() || (old_idx.key_col_li.is_empty() && old_idx.expr_raw.is_none()) {
      continue;
    }
    if let Some(new_idx) = new_meta
      .index_li
      .iter()
      .find(|idx| idx.index_id == old_idx.index_id)
    {
      sec_spec_li.push((
        compile_index_spec(old_meta, old_idx)?,
        compile_index_spec(new_meta, new_idx)?,
      ));
    }
  }
  Ok(sec_spec_li)
}

pub(in super::super) async fn apply_rekey_in_txn<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  budget: TimeoutBudget,
  req: ApplyRekeyReq<'_>,
  txn: &mut SqlTxn<B>,
) -> PgResult<Vec<(Handle, Handle)>> {
  let ApplyRekeyReq {
    old_store,
    new_meta,
    new_store,
    pk_col_li,
    row_li,
    sec_spec_li,
  } = req;
  // Resolve every old and new handle before mutating storage, then delete all
  // source rows and index entries before inserting any destination row. A
  // destination handle can collide with an unprocessed source handle on a
  // shared `phys_table_id`; interleaving delete and insert would let a later
  // delete remove the row or index entry written for an earlier row.
  let mut handle_pair_li = Vec::with_capacity(row_li.len());
  for (raw_key, val_li) in row_li {
    let old_handle = old_store.decode_row_handle(raw_key).map_err(store_diag)?;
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
    let new_handle =
      encode_pk_handle_for_col_li(new_meta, pk_col_li, &pk_val_li).map_err(|err| {
        pg_error(
          SQLSTATE_INTERNAL_ERROR,
          format!("failed to encode primary key handle: {err}"),
        )
      })?;
    handle_pair_li.push((old_handle, new_handle));
  }
  txn.ensure_write_xid().await.map_err(store_diag)?;
  for ((_, val_li), (old_handle, _)) in row_li.iter().zip(&handle_pair_li) {
    let _ = old_store
      .delete(txn, old_handle)
      .await
      .map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      delete_sec_li(txn, &idx_row, old_handle, sec_spec_li)?;
    }
  }
  for ((_, val_li), (_, new_handle)) in row_li.iter().zip(&handle_pair_li) {
    new_store
      .insert(txn, new_handle, val_li)
      .map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      put_sec_li(txn, &idx_row, new_handle, sec_spec_li)?;
    }
  }
  rekey_gin_in_txn(
    RekeyCtx {
      engine,
      auth,
      meta: new_meta,
      budget,
    },
    row_li,
    &handle_pair_li,
    txn,
  )
  .await?;
  Ok(handle_pair_li)
}

fn delete_sec_li<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  idx_row: &IndexRow,
  old_handle: &Handle,
  sec_spec_li: &[(IndexSpec, IndexSpec)],
) -> PgResult<()> {
  for (old_spec, _) in sec_spec_li {
    if let Some(old_entry) = old_spec
      .entry(idx_row, old_handle)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
    {
      txn.delete(&old_entry.key).map_err(store_diag)?;
    }
  }
  Ok(())
}

fn put_sec_li<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  idx_row: &IndexRow,
  new_handle: &Handle,
  sec_spec_li: &[(IndexSpec, IndexSpec)],
) -> PgResult<()> {
  for (_, new_spec) in sec_spec_li {
    if let Some(new_entry) = new_spec
      .entry(idx_row, new_handle)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
    {
      txn
        .put(&new_entry.key, &new_entry.value)
        .map_err(store_diag)?;
    }
  }
  Ok(())
}
