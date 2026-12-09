//! DML target row discovery and partition remapping.

use super::*;

/// One decoded DML candidate row together with its physical store handle.
pub(super) struct DmlTargetRow {
  pub(super) handle: Handle,
  pub(super) val_li: Vec<(ColId, OwnedDatum)>,
}

/// Inputs of one DML target scan.
pub(super) struct TargetFetchReq<'a> {
  pub(super) table: &'a TableMeta,
  pub(super) plan_ref: &'a PlanRef<'a>,
  pub(super) slot: &'a SlotValue,
  pub(super) filter_opt: Option<ExprId>,
  pub(super) allow_point_get: bool,
  pub(super) store_li: Vec<(String, TableMeta, TableStore)>,
  /// Statement timestamp used by constant bounds and predicates.
  pub(super) now_micro: i64,
}

pub(super) async fn load_dml_target_row_li(
  txn: &mut SqlTxn,
  req: TargetFetchReq<'_>,
) -> PgResult<Vec<DmlTargetRow>> {
  let TargetFetchReq {
    table,
    plan_ref,
    slot,
    filter_opt,
    allow_point_get,
    store_li,
    now_micro,
  } = req;
  if allow_point_get
    && store_li.len() == 1
    && let Some(filter) = filter_opt
    && let Some(handle_li) =
      extract_pk_point_handle_li(plan_ref, &[filter], table, None, slot, Some(now_micro))
  {
    let (_, src_meta, src_store) = store_li
      .into_iter()
      .next()
      .ok_or_else(|| internal("store missing"))?;
    let proj = src_store.full_projection();
    let fetched_li = src_store
      .batch_get(txn, &handle_li, &proj)
      .await
      .map_err(store_error_diag)?;
    return build_target_row_li_from_batch(table, &src_meta, handle_li, fetched_li);
  }
  if allow_point_get
    && store_li.len() == 1
    && let Some(filter) = filter_opt
    && let Some(range_li) = extract_dml_pk_range_li(plan_ref, filter, table, slot, Some(now_micro))
  {
    let (_, src_meta, src_store) = store_li
      .into_iter()
      .next()
      .ok_or_else(|| internal("store missing"))?;
    let proj = src_store.full_projection();
    let mut pair_li = Vec::new();
    for (start, stop) in range_li {
      let batch = src_store
        .scan(txn, start.as_deref(), stop.as_deref(), SCAN_LIMIT, &proj)
        .await
        .map_err(store_error_diag)?;
      pair_li.extend(batch);
    }
    return build_target_row_li_from_scan(table, &src_meta, &src_store, pair_li);
  }
  if allow_point_get
    && store_li.len() == 1
    && let Some(filter) = filter_opt
    && let Some(idx_pick) = select_dml_secondary_index(
      plan_ref,
      filter,
      table,
      &store_li[0].1,
      slot,
      Some(now_micro),
    )
  {
    let (_, src_meta, src_store) = store_li
      .into_iter()
      .next()
      .ok_or_else(|| internal("store missing"))?;
    if txn.isolation().is_serializable() {
      txn
        .track_epoch(src_meta.phys_table_id, src_meta.scope_id)
        .await
        .map_err(store_error_diag)?;
    }
    let spec = IndexSpec::from_meta(
      src_meta.tenant_id,
      src_meta.phys_table_id,
      src_meta.scope_id,
      &idx_pick.index,
      None,
      None,
    )
    .map_err(error_diag)?;
    let idx_pair_li = txn
      .scan(&idx_pick.start, &idx_pick.stop, SCAN_LIMIT)
      .await
      .map_err(store_error_diag)?;
    let mut handle_li = Vec::with_capacity(idx_pair_li.len());
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(idx_pair_li.len());
    for (key, value) in idx_pair_li {
      let decoded = spec
        .decode(&IndexEntry { key, value })
        .map_err(error_diag)?;
      if seen.insert(decoded.handle.encode_handle()) {
        handle_li.push(decoded.handle);
      }
    }
    if handle_li.is_empty() {
      return Ok(Vec::new());
    }
    let proj = src_store.full_projection();
    let fetched_li = src_store
      .batch_get(txn, &handle_li, &proj)
      .await
      .map_err(store_error_diag)?;
    return build_target_row_li_from_batch(table, &src_meta, handle_li, fetched_li);
  }
  let mut scanned = Vec::new();
  for (_, src_meta, src_store) in store_li {
    let proj = src_store.full_projection();
    let pair_li = src_store
      .scan(txn, None, None, SCAN_LIMIT, &proj)
      .await
      .map_err(store_error_diag)?;
    scanned.extend(build_target_row_li_from_scan(
      table, &src_meta, &src_store, pair_li,
    )?);
  }
  Ok(scanned)
}

type BatchRowLi = Vec<Option<Vec<(ColId, OwnedDatum)>>>;
type ScanPairLi = Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>;

fn build_target_row_li_from_batch(
  table: &TableMeta,
  src_meta: &TableMeta,
  handle_li: Vec<Handle>,
  fetched_li: BatchRowLi,
) -> PgResult<Vec<DmlTargetRow>> {
  let same_meta = src_meta.table_id == table.table_id;
  let mut out = Vec::with_capacity(fetched_li.len());
  for (handle, row_opt) in handle_li.into_iter().zip(fetched_li) {
    let Some(val_li) = row_opt else {
      continue;
    };
    let val_li = if same_meta {
      val_li
    } else {
      remap_row_if_needed(src_meta, table, &val_li)
    };
    out.push(DmlTargetRow { handle, val_li });
  }
  Ok(out)
}

fn build_target_row_li_from_scan(
  table: &TableMeta,
  src_meta: &TableMeta,
  src_store: &TableStore,
  pair_li: ScanPairLi,
) -> PgResult<Vec<DmlTargetRow>> {
  let mut out = Vec::with_capacity(pair_li.len());
  for (raw_key, val_li) in pair_li {
    let handle = src_store
      .decode_row_handle(&raw_key)
      .map_err(store_error_diag)?;
    let val_li = remap_row_if_needed(src_meta, table, &val_li);
    out.push(DmlTargetRow { handle, val_li });
  }
  Ok(out)
}
