//! DML target row discovery, partition remapping and pessimistic lock refresh.

use super::*;

/// One decoded DML candidate row together with its physical store handle.
pub(super) struct DmlTargetRow {
  pub(super) part_name: String,
  pub(super) store: TableStore,
  pub(super) handle: Handle,
  pub(super) val_li: Vec<(ColId, OwnedDatum)>,
  /// Row image fetched by the pessimistic lock of a point target.
  ///
  /// A single-key `READ COMMITTED` update locks and reads the row in one RPC,
  /// so the row image and its encoded old value are already available when the
  /// caller runs the assignments.
  pub(super) locked_raw: Option<Vec<u8>>,
}

/// Inputs of one DML target scan.
pub(super) struct TargetFetchReq<'a> {
  pub(super) table: &'a TableMeta,
  pub(super) plan_ref: &'a PlanRef<'a>,
  pub(super) slot: &'a SlotValue,
  pub(super) filter_opt: Option<ExprId>,
  pub(super) allow_point_get: bool,
  /// Lock and fetch a single-key point target in one RPC.
  pub(super) lock_point: bool,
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
    lock_point,
    store_li,
    now_micro,
  } = req;
  if allow_point_get
    && store_li.len() == 1
    && let Some(filter) = filter_opt
    && let Some(handle_li) =
      extract_pk_point_handle_li(plan_ref, &[filter], table, None, slot, Some(now_micro))
  {
    let (part_name, src_meta, src_store) = store_li
      .into_iter()
      .next()
      .ok_or_else(|| internal("store missing"))?;
    if lock_point && handle_li.len() == 1 {
      // A single-key point update in `READ COMMITTED` needs the current row
      // image and its lock. `get_for_update` returns both, so the statement
      // skips the separate snapshot pre-read and issues one RPC per row.
      let handle = handle_li
        .first()
        .cloned()
        .ok_or_else(|| internal("point handle missing"))?;
      let key = src_store.row_key(&handle);
      let Some(raw) = txn
        .get_for_update(&key, StoreLockStrength::Update, LockWait::Block)
        .await
        .map_err(store_diag)?
      else {
        return Ok(Vec::new());
      };
      let proj = src_store.full_projection();
      let val_li = src_store.decode(&raw, &proj).map_err(store_diag)?;
      let parent_val_li = remap_row_if_needed(&src_meta, table, &val_li);
      return Ok(vec![DmlTargetRow {
        part_name,
        store: src_store,
        handle,
        val_li: parent_val_li,
        locked_raw: Some(raw),
      }]);
    }
    let proj = src_store.full_projection();
    let fetched_li = src_store
      .batch_get(txn, &handle_li, &proj)
      .await
      .map_err(store_diag)?;
    return build_target_row_li_from_batch(&part_name, table, &src_meta, handle_li, fetched_li);
  }
  if allow_point_get
    && store_li.len() == 1
    && let Some(filter) = filter_opt
    && let Some(range_li) = extract_dml_pk_range_li(plan_ref, filter, table, slot, Some(now_micro))
  {
    let (part_name, src_meta, src_store) = store_li
      .into_iter()
      .next()
      .ok_or_else(|| internal("store missing"))?;
    let proj = src_store.full_projection();
    let mut pair_li = Vec::new();
    for (start, stop) in range_li {
      let batch = src_store
        .scan(txn, start.as_deref(), stop.as_deref(), SCAN_LIMIT, &proj)
        .await
        .map_err(store_diag)?;
      pair_li.extend(batch);
    }
    return build_target_row_li_from_scan(&part_name, table, &src_meta, &src_store, pair_li);
  }
  if allow_point_get
    && store_li.len() == 1
    && let Some(filter) = filter_opt
    && let Some(idx_pick) =
      select_dml_secondary_index(plan_ref, filter, table, slot, Some(now_micro))
  {
    let (part_name, src_meta, src_store) = store_li
      .into_iter()
      .next()
      .ok_or_else(|| internal("store missing"))?;
    if txn.isolation().is_serializable() {
      txn
        .track_epoch(src_meta.phys_table_id, src_meta.scope_id)
        .await
        .map_err(store_diag)?;
    }
    let spec = IndexSpec::from_meta(
      src_meta.tenant_id,
      src_meta.phys_table_id,
      src_meta.scope_id,
      &idx_pick.index,
      None,
      None,
    )
    .map_err(store_diag)?;
    let idx_pair_li = txn
      .scan(&idx_pick.start, &idx_pick.stop, SCAN_LIMIT)
      .await
      .map_err(store_diag)?;
    let mut handle_li = Vec::with_capacity(idx_pair_li.len());
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(idx_pair_li.len());
    for (key, value) in idx_pair_li {
      let decoded = spec
        .decode(&IndexEntry { key, value })
        .map_err(store_diag)?;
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
      .map_err(store_diag)?;
    return build_target_row_li_from_batch(&part_name, table, &src_meta, handle_li, fetched_li);
  }
  let mut scanned = Vec::new();
  for (part_name, src_meta, src_store) in store_li {
    let proj = src_store.full_projection();
    let pair_li = src_store
      .scan(txn, None, None, SCAN_LIMIT, &proj)
      .await
      .map_err(store_diag)?;
    scanned.extend(build_target_row_li_from_scan(
      &part_name, table, &src_meta, &src_store, pair_li,
    )?);
  }
  Ok(scanned)
}

type BatchRowLi = Vec<Option<Vec<(ColId, OwnedDatum)>>>;
type ScanPairLi = Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>;

fn build_target_row_li_from_batch(
  part_name: &str,
  table: &TableMeta,
  src_meta: &TableMeta,
  handle_li: Vec<Handle>,
  fetched_li: BatchRowLi,
) -> PgResult<Vec<DmlTargetRow>> {
  let same_meta = src_meta.table_id == table.table_id;
  let child_handle = handle_col(src_meta);
  let mut out = Vec::with_capacity(fetched_li.len());
  for (pk_handle, row_opt) in handle_li.into_iter().zip(fetched_li) {
    let Some(val_li) = row_opt else {
      continue;
    };
    let parent_val_li = if same_meta {
      val_li
    } else {
      remap_row_if_needed(src_meta, table, &val_li)
    };
    out.push(DmlTargetRow {
      part_name: String::from(part_name),
      store: TableStore::new(src_meta.clone(), child_handle).map_err(store_diag)?,
      handle: pk_handle,
      val_li: parent_val_li,
      locked_raw: None,
    });
  }
  Ok(out)
}

fn build_target_row_li_from_scan(
  part_name: &str,
  table: &TableMeta,
  src_meta: &TableMeta,
  src_store: &TableStore,
  pair_li: ScanPairLi,
) -> PgResult<Vec<DmlTargetRow>> {
  let child_handle = handle_col(src_meta);
  let mut out = Vec::with_capacity(pair_li.len());
  for (raw_key, val_li) in pair_li {
    let handle = src_store.decode_row_handle(&raw_key).map_err(store_diag)?;
    let parent_val_li = remap_row_if_needed(src_meta, table, &val_li);
    out.push(DmlTargetRow {
      part_name: String::from(part_name),
      store: TableStore::new(src_meta.clone(), child_handle).map_err(store_diag)?,
      handle,
      val_li: parent_val_li,
      locked_raw: None,
    });
  }
  Ok(out)
}

/// Inputs needed to pessimistically lock and optionally EPQ-refresh one DML target row.
pub(super) struct LockRefreshReq<'a> {
  pub(super) table: &'a TableMeta,
  pub(super) store: &'a TableStore,
  pub(super) row_uid: &'a Vec<u8>,
  pub(super) plan_ref: &'a PlanRef<'a>,
  pub(super) slot: &'a SlotValue,
  pub(super) sys_host: Option<&'a PgHost>,
  pub(super) filter_opt: Option<ExprId>,
  pub(super) extra: &'a [OwnedDatum],
  pub(super) snap_val_li: &'a [(ColId, OwnedDatum)],
  pub(super) snap_eval_row: DataRow,
  /// Statement timestamp shared by the initial scan and the refresh.
  pub(super) now_micro: i64,
}

pub(super) type RefreshedDmlRow = (Option<Vec<u8>>, Vec<(ColId, OwnedDatum)>, DataRow);

/// Locks a DML candidate row and re-evaluates its filter under `READ COMMITTED`.
pub(super) async fn lock_and_refresh_dml_row(
  txn: &mut SqlTxn,
  req: LockRefreshReq<'_>,
) -> PgResult<Option<RefreshedDmlRow>> {
  let LockRefreshReq {
    table,
    store,
    row_uid,
    plan_ref,
    slot,
    sys_host,
    filter_opt,
    extra,
    snap_val_li,
    snap_eval_row,
    now_micro,
  } = req;
  if !txn.isolation().is_read_committed() {
    txn
      .lock_key_li(
        from_ref(row_uid),
        StoreLockStrength::Update,
        LockWait::Block,
      )
      .await
      .map_err(store_diag)?;
    return Ok(Some((None, snap_val_li.to_vec(), snap_eval_row)));
  }
  let Some(fresh_raw) = txn
    .get_for_update(row_uid, StoreLockStrength::Update, LockWait::Block)
    .await
    .map_err(store_diag)?
  else {
    return Ok(None);
  };
  let full_proj = store.full_projection();
  let child_val_li = store.decode(&fresh_raw, &full_proj).map_err(store_diag)?;
  let parent_val_li = remap_row_if_needed(store.meta(), table, &child_val_li);
  let mut fresh_eval = row_value_li(&parent_val_li);
  fresh_eval.extend(extra.iter().cloned());
  if let Some(filter) = filter_opt {
    let eval_env = EvalEnv {
      host: sys_host,
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(now_micro),
      effect: sys_host.and_then(|host| host.effect()),
    };
    if !predicate_holds_env(plan_ref, filter, &fresh_eval, slot, eval_env).map_err(exec_diag)? {
      return Ok(None);
    }
  }
  Ok(Some((Some(fresh_raw), parent_val_li, fresh_eval)))
}
