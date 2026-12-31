//! DML target row discovery and partition remapping.

use std::collections::VecDeque;

use anydb_exec::{IndexLookUpExec, PhysExec, ScanExec, SetOpExec, TableScanExec};
use anydb_expr::ExprId;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_sql_ir::SetOpKind;
use anydb_tuple::RowKeyAad;

use super::*;
use crate::sql::ddl::compile_index_spec;

/// Rows fetched by one storage page.
///
/// Every unbounded table walk pages by this fixed batch instead of asking for
/// `u32::MAX` rows, so a large relation never materializes in one request.
pub(crate) const SCAN_PAGE: u32 = 1_024;

/// One decoded DML candidate row together with its physical store handle.
pub(super) struct DmlTargetRow {
  pub(super) handle: Handle,
  pub(super) val_li: Vec<(ColId, OwnedDatum)>,
}

pub(super) async fn target_input_exec<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DmlExecCtx<'_, B, P>,
  table: &TableMeta,
  handle: ColId,
  filter_opt: Option<ExprId>,
) -> PgResult<(Box<PhysExec<B>>, usize)> {
  let raw_store_li = super::partition::collect_target_store_li(ctx.bridge, table, handle)?;
  let store_li = super::partition::prune_dml_store_li(
    ctx.bridge,
    table,
    filter_opt,
    ctx.plan_ref,
    ctx.slot,
    raw_store_li,
  )?;
  let pk_col_li = target_pk_col_li(table)?.map_or_else(Vec::new, <[ColId]>::to_vec);
  let full = TableStore::new(table.clone(), handle)
    .map_err(store_error_diag)?
    .full_projection();
  let mut out_ty = input_type_li(table, &full);
  if pk_col_li.is_empty() {
    out_ty.push(SqlType::Int8);
  }
  if store_li.is_empty() {
    return Ok((values_exec(out_ty, Vec::new()), 0));
  }
  if pk_col_li.is_empty() {
    let mut txn = ctx.bridge.txn.lease().map_err(store_error_diag)?;
    let row_li = load_dml_target_row_li(&mut txn, ctx, table, filter_opt, &store_li).await?;
    return Ok((
      values_exec(out_ty, target_input_row_li(&row_li, true)),
      row_li.len(),
    ));
  }
  if let Some(filter) = filter_opt {
    if let Some(handle_li) = extract_pk_point_handle_li(
      ctx.plan_ref,
      &[filter],
      table,
      None,
      ctx.slot,
      Some(ctx.bridge.stmt_now_micro),
    ) && all_same_pk_layout(table, &store_li)?
    {
      let mut txn = ctx.bridge.txn.lease().map_err(store_error_diag)?;
      let row_li = batch_get_target_rows(&mut txn, table, &store_li, &handle_li).await?;
      return Ok((values_exec(out_ty, target_input_row_li(&row_li, false)), 0));
    }
    if let Some(range_li) = extract_dml_pk_range_li(
      ctx.plan_ref,
      filter,
      table,
      ctx.slot,
      Some(ctx.bridge.stmt_now_micro),
    ) && all_same_pk_layout(table, &store_li)?
    {
      let initial = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
      let stores: Vec<TableStore> = store_li.into_iter().map(|(_, _, store)| store).collect();
      let scan = TableScanExec::new(initial, ctx.bridge.txn.clone(), full, out_ty)
        .with_parent_meta(table.clone())
        .with_store_li(stores)
        .with_range_li(range_li);
      return Ok((Box::new(PhysExec::Scan(Box::new(ScanExec::Table(scan)))), 0));
    }
    if let Some(idx_exec) = try_streaming_index_exec(ctx, table, filter, &full, &out_ty, &store_li)?
    {
      return Ok((idx_exec, 0));
    }
  }
  let initial = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let mut scan = TableScanExec::new(initial, ctx.bridge.txn.clone(), full, out_ty)
    .with_parent_meta(table.clone());
  let store_li: Vec<TableStore> = store_li.into_iter().map(|(_, _, store)| store).collect();
  if !store_li.is_empty() {
    scan = scan.with_store_li(store_li);
  }
  Ok((Box::new(PhysExec::Scan(Box::new(ScanExec::Table(scan)))), 0))
}

/// Exclusive scan bound that resumes after the row stored at `raw_key`.
///
/// Appending a zero byte keeps every handle that extends the last one in range:
/// a `prefix_end` successor would drop a trailing `0xFF` and skip a longer handle
/// sharing that prefix, and an all-`0xFF` handle would end the page walk early.
pub(super) fn next_handle_start(store: &TableStore, raw_key: &[u8]) -> Option<Vec<u8>> {
  let prefix = store.row_prefix();
  raw_key
    .strip_prefix(prefix.as_slice())
    .map(|h| [h, &[0]].concat())
}

/// Raw-byte budget of one decoded page, except for a single oversized row.
pub(crate) const SCAN_PAGE_BYTE: usize = 256 * 1024;

type RawPair = (Vec<u8>, Vec<u8>);
type ScanHandleRow = (Handle, Vec<OwnedDatum>);
pub(crate) type StoredRow = (Vec<u8>, Vec<(ColId, OwnedDatum)>);

/// Keeps at most one raw batch. A change in row width can split the batch
/// across decoded pages, but never causes a second scan of its tail.
pub(crate) struct TablePageCursor {
  next: Option<Vec<u8>>,
  done: bool,
  pending: VecDeque<RawPair>,
  fetch_cap: usize,
  max_row_byte: usize,
}

impl TablePageCursor {
  pub(crate) const fn new() -> Self {
    Self {
      next: None,
      done: false,
      pending: VecDeque::new(),
      fetch_cap: 1,
      max_row_byte: 1,
    }
  }

  /// Returns the next bounded page of decoded projection-order rows.
  pub(crate) async fn next_page<B: KvStore + Clone + 'static>(
    &mut self,
    txn: &mut SqlTxn<B>,
    store: &TableStore,
    projection: &[ColId],
  ) -> PgResult<Option<Vec<ScanHandleRow>>> {
    self
      .next_page_with(txn, store, projection, |key, values| {
        let handle = store.decode_row_handle(key).map_err(store_error_diag)?;
        Ok((handle, values))
      })
      .await
  }

  /// A foreign key needs only the projected values, not the row handle.
  pub(in crate::sql) async fn next_values<B: KvStore + Clone + 'static>(
    &mut self,
    txn: &mut SqlTxn<B>,
    store: &TableStore,
    projection: &[ColId],
  ) -> PgResult<Option<Vec<Vec<OwnedDatum>>>> {
    // Fixed-width tables can issue a whole page immediately. A variable
    // column can dominate the raw row even when it is not projected.
    if self.next.is_none() && !self.done {
      let schema = store.row_schema();
      if schema.var_cnt_for(schema.len()) == Some(0)
        && let Some(width) = schema.fixed_len_for(schema.len())
      {
        self.fetch_cap = SCAN_PAGE as usize;
        self.max_row_byte = width.max(1);
      }
    }
    self
      .next_page_with(txn, store, projection, |_, values| Ok(values))
      .await
  }

  async fn next_page_with<B: KvStore + Clone + 'static, T>(
    &mut self,
    txn: &mut SqlTxn<B>,
    store: &TableStore,
    projection: &[ColId],
    row: impl Fn(&[u8], Vec<OwnedDatum>) -> PgResult<T>,
  ) -> PgResult<Option<Vec<T>>> {
    let keyspace_id = txn.keyspace_id();
    let mut page = Vec::new();
    let mut remaining = SCAN_PAGE_BYTE;
    while page.len() < SCAN_PAGE as usize && remaining > 0 {
      if self.pending.is_empty() {
        if self.done {
          break;
        }
        // Grow gradually so a narrow first row cannot trigger a full batch
        // of unexpectedly large values on the next storage request.
        let fit = remaining / self.max_row_byte;
        if fit == 0 && !page.is_empty() {
          break;
        }
        let limit = fit
          .clamp(1, self.fetch_cap)
          .min(SCAN_PAGE as usize - page.len());
        let raw_li = store
          .scan_raw_dir(
            txn,
            (self.next.as_deref(), None),
            u32::try_from(limit).unwrap_or(SCAN_PAGE),
            false,
          )
          .await
          .map_err(store_error_diag)?;
        self.next = raw_li
          .last()
          .and_then(|(key, _)| next_handle_start(store, key));
        self.done = raw_li.len() < limit || self.next.is_none();
        self.pending = raw_li.into();
        // Learn from the latest batch. A single oversized value must not
        // force a one-row scan for the rest of the table.
        let batch_fit = (SCAN_PAGE_BYTE / self.max_row_byte).max(1);
        self.fetch_cap = (self.fetch_cap.min(batch_fit) * 2).min(SCAN_PAGE as usize);
        self.max_row_byte = 1;
      }
      let Some((raw_key, raw)) = self.pending.front() else {
        break;
      };
      let row_byte = raw_key.len().saturating_add(raw.len());
      self.max_row_byte = self.max_row_byte.max(row_byte);
      if row_byte > remaining && !page.is_empty() {
        break;
      }
      let val_li = store
        .decode_projected(raw, projection, RowKeyAad::new(keyspace_id, raw_key))
        .map_err(store_error_diag)?;
      page.push(row(raw_key, val_li)?);
      self.pending.pop_front();
      remaining = remaining.saturating_sub(row_byte);
    }
    Ok((!page.is_empty()).then_some(page))
  }
}

/// Reads every row of `store` through fixed-size pages.
pub(crate) async fn scan_table_all<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  projection: &[ColId],
) -> PgResult<Vec<StoredRow>> {
  scan_table_range_all(txn, store, None, None, projection).await
}

/// Reads one handle range of `store` through fixed-size pages.
///
/// The bounds use the handle encoding expected by [`TableStore::scan`].
pub(crate) async fn scan_table_range_all<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  begin: Option<&[u8]>,
  end: Option<&[u8]>,
  projection: &[ColId],
) -> PgResult<Vec<StoredRow>> {
  let mut out = Vec::new();
  let mut start = begin.map(<[u8]>::to_vec);
  loop {
    let page_li = store
      .scan(txn, start.as_deref(), end, SCAN_PAGE, projection)
      .await
      .map_err(store_error_diag)?;
    let short = page_li.len() < SCAN_PAGE as usize;
    let next = page_li
      .last()
      .and_then(|(raw_key, _)| next_handle_start(store, raw_key));
    out.extend(page_li);
    if short {
      break;
    }
    let Some(next) = next else {
      break;
    };
    start = Some(next);
  }
  Ok(out)
}

/// Converts one storage handle into the raw handle datum carried by a scan.
pub(super) fn handle_datum(handle: &Handle) -> OwnedDatum {
  match handle {
    Handle::Int(value) => OwnedDatum::Int8(*value),
    Handle::Common(raw) => OwnedDatum::Bytea(raw.clone().into()),
  }
}

/// Materializes scan rows into the target side of the DML input.
pub(super) fn target_input_row_li(
  target_li: &[DmlTargetRow],
  has_handle_slot: bool,
) -> Vec<DataRow> {
  let mut out = Vec::with_capacity(target_li.len());
  for target in target_li {
    let mut row: DataRow = target
      .val_li
      .iter()
      .map(|(_, value)| value.clone())
      .collect();
    if has_handle_slot {
      row.push(handle_datum(&target.handle));
    }
    out.push(row);
  }
  out
}

/// Materializes every target row of one primary-key-less DML statement.
pub(super) async fn load_dml_target_row_li<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  txn: &mut SqlTxn<B>,
  ctx: &DmlExecCtx<'_, B, P>,
  table: &TableMeta,
  filter_opt: Option<ExprId>,
  store_li: &[(String, TableMeta, TableStore)],
) -> PgResult<Vec<DmlTargetRow>> {
  if let Some(out) = load_dml_pkless_index_rows(txn, ctx, table, filter_opt, store_li).await? {
    return Ok(out);
  }
  let mut scanned = Vec::new();
  for (_, src_meta, src_store) in store_li {
    let proj = src_store.full_projection();
    let mut start: Option<Vec<u8>> = None;
    loop {
      let pair_li = src_store
        .scan(txn, start.as_deref(), None, SCAN_PAGE, &proj)
        .await
        .map_err(store_error_diag)?;
      let page_len = pair_li.len();
      let next_start = pair_li
        .last()
        .and_then(|(raw_key, _)| next_handle_start(src_store, raw_key));
      for (raw_key, val_li) in pair_li {
        let handle = src_store
          .decode_row_handle(&raw_key)
          .map_err(store_error_diag)?;
        scanned.push(DmlTargetRow {
          handle,
          val_li: remap_row_if_needed(src_meta, table, &val_li),
        });
      }
      let Some(next) = next_start.filter(|_| page_len >= SCAN_PAGE as usize) else {
        break;
      };
      start = Some(next);
    }
  }
  Ok(scanned)
}

fn all_same_pk_layout(
  parent: &TableMeta,
  store_li: &[(String, TableMeta, TableStore)],
) -> PgResult<bool> {
  let p_pk = target_pk_col_li(parent)?;
  for (_, leaf, _) in store_li {
    if parent.table_id == leaf.table_id {
      continue;
    }
    let (Some(p_cols), Some(l_cols)) = (p_pk, target_pk_col_li(leaf)?) else {
      return Ok(false);
    };
    let same = p_cols.len() == l_cols.len()
      && p_cols
        .iter()
        .zip(l_cols)
        .all(|(p, l)| parent.column(*p).map(|c| c.pg_type) == leaf.column(*l).map(|c| c.pg_type));
    if !same {
      return Ok(false);
    }
  }
  Ok(true)
}

fn try_streaming_index_exec<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DmlExecCtx<'_, B, P>,
  table: &TableMeta,
  filter: ExprId,
  full: &[ColId],
  out_ty: &[SqlType],
  store_li: &[(String, TableMeta, TableStore)],
) -> PgResult<Option<Box<PhysExec<B>>>> {
  let mut exec_li: Vec<Box<PhysExec<B>>> = Vec::with_capacity(store_li.len());
  for (_, src_meta, _) in store_li {
    let Some(idx_pick) = select_dml_secondary_index(
      ctx.plan_ref,
      filter,
      table,
      src_meta,
      ctx.slot,
      Some(ctx.bridge.stmt_now_micro),
    ) else {
      return Ok(None);
    };
    let proj = image::child_projection(table, src_meta, full);
    let idx_store =
      TableStore::new(src_meta.clone(), handle_col(src_meta)).map_err(store_error_diag)?;
    let lookup = IndexLookUpExec::from_index(
      idx_store,
      ctx.bridge.txn.clone(),
      idx_pick.index,
      proj,
      out_ty.to_vec(),
    )
    .map_err(exec_diag)?
    .with_range(idx_pick.start, idx_pick.stop);
    exec_li.push(Box::new(PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      lookup,
    )))));
  }
  let mut iter = exec_li.into_iter();
  let Some(mut acc) = iter.next() else {
    return Ok(None);
  };
  for next in iter {
    acc = Box::new(PhysExec::SetOp(Box::new(SetOpExec::new(
      acc,
      next,
      SetOpKind::Union,
      true,
      out_ty.to_vec(),
    ))));
  }
  Ok(Some(acc))
}

async fn push_batch_rows<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  table: &TableMeta,
  src_meta: &TableMeta,
  src_store: &TableStore,
  handle_li: &[Handle],
  out: &mut Vec<DmlTargetRow>,
) -> PgResult<()> {
  let proj = src_store.full_projection();
  let fetched = src_store
    .batch_get(txn, handle_li, &proj)
    .await
    .map_err(store_error_diag)?;
  let same = src_meta.table_id == table.table_id;
  out.extend(handle_li.iter().zip(fetched).filter_map(|(h, r)| {
    r.map(|val_li| DmlTargetRow {
      handle: h.clone(),
      val_li: if same {
        val_li
      } else {
        remap_row_if_needed(src_meta, table, &val_li)
      },
    })
  }));
  Ok(())
}

async fn batch_get_target_rows<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  table: &TableMeta,
  store_li: &[(String, TableMeta, TableStore)],
  handle_li: &[Handle],
) -> PgResult<Vec<DmlTargetRow>> {
  let mut out = Vec::new();
  for (_, src_meta, src_store) in store_li {
    push_batch_rows(txn, table, src_meta, src_store, handle_li, &mut out).await?;
  }
  Ok(out)
}

/// Runs bounded secondary-index lookup pushdown for a primary-key-less DML target.
async fn load_dml_pkless_index_rows<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  txn: &mut SqlTxn<B>,
  ctx: &DmlExecCtx<'_, B, P>,
  table: &TableMeta,
  filter_opt: Option<ExprId>,
  store_li: &[(String, TableMeta, TableStore)],
) -> PgResult<Option<Vec<DmlTargetRow>>> {
  let Some(filter) = filter_opt else {
    return Ok(None);
  };
  let mut pick_li = Vec::with_capacity(store_li.len());
  for (_, src_meta, src_store) in store_li {
    let Some(pick) = select_dml_secondary_index(
      ctx.plan_ref,
      filter,
      table,
      src_meta,
      ctx.slot,
      Some(ctx.bridge.stmt_now_micro),
    ) else {
      return Ok(None);
    };
    pick_li.push((src_meta, src_store, pick));
  }
  let mut out = Vec::new();
  for (src_meta, src_store, pick) in pick_li {
    let spec = compile_index_spec(src_meta, &pick.index)?;
    let (mut cursor, mut seen) = (pick.start, HashSet::default());
    loop {
      let page = txn
        .scan_scoped(
          src_meta.phys_table_id,
          (&cursor, &pick.stop),
          SCAN_PAGE,
          false,
        )
        .await
        .map_err(store_error_diag)?;
      let short = page.len() < SCAN_PAGE as usize;
      let next_cursor = page.last().map(|(k, _)| [k.as_slice(), &[0]].concat());
      let mut handle_li = Vec::with_capacity(page.len());
      for (key, value) in page {
        let decoded = spec
          .decode(&IndexEntry { key, value })
          .map_err(error_diag)?;
        if seen.insert(decoded.handle.encode_handle()) {
          handle_li.push(decoded.handle);
        }
      }
      if !handle_li.is_empty() {
        push_batch_rows(txn, table, src_meta, src_store, &handle_li, &mut out).await?;
      }
      let Some(next) =
        next_cursor.filter(|_| !short && (pick.stop.is_empty() || cursor < pick.stop))
      else {
        break;
      };
      if !pick.stop.is_empty() && next >= pick.stop {
        break;
      }
      cursor = next;
    }
  }
  Ok(Some(out))
}
