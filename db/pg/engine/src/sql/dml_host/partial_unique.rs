//! Probes for unique indexes whose predicate is stored as SQL text.
//!
//! The shared executor compiles binary index payloads itself. A predicate the
//! catalog could not compile into binary form stays textual, so the embedded
//! host evaluates it through the PL host and scans the physical store by hand.
//! The probe is reachable from `InsertExec` and `UpdateExec` through the
//! `DmlHostSpi` hook, so a text-predicate conflict follows the same pipeline as
//! every compiled unique index.

use core::slice::from_ref;

use anydb_catalog::{IndexKind, IndexMeta, TableMeta};
use anydb_index::EXPR_MAGIC;
use anydb_kv::KvClient;

use super::*;
use crate::pl_host::EmbedRoutineHost;

/// One text-predicate unique probe of the embedded host.
pub(super) struct PartialReq<'a> {
  /// Physical store that owns the row and its indexes.
  pub(super) store: &'a TableStore,
  /// Physical handle to exclude from the match.
  pub(super) exclude: Option<&'a Handle>,
  /// Explicit arbiter column list, when the clause names one.
  pub(super) target_col_li: Option<&'a [ColId]>,
  /// Unique index identifiers inferred for an expression arbiter.
  pub(super) arbiter_index_li: &'a [IndexId],
}

/// Whether the table maintains a unique index with a text predicate.
pub(super) fn has_partial_unique(table: &TableMeta) -> bool {
  table.index_li.iter().any(is_text_partial_unique)
}

/// Whether the table maintains a unique index guarded by any predicate.
///
/// Both the compiled binary layout and the legacy SQL text layout count. A
/// compiled predicate never reaches the text probe, so this wider check is
/// what decides whether a write must register the table predicate epoch: the
/// probe asserts a negative over the predicate set, which only the epoch
/// arbitration can protect against a phantom write.
pub(super) fn has_predicated_unique(table: &TableMeta) -> bool {
  table
    .index_li
    .iter()
    .any(|index| index.unique && index.state.maintains_write() && index.pred_raw.is_some())
}

/// Whether one index is a maintained unique index with a text predicate.
fn is_text_partial_unique(index: &IndexMeta) -> bool {
  index.unique
    && index.state.maintains_write()
    && !index.key_col_li.is_empty()
    && index.expr_raw.is_none()
    && index
      .pred_raw
      .as_deref()
      .is_some_and(|raw| !raw.starts_with(&EXPR_MAGIC.to_le_bytes()))
}

/// Whether `index` is the arbiter named by one conflict clause.
fn arbiter_matches(index: &IndexMeta, req: &PartialReq<'_>) -> bool {
  if !req.arbiter_index_li.is_empty() {
    return req.arbiter_index_li.contains(&index.index_id);
  }
  match req.target_col_li.filter(|col_li| !col_li.is_empty()) {
    Some(target) => same_col_set(&index.key_col_li, target),
    None => true,
  }
}

/// Finds the first row a proposed write would conflict with through a
/// text-predicate unique index.
///
/// The returned flag reports whether the matching index is the requested
/// arbiter. The caller turns a non-arbiter match into `23505`, while an
/// arbiter match follows `DO UPDATE` / `DO NOTHING` / `DO SELECT`.
pub(super) async fn find_conflict<B: KvClient>(
  txn: &mut SqlTxn<B>,
  table: &TableMeta,
  pair_li: &[(ColId, OwnedDatum)],
  req: PartialReq<'_>,
  pl_host: &mut EmbedRoutineHost<B>,
) -> PgResult<Option<(Handle, bool)>> {
  let proposed_img = image_of_pairs(table, pair_li);
  let mut non_arbiter = None;
  for index in &table.index_li {
    if !is_text_partial_unique(index) {
      continue;
    }
    let Some(pred_sql) = index_pred_sql(index) else {
      continue;
    };
    if !index.nulls_not_distinct
      && index
        .key_col_li
        .iter()
        .any(|col| col_value(pair_li, *col).is_null())
    {
      continue;
    }
    if !predicate_holds(pl_host, table, pred_sql, &proposed_img)? {
      continue;
    }
    let Some(handle) = lookup(txn, table, index, pair_li, &req, pl_host).await? else {
      continue;
    };
    if arbiter_matches(index, &req) {
      return Ok(Some((handle, true)));
    }
    if non_arbiter.is_none() {
      non_arbiter = Some((handle, false));
    }
  }
  Ok(non_arbiter)
}

/// Locks and returns one conflicting handle for `index`, excluding the row
/// being rewritten.
async fn lookup<B: KvClient>(
  txn: &mut SqlTxn<B>,
  table: &TableMeta,
  index: &IndexMeta,
  pair_li: &[(ColId, OwnedDatum)],
  req: &PartialReq<'_>,
  pl_host: &mut EmbedRoutineHost<B>,
) -> PgResult<Option<Handle>> {
  if index_pred_sql(index).is_none() {
    return Ok(None);
  }
  let store = req.store;
  let projection = store.full_projection();
  let lock_ctx = LockCtx {
    table,
    store,
    index,
    pair_li,
  };
  if let Some(handle_li) = index_probe_range(txn, table, index, pair_li, req).await? {
    return first_locked_match(txn, &lock_ctx, req, handle_li, pl_host).await;
  }
  // No index can narrow the probe: filter the snapshot page by page, so only
  // rows whose key and predicate already match are locked and the probe never
  // truncates a large table.
  const PAGE: u32 = 1_024;
  let mut start: Option<Vec<u8>> = None;
  loop {
    let page = store
      .scan(txn, start.as_deref(), None, PAGE, &projection)
      .await
      .map_err(store_error_diag)?;
    let page_len = page.len();
    let mut next_start: Option<Vec<u8>> = None;
    let mut handle_li = Vec::new();
    for (raw_key, row) in page {
      let handle = store
        .decode_row_handle(&raw_key)
        .map_err(store_error_diag)?;
      next_start = super::scan::next_handle_start(store, &raw_key);
      if req.exclude == Some(&handle) {
        continue;
      }
      if row_matches(table, store.meta(), index, pair_li, &row, pl_host)? {
        handle_li.push(handle);
      }
    }
    if let Some(found) = first_locked_match(txn, &lock_ctx, req, handle_li, pl_host).await? {
      return Ok(Some(found));
    }
    if page_len < PAGE as usize {
      return Ok(None);
    }
    start = next_start;
    if start.is_none() {
      return Ok(None);
    }
  }
}

/// Shared inputs of one candidate verification pass.
struct LockCtx<'a> {
  table: &'a TableMeta,
  store: &'a TableStore,
  index: &'a IndexMeta,
  pair_li: &'a [(ColId, OwnedDatum)],
}

/// Locks candidate handles in order and returns the first row that still
/// matches after the lock was acquired.
async fn first_locked_match<B: KvClient>(
  txn: &mut SqlTxn<B>,
  ctx: &LockCtx<'_>,
  req: &PartialReq<'_>,
  handle_li: Vec<Handle>,
  pl_host: &mut EmbedRoutineHost<B>,
) -> PgResult<Option<Handle>> {
  let store = ctx.store;
  let projection = store.full_projection();
  for handle in handle_li {
    if req.exclude == Some(&handle) {
      continue;
    }
    let Some(row_li) = store
      .batch_get_for_update(txn, from_ref(&handle), &projection)
      .await
      .map_err(store_error_diag)?
      .into_iter()
      .next()
      .flatten()
    else {
      continue;
    };
    if row_matches(
      ctx.table,
      store.meta(),
      ctx.index,
      ctx.pair_li,
      &row_li,
      pl_host,
    )? {
      return Ok(Some(handle));
    }
  }
  Ok(None)
}

/// Candidate handles of one text-predicate index obtained from a compiled
/// index over the same key columns, when one exists.
async fn index_probe_range<B: KvClient>(
  txn: &mut SqlTxn<B>,
  table: &TableMeta,
  index: &IndexMeta,
  pair_li: &[(ColId, OwnedDatum)],
  req: &PartialReq<'_>,
) -> PgResult<Option<Vec<Handle>>> {
  let phys_meta = req.store.meta();
  // A text-predicate unique index is not physically maintained, so it has no
  // entries of its own to scan. Only a compiled plain index over the same key
  // columns can narrow the probe; without one the caller filters a snapshot
  // before locking any row.
  let Some(compiled) = compiled_index(phys_meta, table, &index.key_col_li) else {
    return Ok(None);
  };
  let Ok(spec) = IndexSpec::from_meta(
    phys_meta.tenant_id,
    phys_meta.phys_table_id,
    phys_meta.scope_id,
    compiled,
    None,
    None,
  ) else {
    return Ok(None);
  };
  let mut key_buf = IndexKeyBuf::new();
  index_prefix_into(
    spec.phys_table_id,
    spec.index_id,
    spec.scope_id,
    &mut key_buf,
  )
  .map_err(error_diag)?;
  for cid in &spec.key_col_li {
    let Some(column) = phys_meta.column(*cid) else {
      return Ok(None);
    };
    let Some(parent) = parent_col_by_name(table, column.name.as_str()) else {
      return Ok(None);
    };
    let value = col_value(pair_li, parent.col_id);
    let Ok(value) = coerce_for_column(column, value) else {
      return Ok(None);
    };
    encode_key_col_into(value.as_datum(), &mut key_buf).map_err(error_diag)?;
  }
  let start = key_buf.into_vec();
  let Some(stop) = strinc(&start) else {
    return Ok(None);
  };
  let phys_id = phys_meta.phys_table_id;
  let scope_id = phys_meta.scope_id;
  if txn.isolation().is_serializable() {
    txn
      .track_epoch(phys_id, scope_id)
      .await
      .map_err(store_error_diag)?;
  }
  let pair_li = super::scan::scan_key_range_all(txn, &start, &stop).await?;
  let mut handle_li = Vec::with_capacity(pair_li.len());
  for (key, value) in pair_li {
    let Ok(decoded) = spec.decode(&IndexEntry { key, value }) else {
      continue;
    };
    handle_li.push(decoded.handle);
  }
  Ok(Some(handle_li))
}

/// Finds a compiled B-tree index whose key columns match `key_col_li`.
fn compiled_index<'a>(
  phys_meta: &'a TableMeta,
  table: &TableMeta,
  key_col_li: &[ColId],
) -> Option<&'a IndexMeta> {
  phys_meta.index_li.iter().find(|candidate| {
    candidate.kind == IndexKind::BTree
      && candidate.state.is_public()
      && candidate.key_attr_li.is_empty()
      && candidate.expr_raw.is_none()
      && candidate.pred_raw.is_none()
      && candidate.key_col_li.len() == key_col_li.len()
      && candidate.key_col_li.iter().all(|cid| {
        phys_meta
          .column(*cid)
          .and_then(|column| parent_col_by_name(table, column.name.as_str()))
          .is_some_and(|parent| key_col_li.contains(&parent.col_id))
      })
  })
}

/// Resolves the parent column with the same name as `name`.
fn parent_col_by_name<'a>(table: &'a TableMeta, name: &str) -> Option<&'a ColumnMeta> {
  table
    .column_li
    .iter()
    .find(|column| !column.dropped && column.name.as_str().eq_ignore_ascii_case(name))
}

/// Whether a locked row still conflicts on `index`.
fn row_matches<B: KvClient>(
  table: &TableMeta,
  store_meta: &TableMeta,
  index: &IndexMeta,
  proposed: &[(ColId, OwnedDatum)],
  existing: &[(ColId, OwnedDatum)],
  pl_host: &mut EmbedRoutineHost<B>,
) -> PgResult<bool> {
  let Some(pred_sql) = index_pred_sql(index) else {
    return Ok(false);
  };
  // The physical child may renumber or reorder its columns, so map the stored
  // row back into the parent order by name before comparing key values.
  let existing_pair_li = remap_row_if_needed(store_meta, table, existing);
  if !keys_equal(index, proposed, &existing_pair_li) {
    return Ok(false);
  }
  let existing_img = image_of_pairs(table, &existing_pair_li);
  predicate_holds(pl_host, table, pred_sql, &existing_img)
}

/// Builds a catalog-order image from a column-keyed row.
fn image_of_pairs(table: &TableMeta, row: &[(ColId, OwnedDatum)]) -> RowImage {
  RowImage::new(
    table
      .column_li
      .iter()
      .map(|column| {
        if column.dropped {
          OwnedDatum::Null
        } else {
          col_value(row, column.col_id)
        }
      })
      .collect(),
  )
}

/// Decodes a partial-index predicate stored as SQL text.
fn index_pred_sql(index: &IndexMeta) -> Option<&str> {
  let raw = index.pred_raw.as_deref()?;
  if raw.starts_with(&EXPR_MAGIC.to_le_bytes()) {
    return None;
  }
  from_utf8(raw).ok()
}

/// Whether every key column compares equal between two rows.
fn keys_equal(
  index: &IndexMeta,
  left: &[(ColId, OwnedDatum)],
  right: &[(ColId, OwnedDatum)],
) -> bool {
  index.key_col_li.iter().all(|col| {
    let left_val = col_value(left, *col);
    let right_val = col_value(right, *col);
    if left_val.is_null() || right_val.is_null() {
      index.nulls_not_distinct && left_val.is_null() && right_val.is_null()
    } else {
      cmp_datum(&left_val, &right_val) == Ordering::Equal
    }
  })
}

/// Evaluates one partial-index predicate against a row image.
fn predicate_holds<B: KvClient>(
  pl_host: &mut EmbedRoutineHost<B>,
  table: &TableMeta,
  pred_sql: &str,
  row_img: &RowImage,
) -> PgResult<bool> {
  let value = pl_host
    .eval_row_expr(table, pred_sql, None, Some(row_img))
    .map_err(pl_diag_err)?;
  Ok(matches!(value, OwnedDatum::Bool(true)))
}
