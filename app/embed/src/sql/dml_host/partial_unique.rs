//! Row-by-row probes for unique indexes whose predicate is stored as SQL text.
//!
//! The shared executor compiles binary index payloads itself. A predicate the
//! catalog could not compile into binary form stays textual, so the embedded
//! host evaluates it through the PL host and scans the index by hand.

use anydb_catalog::IndexMeta;
use anydb_index::EXPR_MAGIC;

use super::*;
use crate::pl_host::EmbedRoutineHost;

/// Whether the table maintains a unique index with a text predicate.
pub(super) fn has_partial_unique(table: &TableMeta) -> bool {
  table.index_li.iter().any(|index| {
    index.unique
      && index.state.maintains_write()
      && index
        .pred_raw
        .as_deref()
        .is_some_and(|raw| !raw.starts_with(&EXPR_MAGIC.to_le_bytes()))
  })
}

/// Inputs shared by every partial-index probe of one row.
struct PartialProbe<'a> {
  store: &'a TableStore,
  table: &'a TableMeta,
  row: &'a [(ColId, OwnedDatum)],
  handle: Option<&'a Handle>,
  pl_host: &'a mut EmbedRoutineHost,
}

/// Probes every partial unique index a fresh row would hit.
pub(super) async fn check_insert_partial_unique(
  store: &TableStore,
  row: &[(ColId, OwnedDatum)],
  pl_host: &mut EmbedRoutineHost,
  txn: &mut SqlTxn,
) -> PgResult<()> {
  check_partial_unique(store, row, None, pl_host, txn).await
}

/// Probes every partial unique index a rewritten row would hit.
pub(super) async fn check_update_partial_unique(
  store: &TableStore,
  row: &[(ColId, OwnedDatum)],
  exclude: Option<&Handle>,
  pl_host: &mut EmbedRoutineHost,
  txn: &mut SqlTxn,
) -> PgResult<()> {
  check_partial_unique(store, row, exclude, pl_host, txn).await
}

/// Finds the first row a proposed insert would conflict with through a
/// text-predicate unique index.
pub(super) async fn find_partial_conflict(
  store: &TableStore,
  proposed: &[(ColId, OwnedDatum)],
  target_col_li: Option<&[ColId]>,
  arbiter_index_li: &[anydb_base::IndexId],
  pl_host: &mut EmbedRoutineHost,
  txn: &mut SqlTxn,
) -> PgResult<Option<(Handle, Vec<(ColId, OwnedDatum)>)>> {
  let table = store.meta();
  let magic = EXPR_MAGIC.to_le_bytes();
  for index in &table.index_li {
    if !index.unique
      || !index.state.maintains_write()
      || index.key_col_li.is_empty()
      || index.expr_raw.is_some()
    {
      continue;
    }
    let Some(pred_raw) = index.pred_raw.as_deref() else {
      continue;
    };
    if pred_raw.starts_with(&magic) {
      continue;
    }
    if !arbiter_index_li.is_empty() {
      if !arbiter_index_li.contains(&index.index_id) {
        continue;
      }
    } else if let Some(target) = target_col_li.filter(|col_li| !col_li.is_empty())
      && !same_col_set(&index.key_col_li, target)
    {
      continue;
    }
    let Some(pred_sql) = index_pred_sql(index) else {
      continue;
    };
    if !index.nulls_not_distinct
      && index
        .key_col_li
        .iter()
        .any(|col| col_value(proposed, *col).is_null())
    {
      continue;
    }
    let proposed_img = image_of_pairs(table, proposed);
    if !predicate_holds(pl_host, table, pred_sql, &proposed_img)? {
      continue;
    }
    let projection = store.full_projection();
    let existing_li = store
      .scan(txn, None, None, u32::MAX, &projection)
      .await
      .map_err(store_diag)?;
    for (raw_key, existing) in existing_li {
      if !keys_equal(index, proposed, &existing) {
        continue;
      }
      let existing_img = image_of_pairs(table, &existing);
      if !predicate_holds(pl_host, table, pred_sql, &existing_img)? {
        continue;
      }
      let handle = store.decode_row_handle(&raw_key).map_err(store_diag)?;
      return Ok(Some((handle, existing)));
    }
  }
  Ok(None)
}

/// Rejects a row that would violate a partial unique index.
async fn check_partial_unique(
  store: &TableStore,
  row: &[(ColId, OwnedDatum)],
  exclude: Option<&Handle>,
  pl_host: &mut EmbedRoutineHost,
  txn: &mut SqlTxn,
) -> PgResult<()> {
  let table = store.meta();
  let projection = store.full_projection();
  for index in &table.index_li {
    if !index.unique
      || !index.state.maintains_write()
      || index.key_col_li.is_empty()
      || index.expr_raw.is_some()
    {
      continue;
    }
    let Some(pred_raw) = index.pred_raw.as_deref() else {
      continue;
    };
    if pred_raw.starts_with(&EXPR_MAGIC.to_le_bytes()) {
      continue;
    }
    let found = partial_conflict(
      index,
      PartialProbe {
        store,
        table,
        row,
        handle: exclude,
        pl_host: &mut *pl_host,
      },
      &projection,
      txn,
    )
    .await?;
    if let Some(name) = found {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_UNIQUE_VIOLATION,
          "duplicate key value violates unique constraint",
        )
        .with_table(table.name.as_str())
        .with_constraint(name.as_str()),
      ));
    }
  }
  Ok(())
}

/// Finds a conflicting row for one partial unique index.
async fn partial_conflict(
  index: &IndexMeta,
  probe: PartialProbe<'_>,
  projection: &[ColId],
  txn: &mut SqlTxn,
) -> PgResult<Option<String>> {
  let PartialProbe {
    store,
    table,
    row,
    handle,
    pl_host,
  } = probe;
  let Some(pred_sql) = index_pred_sql(index) else {
    return Ok(None);
  };
  if !index.nulls_not_distinct
    && index
      .key_col_li
      .iter()
      .any(|col| col_value(row, *col).is_null())
  {
    return Ok(None);
  }
  let row_img = image_of_pairs(table, row);
  if !predicate_holds(pl_host, table, pred_sql, &row_img)? {
    return Ok(None);
  }
  let existing_li = store
    .scan(txn, None, None, u32::MAX, projection)
    .await
    .map_err(store_diag)?;
  for (raw_key, existing_row) in existing_li {
    let existing_handle = store.decode_row_handle(&raw_key).map_err(store_diag)?;
    if handle == Some(&existing_handle) {
      continue;
    }
    if !keys_equal(index, row, &existing_row) {
      continue;
    }
    let existing_img = image_of_pairs(table, &existing_row);
    if !predicate_holds(pl_host, table, pred_sql, &existing_img)? {
      continue;
    }
    return Ok(Some(arbiter_name(table, index)));
  }
  Ok(None)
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
fn predicate_holds(
  pl_host: &mut EmbedRoutineHost,
  table: &TableMeta,
  pred_sql: &str,
  row_img: &RowImage,
) -> PgResult<bool> {
  let value = pl_host
    .eval_row_expr(table, pred_sql, None, Some(row_img))
    .map_err(pl_diag_err)?;
  Ok(matches!(value, OwnedDatum::Bool(true)))
}

/// Name reported for a conflict on `index`.
fn arbiter_name(table: &TableMeta, index: &IndexMeta) -> String {
  table
    .constraint_li
    .iter()
    .find(|constraint| {
      matches!(
        constraint.kind,
        ConstraintKind::PrimaryKey | ConstraintKind::Unique
      ) && same_col_set(&constraint.col_li, &index.key_col_li)
    })
    .map_or_else(
      || index.name.as_str().to_owned(),
      |constraint| constraint.name.as_str().to_owned(),
    )
}
