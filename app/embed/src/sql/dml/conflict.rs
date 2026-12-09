//! `ON CONFLICT` arbiter probing across the primary key and unique indexes.

use anydb_index::{EXPR_MAGIC, LOCAL_INCLUDE_TAG, compile_expr};
use anydb_tuple::NON_UNIQUE_INDEX_VALUE;

use super::*;

/// Inputs shared by every partial-index probe of one row.
struct PartialProbe<'a> {
  store: &'a TableStore,
  table: &'a TableMeta,
  projection: &'a [ColId],
  row: &'a [(ColId, OwnedDatum)],
  /// Row being replaced; a candidate with this handle is not a conflict.
  handle: Option<&'a Handle>,
  pl_host: &'a mut EmbedRoutineHost,
}

/// One arbiter probe request against a table or partition child.
pub(super) struct ConflictProbe<'a> {
  pub(super) store: &'a TableStore,
  pub(super) table: &'a TableMeta,
  pub(super) projection: &'a [ColId],
  pub(super) row: &'a [(ColId, OwnedDatum)],
  pub(super) handle: Option<&'a Handle>,
  pub(super) arbiter: Option<&'a [ColId]>,
  /// Unique indexes inferred for an expression arbiter.
  pub(super) arbiter_index_li: &'a [IndexId],
  /// Host used to evaluate a partial-index predicate written as SQL text.
  pub(super) pl_host: Option<&'a mut EmbedRoutineHost>,
}

/// Whether the table maintains a unique index with a partial predicate.
///
/// Such an index is not encoded by the storage layer, so the DML path must
/// probe it row by row instead of relying on the write assertion.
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

pub(super) async fn find_conflict(
  probe: ConflictProbe<'_>,
  txn: &mut SqlTxn,
) -> PgResult<Option<(Handle, Vec<(ColId, OwnedDatum)>, String)>> {
  let ConflictProbe {
    store,
    table,
    projection,
    row,
    handle,
    arbiter,
    arbiter_index_li,
    pl_host,
  } = probe;
  let mut pl_host = pl_host;
  // A targetless `ON CONFLICT DO NOTHING` accepts any unique violation, while
  // a targeted clause may only absorb the arbiter index it names. An
  // expression arbiter names no columns, so it is identified by the exact
  // index ids the binder inferred instead.
  let target_li = arbiter.filter(|col_li| !col_li.is_empty());
  let has_arbiter_index = !arbiter_index_li.is_empty();
  let pk_arbiter = !has_arbiter_index
    && target_li
      .is_none_or(|target| pk_col_li(table).is_some_and(|pk_li| col_set(pk_li) == col_set(target)));
  if pk_arbiter {
    if let Some(handle) = handle
      && let Some(value_li) = pinned(|| store.get(txn, handle, projection))
        .await
        .map_err(store_diag)?
    {
      let name = table
        .constraint_li
        .iter()
        .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
        .map(|constraint| constraint.name.as_str().to_owned())
        .unwrap_or_default();
      return Ok(Some((handle.clone(), value_li, name)));
    }
    // A targeted primary-key arbiter never falls through to a secondary
    // index; the store assertion reports such a duplicate when it writes.
    if target_li.is_some() {
      return Ok(None);
    }
  }
  let probe_handle = handle.cloned().unwrap_or(Handle::Int(0));
  let mut index_row = IndexRow::new();
  for (col, value) in row {
    index_row = index_row.with_field(*col, value.clone());
  }
  let magic = EXPR_MAGIC.to_le_bytes();
  for index in &table.index_li {
    if !index.unique || !index.state.maintains_write() {
      continue;
    }
    if index.key_col_li.is_empty() && index.expr_raw.is_none() {
      continue;
    }
    if has_arbiter_index {
      if !arbiter_index_li.contains(&index.index_id) {
        continue;
      }
    } else if let Some(target) = target_li {
      // A plain column arbiter can only be enforced by an index over exactly
      // those columns; an expression key can never match it.
      if index.expr_raw.is_some() || index.key_col_li.is_empty() {
        continue;
      }
      if col_set(&index.key_col_li) != col_set(target) {
        continue;
      }
    }
    let pred_binary = index
      .pred_raw
      .as_deref()
      .is_none_or(|raw| raw.starts_with(&magic));
    let expr_binary = index
      .expr_raw
      .as_deref()
      .is_none_or(|raw| raw.starts_with(&magic));
    if !pred_binary {
      // A SQL-text predicate belongs to the host-evaluated arbiter path; a
      // text expression key cannot be probed against stored entries here.
      if index.expr_raw.is_some() {
        continue;
      }
      let Some(host) = pl_host.as_deref_mut() else {
        continue;
      };
      let found = partial_conflict(
        index,
        PartialProbe {
          store,
          table,
          projection,
          row,
          handle,
          pl_host: host,
        },
        txn,
      )
      .await?;
      if let Some(found) = found {
        return Ok(Some(found));
      }
      continue;
    }
    if !expr_binary {
      continue;
    }
    // Binary (or absent) predicates and expression keys compile into an
    // `IndexSpec`, so the probe is one key lookup instead of a table scan.
    let Some(spec) = compile_binary_spec(table, index)? else {
      continue;
    };
    let Some((found_handle, value_li)) = probe_spec_conflict(
      &spec,
      SpecProbe {
        store,
        projection,
        handle,
      },
      &index_row,
      &probe_handle,
      txn,
    )
    .await?
    else {
      continue;
    };
    return Ok(Some((found_handle, value_li, arbiter_name(table, index))));
  }
  Ok(None)
}

/// Compiles one binary index definition into a probe specification.
fn compile_binary_spec(table: &TableMeta, index: &IndexMeta) -> PgResult<Option<IndexSpec>> {
  let magic = EXPR_MAGIC.to_le_bytes();
  let slot_col_li: Vec<ColId> = table
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .map(|col| col.col_id)
    .collect();
  let pred = match index.pred_raw.as_deref() {
    None => None,
    Some(raw) if raw.starts_with(&magic) => Some(
      compile_expr(raw, slot_col_li.clone())
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?,
    ),
    Some(_) => return Ok(None),
  };
  let expr = match index.expr_raw.as_deref() {
    None => None,
    Some(raw) if raw.starts_with(&magic) => Some(
      compile_expr(raw, slot_col_li)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?,
    ),
    Some(_) => return Ok(None),
  };
  IndexSpec::from_meta(
    table.tenant_id,
    table.phys_table_id,
    table.scope_id,
    index,
    pred,
    expr,
  )
  .map(Some)
  .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))
}

/// Row and handle facts shared by one compiled-index probe.
struct SpecProbe<'a> {
  store: &'a TableStore,
  projection: &'a [ColId],
  handle: Option<&'a Handle>,
}

/// Probes one compiled unique index for the row that a new write would hit.
async fn probe_spec_conflict(
  spec: &IndexSpec,
  probe: SpecProbe<'_>,
  index_row: &IndexRow,
  probe_handle: &Handle,
  txn: &mut SqlTxn,
) -> PgResult<Option<(Handle, Vec<(ColId, OwnedDatum)>)>> {
  let SpecProbe {
    store,
    projection,
    handle,
  } = probe;
  let Some(entry) = spec.entry(index_row, probe_handle).map_err(store_diag)? else {
    return Ok(None);
  };
  // `NULLS DISTINCT` demotes a key bearing NULL to a non-unique tail, so such
  // a row never conflicts with another NULL key.
  if entry.value == NON_UNIQUE_INDEX_VALUE.as_slice()
    || entry.value.first() == Some(&LOCAL_INCLUDE_TAG)
  {
    return Ok(None);
  }
  let Some(raw) = pinned(|| txn.get(&entry.key)).await.map_err(store_diag)? else {
    return Ok(None);
  };
  let decoded = spec
    .decode(&IndexEntry {
      key: entry.key,
      value: raw,
    })
    .map_err(store_diag)?;
  if handle == Some(&decoded.handle) {
    return Ok(None);
  }
  let value_li = pinned(|| store.get(txn, &decoded.handle, projection))
    .await
    .map_err(store_diag)?;
  Ok(value_li.map(|value_li| (decoded.handle, value_li)))
}

/// Finds a conflicting row for one partial unique index.
///
/// The predicate is stored as SQL text, so it is evaluated through the PL host
/// exactly like a `CHECK` constraint. Both the incoming row and every candidate
/// row must satisfy it; otherwise the index does not cover them.
async fn partial_conflict(
  index: &IndexMeta,
  probe: PartialProbe<'_>,
  txn: &mut SqlTxn,
) -> PgResult<Option<(Handle, Vec<(ColId, OwnedDatum)>, String)>> {
  let PartialProbe {
    store,
    table,
    projection,
    row,
    handle,
    pl_host,
  } = probe;
  let Some(pred_sql) = index_pred_sql(index) else {
    return Ok(None);
  };
  // A NULL key value never equals another row in a standard unique index.
  if !index.nulls_not_distinct
    && index
      .key_col_li
      .iter()
      .any(|col| col_value(row, *col).is_null())
  {
    return Ok(None);
  }
  let row_img = to_row_image(table, row);
  if !predicate_holds(pl_host, table, pred_sql, &row_img)? {
    return Ok(None);
  }
  let existing_li = pinned(|| store.scan(txn, None, None, SCAN_LIMIT, projection))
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
    let existing_img = to_row_image(table, &existing_row);
    if !predicate_holds(pl_host, table, pred_sql, &existing_img)? {
      continue;
    }
    return Ok(Some((
      existing_handle,
      existing_row,
      arbiter_name(table, index),
    )));
  }
  Ok(None)
}

/// Inputs of one partial-unique probe on a rewritten `UPDATE` row.
pub(super) struct UpdateProbe<'a> {
  pub(super) store: &'a TableStore,
  pub(super) table: &'a TableMeta,
  pub(super) projection: &'a [ColId],
  pub(super) row: &'a [(ColId, OwnedDatum)],
  /// Row currently being replaced; it cannot conflict with itself. A row moved
  /// to another partition has no counterpart in the destination store.
  pub(super) exclude: Option<&'a Handle>,
  /// Key columns already probed by the arbiter, which must not be rechecked.
  pub(super) skip_col_li: Option<&'a [ColId]>,
}

/// Reports the first partial unique conflict a rewritten `UPDATE` row would
/// introduce, ignoring the row currently being replaced.
pub(super) async fn find_update_conflict(
  probe: UpdateProbe<'_>,
  pl_host: &mut EmbedRoutineHost,
  txn: &mut SqlTxn,
) -> PgResult<Option<String>> {
  let UpdateProbe {
    store,
    table,
    projection,
    row,
    exclude,
    skip_col_li,
  } = probe;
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
    // A binary predicate is compiled into the storage layer's unique
    // assertion, so a rewrite is already rejected on write.
    if pred_raw.starts_with(&magic) {
      continue;
    }
    // The arbiter probe already covered an index over the same key columns,
    // so rechecking it here would only risk reporting the same conflict twice.
    if let Some(skip) = skip_col_li
      && !skip.is_empty()
      && col_set(&index.key_col_li) == col_set(skip)
    {
      continue;
    }
    let found = partial_conflict(
      index,
      PartialProbe {
        store,
        table,
        projection,
        row,
        handle: exclude,
        pl_host: &mut *pl_host,
      },
      txn,
    )
    .await?;
    if let Some((.., name)) = found {
      return Ok(Some(name));
    }
  }
  Ok(None)
}

/// Rejects a row that would violate a partial unique index.
///
/// `exclude` names the row being replaced, and `skip_col_li` names key columns
/// an arbiter probe already covered.
pub(super) async fn check_partial_unique(
  store: &TableStore,
  row: &[(ColId, OwnedDatum)],
  exclude: Option<&Handle>,
  skip_col_li: Option<&[ColId]>,
  pl_host: &mut EmbedRoutineHost,
  txn: &mut SqlTxn,
) -> PgResult<()> {
  let table = store.meta();
  let projection = store.full_projection();
  let found = find_update_conflict(
    UpdateProbe {
      store,
      table,
      projection: &projection,
      row,
      exclude,
      skip_col_li,
    },
    pl_host,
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
  Ok(())
}

/// Probes every partial unique index a rewritten `UPDATE` row would hit.
pub(super) async fn check_update_partial_unique(
  store: &TableStore,
  row: &[(ColId, OwnedDatum)],
  exclude: Option<&Handle>,
  pl_host: &mut EmbedRoutineHost,
  txn: &mut SqlTxn,
) -> PgResult<()> {
  check_partial_unique(store, row, exclude, None, pl_host, txn).await
}

/// Probes every partial unique index a fresh `INSERT` row would hit.
///
/// `skip_col_li` names key columns the arbiter probe already covered. An
/// expression arbiter passes `None` so every other partial unique index is
/// still checked instead of being silently skipped.
pub(super) async fn check_insert_partial_unique(
  store: &TableStore,
  row: &[(ColId, OwnedDatum)],
  skip_col_li: Option<&[ColId]>,
  pl_host: &mut EmbedRoutineHost,
  txn: &mut SqlTxn,
) -> PgResult<()> {
  check_partial_unique(store, row, None, skip_col_li, pl_host, txn).await
}

/// Decodes a partial-index predicate stored as SQL text.
fn index_pred_sql(index: &IndexMeta) -> Option<&str> {
  let raw = index.pred_raw.as_deref()?;
  // Compiled expression payloads start with the binary `EXPR_MAGIC` prefix and
  // are not SQL text, so they cannot be handed to the PL binder.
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
