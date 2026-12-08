//! `ON CONFLICT` arbiter probing across the primary key and unique indexes.

use anydb_index::EXPR_MAGIC;

use super::*;

/// Inputs shared by every partial-index probe of one row.
struct PartialProbe<'a> {
  store: &'a TableStore,
  table: &'a TableMeta,
  projection: &'a [ColId],
  row: &'a [(ColId, OwnedDatum)],
  /// Row being replaced; a candidate with this handle is not a conflict.
  handle: Option<&'a Handle>,
  pl_host: &'a mut PlSessionHost,
}

/// One arbiter probe request against a table or partition child.
pub(super) struct ConflictProbe<'a> {
  pub(super) store: &'a TableStore,
  pub(super) table: &'a TableMeta,
  pub(super) projection: &'a [ColId],
  pub(super) row: &'a [(ColId, OwnedDatum)],
  pub(super) handle: Option<&'a Handle>,
  pub(super) arbiter: Option<&'a [ColId]>,
  /// Host used to evaluate a partial-index predicate written as SQL text.
  pub(super) pl_host: Option<&'a mut PlSessionHost>,
}

/// Whether the table maintains a unique index with a partial predicate.
///
/// Such an index is not encoded by the storage layer, so the DML path must
/// probe it row by row instead of relying on the write assertion.
pub(super) fn has_partial_unique(table: &TableMeta) -> bool {
  table
    .index_li
    .iter()
    .any(|index| index.unique && index.state.maintains_write() && index.pred_raw.is_some())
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
    pl_host,
  } = probe;
  let mut pl_host = pl_host;
  // A targetless `ON CONFLICT DO NOTHING` accepts any unique violation, while
  // a targeted clause may only absorb the arbiter index it names.
  let target_li = arbiter.filter(|col_li| !col_li.is_empty());
  let pk_arbiter = target_li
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
  for index in &table.index_li {
    if !index.unique
      || !index.state.maintains_write()
      || index.key_col_li.is_empty()
      || index.expr_raw.is_some()
    {
      continue;
    }
    if let Some(target) = target_li
      && col_set(&index.key_col_li) != col_set(target)
    {
      continue;
    }
    if index.pred_raw.is_some() {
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
    let Ok(spec) = IndexSpec::from_meta(
      table.tenant_id,
      table.phys_table_id,
      table.scope_id,
      index,
      None,
      None,
    ) else {
      continue;
    };
    let Some(entry) = spec.entry(&index_row, &probe_handle).map_err(store_diag)? else {
      continue;
    };
    let Some(raw) = pinned(|| txn.get(&entry.key)).await.map_err(store_diag)? else {
      continue;
    };
    let decoded = spec
      .decode(&IndexEntry {
        key: entry.key,
        value: raw,
      })
      .map_err(store_diag)?;
    if handle == Some(&decoded.handle) {
      continue;
    }
    if let Some(value_li) = pinned(|| store.get(txn, &decoded.handle, projection))
      .await
      .map_err(store_diag)?
    {
      return Ok(Some((decoded.handle, value_li, arbiter_name(table, index))));
    }
  }
  Ok(None)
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
  /// Row currently being replaced; it cannot conflict with itself.
  pub(super) exclude: &'a Handle,
}

/// Reports the first partial unique conflict a rewritten `UPDATE` row would
/// introduce, ignoring the row currently being replaced.
pub(super) async fn find_update_conflict(
  probe: UpdateProbe<'_>,
  pl_host: &mut PlSessionHost,
  txn: &mut SqlTxn,
) -> PgResult<Option<String>> {
  let UpdateProbe {
    store,
    table,
    projection,
    row,
    exclude,
  } = probe;
  for index in &table.index_li {
    if !index.unique
      || !index.state.maintains_write()
      || index.key_col_li.is_empty()
      || index.expr_raw.is_some()
      || index.pred_raw.is_none()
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
        handle: Some(exclude),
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
  pl_host: &mut PlSessionHost,
  table: &TableMeta,
  pred_sql: &str,
  row_img: &RowImage,
) -> PgResult<bool> {
  let value = pl_host
    .eval_row_expr(table, pred_sql, None, Some(row_img))
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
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
