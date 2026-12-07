//! `ON CONFLICT` arbiter probing across the primary key and unique indexes.

use super::*;

/// One arbiter probe request against a table or partition child.
pub(super) struct ConflictProbe<'a> {
  pub(super) store: &'a TableStore,
  pub(super) table: &'a TableMeta,
  pub(super) projection: &'a [ColId],
  pub(super) row: &'a [(ColId, OwnedDatum)],
  pub(super) handle: Option<&'a Handle>,
  pub(super) arbiter: Option<&'a [ColId]>,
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
  } = probe;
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
      || index.pred_raw.is_some()
    {
      continue;
    }
    if let Some(target) = target_li
      && col_set(&index.key_col_li) != col_set(target)
    {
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
      let name = table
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
        );
      return Ok(Some((decoded.handle, value_li, name)));
    }
  }
  Ok(None)
}
