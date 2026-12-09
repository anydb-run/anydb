//! Row constraint validation: enums, NOT NULL, CHECK and foreign keys.

use super::*;
use crate::pl_host::EmbedRoutineHost;

const SQLSTATE_NOT_NULL_VIOLATION: &str = "23502";
const SQLSTATE_FOREIGN_KEY_VIOLATION: &str = "23503";
const SQLSTATE_CHECK_VIOLATION: &str = "23514";

/// Rejects a value outside one user-defined enum type.
fn check_enum_label(item: &EnumTypeMeta, value: &OwnedDatum) -> PgResult<()> {
  match value {
    OwnedDatum::Text(text) => {
      if !item.has_label(text.as_str()) {
        return Err(pg_error(
          "22P02",
          format!(
            "invalid input value for enum {}: \"{}\"",
            item.name.as_str(),
            text.as_str()
          ),
        ));
      }
      Ok(())
    }
    OwnedDatum::Array(array) => {
      let raw = array.as_ref();
      for index in 0..raw.len() {
        check_enum_label(item, &raw.get_owned(index).unwrap_or(OwnedDatum::Null))?;
      }
      Ok(())
    }
    _ => Ok(()),
  }
}

/// Validates enum labels and NOT NULL columns of one parent-order row.
pub(super) fn validate_enum_not_null(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  projection: &[ColId],
  row: &[OwnedDatum],
) -> PgResult<()> {
  if table
    .column_li
    .iter()
    .any(|col| col.enum_type_oid.is_some())
  {
    let dir = bridge.engine.dir.borrow();
    for col in &table.column_li {
      let Some(oid) = col.enum_type_oid else {
        continue;
      };
      let Some(item) = dir.enum_by_oid(bridge.auth.tenant_id, bridge.auth.db_id, oid) else {
        continue;
      };
      let value = col_value(&column_pairs(projection, row), col.col_id);
      check_enum_label(item, &value)?;
    }
  }
  for (col, value) in projection.iter().zip(row) {
    let Some(column) = table.column(*col) else {
      continue;
    };
    if !column.dropped && column.not_null && value.is_null() {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_NOT_NULL_VIOLATION,
          format!(
            "null value in column \"{}\" violates not-null constraint",
            column.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_column(column.name.as_str()),
      ));
    }
  }
  for constraint in &table.constraint_li {
    if constraint.kind != ConstraintKind::NotNull {
      continue;
    }
    for cid in &constraint.col_li {
      if col_value(&column_pairs(projection, row), *cid).is_null() {
        let name = table.column(*cid).map_or("?", |col| col.name.as_str());
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!("null value in column \"{name}\" violates not-null constraint"),
          )
          .with_table(table.name.as_str())
          .with_column(name)
          .with_constraint(constraint.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}

/// Builds the column-keyed view of one parent-order row.
fn column_pairs(projection: &[ColId], row: &[OwnedDatum]) -> Vec<(ColId, OwnedDatum)> {
  projection
    .iter()
    .copied()
    .zip(row.iter().cloned())
    .collect()
}

/// Evaluates every enforced `CHECK` constraint over one image.
pub(super) fn validate_check_li(
  table: &TableMeta,
  image: &RowImage,
  host: &mut EmbedRoutineHost,
) -> PgResult<()> {
  for constraint in &table.constraint_li {
    if constraint.kind != ConstraintKind::Check || !constraint.conenforced {
      continue;
    }
    let Some(raw) = &constraint.expr_raw else {
      continue;
    };
    let Ok(expr_sql) = from_utf8(raw) else {
      continue;
    };
    let ok = host
      .eval_row_expr(table, expr_sql, None, Some(image))
      .map_err(pl_diag_err)?;
    if matches!(ok, OwnedDatum::Bool(false)) {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "new row for relation \"{}\" violates check constraint \"{}\"",
            table.name.as_str(),
            constraint.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_constraint(constraint.name.as_str()),
      ));
    }
  }
  Ok(())
}

/// Validates the foreign keys of one written row against the referenced tables.
pub(super) async fn validate_fk_li(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  fk_li: &[ForeignKey],
  row: &[(ColId, OwnedDatum)],
  txn: &mut SqlTxn,
) -> PgResult<()> {
  for fk in fk_li {
    let mut fk_val_li = Vec::with_capacity(fk.col_li.len());
    for cid in &fk.col_li {
      fk_val_li.push(col_value(row, *cid));
    }
    if fk_val_li.iter().any(OwnedDatum::is_null) {
      continue;
    }
    let ref_meta = bridge
      .engine
      .dir
      .borrow()
      .table(
        bridge.auth.tenant_id,
        bridge.auth.db_id,
        fk.ref_table.as_str(),
      )
      .map(|embed| embed.meta.clone());
    let Some(ref_meta) = ref_meta else {
      continue;
    };
    let ref_col_li: Vec<ColId> = fk
      .ref_col_name_li
      .iter()
      .filter_map(|name| {
        ref_meta
          .column_li
          .iter()
          .find(|column| column.name.as_str() == name.as_str())
          .map(|column| column.col_id)
      })
      .collect();
    if ref_col_li.len() != fk_val_li.len() {
      continue;
    }
    let ref_store = TableStore::new(ref_meta.clone(), handle_col(&ref_meta)).map_err(store_diag)?;
    let pk_cnt = pk_col_li(&ref_meta).map_or(0, <[ColId]>::len);
    let paired: Vec<(ColId, OwnedDatum)> = ref_col_li
      .iter()
      .copied()
      .zip(fk_val_li.iter().cloned())
      .collect();
    let matched = if ref_col_li.len() == pk_cnt
      && let Some(ref_handle) = encode_pk_handle(&ref_meta, &paired)
    {
      ref_store
        .get(txn, &ref_handle, &ref_col_li)
        .await
        .map_err(store_diag)?
        .is_some()
    } else if let Some(index) = fk_index_of(&ref_meta, &ref_col_li) {
      let spec = IndexSpec::from_meta(
        ref_meta.tenant_id,
        ref_meta.phys_table_id,
        ref_meta.scope_id,
        index,
        None,
        None,
      )
      .map_err(store_diag)?;
      match fk_index_probe_key(&ref_meta, &spec, &ref_col_li, &fk_val_li)? {
        Some(start) => match strinc(&start) {
          Some(stop) => !txn
            .scan(&start, &stop, 1)
            .await
            .map_err(store_diag)?
            .is_empty(),
          None => false,
        },
        None => false,
      }
    } else {
      let existing = ref_store
        .scan(txn, None, None, u32::MAX, &ref_col_li)
        .await
        .map_err(store_diag)?;
      existing.iter().any(|(_, ref_row)| {
        ref_col_li.iter().zip(&fk_val_li).all(|(cid, expected)| {
          let actual = col_value(ref_row, *cid);
          cmp_datum(&actual, expected) == Ordering::Equal
        })
      })
    };
    if !matched {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_FOREIGN_KEY_VIOLATION,
          format!(
            "insert or update on table \"{}\" violates foreign key constraint \"{}\"",
            table.name.as_str(),
            fk.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_constraint(fk.name.as_str()),
      ));
    }
  }
  Ok(())
}

/// Encodes the b-tree probe key of one foreign-key lookup.
fn fk_index_probe_key(
  ref_meta: &TableMeta,
  spec: &IndexSpec,
  ref_col_li: &[ColId],
  fk_val_li: &[OwnedDatum],
) -> PgResult<Option<Vec<u8>>> {
  let mut key_buf = IndexKeyBuf::new();
  index_prefix_into(
    spec.phys_table_id,
    spec.index_id,
    spec.scope_id,
    &mut key_buf,
  )
  .map_err(store_diag)?;
  for cid in &spec.key_col_li {
    let Some(pos) = ref_col_li.iter().position(|col| col == cid) else {
      return Ok(None);
    };
    let Some(col) = ref_meta.column(*cid) else {
      return Ok(None);
    };
    let Ok(value) = coerce_for_column(col, fk_val_li[pos].clone()) else {
      return Ok(None);
    };
    encode_key_col_into(value.as_datum(), &mut key_buf).map_err(store_diag)?;
  }
  Ok(Some(key_buf.into_vec()))
}

/// Finds a maintained b-tree index whose key columns cover `ref_col_li`.
fn fk_index_of<'a>(
  ref_meta: &'a TableMeta,
  ref_col_li: &[ColId],
) -> Option<&'a anydb_catalog::IndexMeta> {
  ref_meta.index_li.iter().find(|index| {
    index.kind == IndexKind::BTree
      && index.state.is_public()
      && index.key_attr_li.is_empty()
      && index.expr_raw.is_none()
      && index.pred_raw.is_none()
      && same_col_set(&index.key_col_li, ref_col_li)
  })
}

/// Validates enum labels and NOT NULL for a table without CHECK or FK rules.
pub(crate) fn validate_fast_update_row(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<()> {
  let projection: Vec<ColId> = row.iter().map(|(col, _)| *col).collect();
  let values: Vec<OwnedDatum> = row.iter().map(|(_, value)| value.clone()).collect();
  validate_enum_not_null(bridge, table, &projection, &values)
}
