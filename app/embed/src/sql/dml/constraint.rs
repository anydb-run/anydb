//! Row constraint validation: enums, NOT NULL, CHECK and foreign keys.

use super::*;

/// Inputs of one row constraint validation pass.
pub(super) struct ValidateReq<'a> {
  pub(super) bridge: &'a BridgeCtx<'a>,
  pub(super) table: &'a TableMeta,
  pub(super) fk_li: &'a [ForeignKey],
  pub(super) row: &'a [(ColId, OwnedDatum)],
  pub(super) row_img: Option<&'a RowImage>,
  pub(super) pl_host: Option<&'a mut EmbedRoutineHost>,
  pub(super) txn: &'a mut SqlTxn,
}

pub(super) async fn validate_row_constraint(req: ValidateReq<'_>) -> PgResult<()> {
  let ValidateReq {
    bridge,
    table,
    fk_li,
    row,
    row_img,
    mut pl_host,
    txn,
  } = req;
  // 0. User-defined enum labels.
  validate_enum_row(bridge, table, row)?;
  // 1. NOT NULL columns and explicit NOT NULL constraints.
  for col in &table.column_li {
    if col.dropped || !col.not_null {
      continue;
    }
    if col_value(row, col.col_id).is_null() {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_NOT_NULL_VIOLATION,
          format!(
            "null value in column \"{}\" violates not-null constraint",
            col.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_column(col.name.as_str()),
      ));
    }
  }
  for constraint in &table.constraint_li {
    match constraint.kind {
      ConstraintKind::NotNull => {
        for cid in &constraint.col_li {
          if col_value(row, *cid).is_null() {
            let col_name = table.column(*cid).map_or("?", |c| c.name.as_str());
            return Err(Box::new(
              PgDiag::new(
                SQLSTATE_NOT_NULL_VIOLATION,
                format!("null value in column \"{col_name}\" violates not-null constraint"),
              )
              .with_table(table.name.as_str())
              .with_column(col_name)
              .with_constraint(constraint.name.as_str()),
            ));
          }
        }
      }
      ConstraintKind::Check => {
        if let Some(raw) = &constraint.expr_raw
          && let Ok(expr_sql) = from_utf8(raw)
          && let Some(host) = pl_host.as_deref_mut()
        {
          let owned_img;
          let check_img = match row_img {
            Some(img) => img,
            None => {
              owned_img = to_row_image(table, row);
              &owned_img
            }
          };
          let ok = host
            .eval_row_expr(table, expr_sql, None, Some(check_img))
            .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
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
      }
      _ => {}
    }
  }

  // 2. Foreign key checks against referenced tables.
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
          .find(|c| c.name.as_str() == name.as_str())
          .map(|c| c.col_id)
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
      // Reference columns covered by a b-tree index are probed by prefix
      // instead of scanning the referenced table.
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
        .scan(txn, None, None, SCAN_LIMIT, &ref_col_li)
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
///
/// Index entries store the referenced column's own storage type, so every child
/// value is coerced to that type before encoding; otherwise a cross-type key
/// (for example `INT4` into a `NUMERIC` unique index) would carry a different
/// typed tag and miss the stored entry. `None` means the child value cannot be
/// represented in the referenced type and therefore cannot match any row.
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
fn fk_index_of<'a>(ref_meta: &'a TableMeta, ref_col_li: &[ColId]) -> Option<&'a IndexMeta> {
  ref_meta.index_li.iter().find(|index| {
    index.kind == IndexKind::BTree
      && index.state.is_public()
      && index.key_attr_li.is_empty()
      && index.expr_raw.is_none()
      && index.pred_raw.is_none()
      && same_col_set(&index.key_col_li, ref_col_li)
  })
}

/// Rejects a label missing from one user-defined enum type.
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
        let element = raw.get_owned(index).unwrap_or(OwnedDatum::Null);
        check_enum_label(item, &element)?;
      }
      Ok(())
    }
    _ => Ok(()),
  }
}

/// Validates enum labels and NOT NULL for a table without CHECK or FK rules.
///
/// The point-update fast path only reaches tables whose checks, generated
/// columns and foreign keys were already excluded at prepare time, so this
/// narrower pass reuses the same diagnostics as the generic validator.
pub(crate) fn validate_fast_update_row(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<()> {
  validate_enum_row(bridge, table, row)?;
  for col in &table.column_li {
    if col.dropped || !col.not_null {
      continue;
    }
    if col_value(row, col.col_id).is_null() {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_NOT_NULL_VIOLATION,
          format!(
            "null value in column \"{}\" violates not-null constraint",
            col.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_column(col.name.as_str()),
      ));
    }
  }
  for constraint in &table.constraint_li {
    if constraint.kind != ConstraintKind::NotNull {
      continue;
    }
    for cid in &constraint.col_li {
      if col_value(row, *cid).is_null() {
        let col_name = table.column(*cid).map_or("?", |col| col.name.as_str());
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!("null value in column \"{col_name}\" violates not-null constraint"),
          )
          .with_table(table.name.as_str())
          .with_column(col_name)
          .with_constraint(constraint.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}

/// Validates every enum-typed column of one row.
fn validate_enum_row(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<()> {
  if !table
    .column_li
    .iter()
    .any(|col| col.enum_type_oid.is_some())
  {
    return Ok(());
  }
  let dir = bridge.engine.dir.borrow();
  for col in &table.column_li {
    let Some(oid) = col.enum_type_oid else {
      continue;
    };
    let Some(item) = dir.enum_by_oid(bridge.auth.tenant_id, bridge.auth.db_id, oid) else {
      continue;
    };
    check_enum_label(item, &col_value(row, col.col_id))?;
  }
  Ok(())
}
