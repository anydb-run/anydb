//! Row constraint validation: enums, NOT NULL, CHECK and foreign keys.

use anydb_kv::KvClient;
use anydb_pg_err::{SQLSTATE_INTERNAL_ERROR, SQLSTATE_UNDEFINED_OBJECT};
use ihash::HashMap;

use super::{util_bridge::IncomingFk, *};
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
///
/// Every value is read by its projection slot, so a dropped column that kept
/// its descriptor slot never shifts the validation onto the wrong column.
pub(super) fn validate_enum_not_null<B: KvClient>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  projection: &[ColId],
  row: &[OwnedDatum],
) -> PgResult<()> {
  let has_enum = table
    .column_li
    .iter()
    .any(|col| col.enum_type_oid.is_some());
  let slot_by_col: ihash::HashMap<ColId, usize> = {
    let mut map = HashMap::default();
    for (slot, col) in projection.iter().enumerate() {
      map.entry(*col).or_insert(slot);
    }
    map
  };
  let dir = bridge.engine.catalog.dir.borrow();
  for (slot, col) in projection.iter().enumerate() {
    let Some(column) = table.column(*col) else {
      continue;
    };
    if column.dropped {
      continue;
    }
    let Some(value) = row.get(slot) else {
      continue;
    };
    if has_enum
      && let Some(oid) = column.enum_type_oid
      && let Some(item) = dir.enum_by_oid(bridge.auth.tenant_id, bridge.auth.db_id, oid)
    {
      check_enum_label(item, value)?;
    }
    if column.not_null && value.is_null() {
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
      let Some(slot) = slot_by_col.get(cid).copied() else {
        continue;
      };
      let Some(column) = table.column(*cid) else {
        continue;
      };
      if column.dropped {
        continue;
      }
      if row.get(slot).is_none_or(OwnedDatum::is_null) {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!(
              "null value in column \"{}\" violates not-null constraint",
              column.name.as_str()
            ),
          )
          .with_table(table.name.as_str())
          .with_column(column.name.as_str())
          .with_constraint(constraint.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}

/// Evaluates every enforced `CHECK` constraint over one image.
pub(super) fn validate_check_li<B: KvClient>(
  table: &TableMeta,
  image: &RowImage,
  host: &mut EmbedRoutineHost<B>,
) -> PgResult<()> {
  for constraint in &table.constraint_li {
    if constraint.kind != ConstraintKind::Check || !constraint.conenforced {
      continue;
    }
    let Some(raw) = &constraint.expr_raw else {
      continue;
    };
    // A stored CHECK expression is written by this engine in UTF-8, so bytes
    // that fail to decode mean a corrupt catalog entry that must fail the
    // statement instead of silently skipping the validation.
    let expr_sql = str::from_utf8(raw).map_err(|_| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!(
          "check constraint \"{}\" expression is not valid UTF-8",
          constraint.name.as_str()
        ),
      )
    })?;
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
///
/// A partitioned referenced table owns no rows in the parent, so every leaf is
/// probed. A match takes a `KEY SHARE` lock on the referenced row, which keeps a
/// concurrent reader from deleting it and leaving an orphan under a weaker
/// isolation level.
pub(super) async fn validate_fk_li<B: KvClient>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  fk_li: &[ForeignKey],
  row: &[(ColId, OwnedDatum)],
  txn: &mut SqlTxn<B>,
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
      .catalog
      .dir
      .borrow()
      .table(
        bridge.auth.tenant_id,
        bridge.auth.db_id,
        fk.ref_table.as_str(),
      )
      .map(|embed| embed.meta.clone())
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!(
            "relation \"{}\" referenced by foreign key \"{}\" does not exist",
            fk.ref_table.as_str(),
            fk.name.as_str()
          ),
        )
      })?;
    let ref_col_li: Vec<ColId> = fk
      .ref_col_name_li
      .iter()
      .map(|name| {
        // Column identifiers are case-insensitive in PostgreSQL, so the match
        // follows the same ASCII-case folding as the incoming-FK resolver.
        ref_meta
          .column_li
          .iter()
          .find(|column| {
            !column.dropped && column.name.as_str().eq_ignore_ascii_case(name.as_str())
          })
          .map(|column| column.col_id)
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_UNDEFINED_COLUMN,
              format!("column \"{}\" does not exist", name.as_str()),
            )
          })
      })
      .collect::<PgResult<_>>()?;
    let leaf_li =
      super::partition::collect_target_store_li(bridge, &ref_meta, handle_col(&ref_meta))?;
    let mut matched = false;
    for (_, child_meta, store) in &leaf_li {
      if ref_match(txn, &ref_meta, child_meta, store, &ref_col_li, &fk_val_li).await? {
        matched = true;
        break;
      }
    }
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

/// Tests one referenced leaf/table for a matching parent row.
async fn ref_match<B: KvClient>(
  txn: &mut SqlTxn<B>,
  ref_meta: &TableMeta,
  child_meta: &TableMeta,
  store: &TableStore,
  ref_col_li: &[ColId],
  fk_val_li: &[OwnedDatum],
) -> PgResult<bool> {
  let child_col_li = image::child_projection(ref_meta, child_meta, ref_col_li);
  if child_col_li.len() != fk_val_li.len() {
    return Ok(false);
  }
  let paired: Vec<(ColId, OwnedDatum)> = child_col_li
    .iter()
    .copied()
    .zip(fk_val_li.iter().cloned())
    .collect();
  let pk_cnt = pk_col_li(child_meta).map_or(0, <[ColId]>::len);
  if child_col_li.len() == pk_cnt
    && let Some(handle) = encode_pk_handle(child_meta, &paired)
  {
    return lock_exists(txn, store, &handle).await;
  }
  if let Some(index) = fk_index_of(child_meta, &child_col_li) {
    let spec = IndexSpec::from_meta(
      child_meta.tenant_id,
      child_meta.phys_table_id,
      child_meta.scope_id,
      index,
      None,
      None,
    )
    .map_err(error_diag)?;
    if txn.isolation().is_serializable() {
      txn
        .track_epoch(child_meta.phys_table_id, child_meta.scope_id)
        .await
        .map_err(store_error_diag)?;
    }
    let Some(start) = fk_index_probe_key(child_meta, &spec, &child_col_li, fk_val_li)? else {
      return Ok(false);
    };
    let Some(stop) = strinc(&start) else {
      return Ok(false);
    };
    let pair_li = txn.scan(&start, &stop, 1).await.map_err(store_error_diag)?;
    let Some((key, value)) = pair_li.into_iter().next() else {
      return Ok(false);
    };
    let decoded = spec
      .decode(&IndexEntry { key, value })
      .map_err(error_diag)?;
    return lock_exists(txn, store, &decoded.handle).await;
  }
  let existing = super::scan::scan_table_all(txn, store, &child_col_li).await?;
  for (raw_key, ref_row) in existing {
    let matched = child_col_li.iter().zip(fk_val_li).all(|(cid, expected)| {
      let actual = col_value(&ref_row, *cid);
      cmp_datum(&actual, expected) == Ordering::Equal
    });
    if matched {
      let handle = store
        .decode_row_handle(&raw_key)
        .map_err(store_error_diag)?;
      return lock_exists(txn, store, &handle).await;
    }
  }
  Ok(false)
}

/// Locks one referenced row with `KEY SHARE` and reports whether it exists.
async fn lock_exists<B: KvClient>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  handle: &Handle,
) -> PgResult<bool> {
  let key = store.row_key(handle);
  Ok(
    txn
      .get_for_update(&key, LockStrength::KeyShare, LockWait::Block)
      .await
      .map_err(store_error_diag)?
      .is_some(),
  )
}

/// Encodes the b-tree probe key of one foreign-key lookup.
fn fk_index_probe_key(
  ref_meta: &TableMeta,
  spec: &IndexSpec,
  ref_col_li: &[ColId],
  fk_val_li: &[OwnedDatum],
) -> PgResult<Option<Vec<u8>>> {
  let mut ref_pos: ihash::HashMap<ColId, usize> = HashMap::default();
  for (pos, col) in ref_col_li.iter().enumerate() {
    ref_pos.entry(*col).or_insert(pos);
  }
  let mut key_buf = IndexKeyBuf::new();
  index_prefix_into(
    spec.phys_table_id,
    spec.index_id,
    spec.scope_id,
    &mut key_buf,
  )
  .map_err(error_diag)?;
  for cid in &spec.key_col_li {
    let Some(pos) = ref_pos.get(cid).copied() else {
      return Ok(None);
    };
    let Some(col) = ref_meta.column(*cid) else {
      return Ok(None);
    };
    let Ok(value) = coerce_for_column(col, fk_val_li[pos].clone()) else {
      return Ok(None);
    };
    encode_key_col_into(value.as_datum(), &mut key_buf).map_err(error_diag)?;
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
pub(crate) fn validate_fast_update_row<B: KvClient>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<()> {
  let projection: Vec<ColId> = row.iter().map(|(col, _)| *col).collect();
  let val_li: Vec<OwnedDatum> = row.iter().map(|(_, value)| value.clone()).collect();
  validate_enum_not_null(bridge, table, &projection, &val_li)
}

/// Resolves the parent columns one foreign key references.
fn incoming_ref_col_li(parent: &TableMeta, fk: &ForeignKey) -> PgResult<Vec<ColId>> {
  if fk.ref_col_name_li.is_empty() {
    return pk_col_li(parent).map(<[ColId]>::to_vec).ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!(
          "foreign key \"{}\" references a table without a primary key",
          fk.name.as_str()
        ),
      )
    });
  }
  fk.ref_col_name_li
    .iter()
    .map(|name| {
      parent
        .column_li
        .iter()
        .find(|column| !column.dropped && column.name.as_str().eq_ignore_ascii_case(name.as_str()))
        .map(|column| column.col_id)
        .ok_or_else(|| {
          pg_error(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{}\" does not exist", name.as_str()),
          )
        })
    })
    .collect()
}

/// Rejects deleting or re-keying a parent row that still has referencing rows.
///
/// `old_row` holds the row image that owns the current key. A non-`None`
/// `new_row` is the post-`UPDATE` image; when the referenced key is unchanged
/// the children stay valid and no probe runs. Cascading actions are not
/// modelled because `anydb_plan::ForeignKey` carries no `ON DELETE`/`ON UPDATE`
/// action yet, so every violation is reported as `RESTRICT`.
pub(super) async fn validate_incoming_fk_li<B: KvClient>(
  bridge: &BridgeCtx<'_, B>,
  parent: &TableMeta,
  incoming_li: &[IncomingFk],
  old_row: &[(ColId, OwnedDatum)],
  new_row: Option<&[(ColId, OwnedDatum)]>,
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
  for incoming in incoming_li {
    let ref_col_li = incoming_ref_col_li(parent, &incoming.fk)?;
    let old_val_li: Vec<OwnedDatum> = ref_col_li
      .iter()
      .map(|col_id| col_value(old_row, *col_id))
      .collect();
    if old_val_li.iter().any(OwnedDatum::is_null) {
      continue;
    }
    if let Some(new_row) = new_row {
      let key_unchanged = ref_col_li
        .iter()
        .zip(&old_val_li)
        .all(|(col_id, old)| cmp_datum(&col_value(new_row, *col_id), old) == Ordering::Equal);
      if key_unchanged {
        continue;
      }
    }
    let leaf_li = super::partition::collect_target_store_li(
      bridge,
      &incoming.child,
      handle_col(&incoming.child),
    )?;
    for (_, leaf_meta, store) in &leaf_li {
      if ref_match(txn, parent, leaf_meta, store, &ref_col_li, &old_val_li).await? {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_FOREIGN_KEY_VIOLATION,
            format!(
              "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
              parent.name.as_str(),
              incoming.fk.name.as_str(),
              incoming.child.name.as_str()
            ),
          )
          .with_table(parent.name.as_str())
          .with_constraint(incoming.fk.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}
