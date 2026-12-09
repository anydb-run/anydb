//! Row handle encoding and plan reference helpers.

use super::{prelude::*, *};
use crate::engine::EmbedCatalog;

/// Builds a snapshot [`UsageSnapshot`] merging committed usage with pending table sizes.
pub(crate) fn build_usage_snapshot(
  engine: &EngineCtx,
  tenant_id: TenantId,
  db_id: DatabaseId,
  pending_cpu_us: u64,
) -> UsageSnapshot {
  let committed = engine.committed_usage(tenant_id, db_id);
  UsageSnapshot {
    current_li: vec![UsageCounter {
      tenant_id,
      db_id,
      node_id: engine.node_id,
      // Storage growth and row counts are not measured at the RPC boundary;
      // leaving them zero avoids billing read traffic as stored bytes or
      // write traffic as row writes.
      storage_byte: 0,
      index_byte: 0,
      storage_byte_sec: 0,
      cpu_ms: (committed.sql_cpu_us + committed.tikv_cpu_us + pending_cpu_us) as f64 / 1000.0,
      active_ms: (committed.sql_cpu_us + pending_cpu_us) / 1000,
      query_cnt: committed.read_op_cnt.saturating_add(committed.write_op_cnt),
      txn_commit_cnt: 0,
      txn_rollback_cnt: 0,
      row_read_cnt: committed.read_op_cnt,
      row_write_cnt: committed.write_op_cnt,
      kv_read_byte: committed.processed_byte_cnt,
      kv_write_byte: committed.write_byte_cnt,
      last_rollup_ts: now_sec(),
    }],
    bucket_li: Vec::new(),
    table_li: Vec::new(),
  }
}

/// Resolves `table_id` inside the authenticated session's tenant & database.
pub(crate) fn table_meta_for(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  table_id: TableId,
) -> PgResult<TableMeta> {
  engine
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, table_id)
    .map(|table| table.meta.clone())
    .or_else(|| {
      catalog.and_then(|cat| {
        cat
          .table_li
          .iter()
          .find(|snap| snap.meta.table_id == table_id)
          .map(|snap| snap.meta.clone())
      })
    })
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation with table id {} does not exist", table_id.get()),
      )
    })
}

/// Primary key or leading column used as row handle.
#[inline]
pub(crate) fn handle_col(meta: &TableMeta) -> ColId {
  let is_active = |cid: ColId| meta.column(cid).is_some_and(|col| !col.dropped);
  meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .and_then(|constraint| constraint.col_li.first().copied())
    .filter(|cid| is_active(*cid))
    .or_else(|| {
      meta
        .constraint_li
        .iter()
        .find(|constraint| constraint.kind == ConstraintKind::Unique)
        .and_then(|constraint| constraint.col_li.first().copied())
        .filter(|cid| is_active(*cid))
    })
    .or_else(|| {
      meta
        .index_li
        .iter()
        .find(|index| index.unique)
        .and_then(|index| index.key_col_li.first().copied())
        .filter(|cid| is_active(*cid))
    })
    .or_else(|| {
      meta
        .column_li
        .iter()
        .find(|col| !col.dropped)
        .map(|col| col.col_id)
    })
    .unwrap_or_else(|| ColId::new(1))
}

/// Active primary-key columns of `meta`, if a primary key is declared.
pub(crate) fn pk_col_li(meta: &TableMeta) -> Option<&[ColId]> {
  meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map(|constraint| constraint.col_li.as_slice())
    .filter(|col_li| {
      !col_li.is_empty()
        && col_li
          .iter()
          .all(|cid| meta.column(*cid).is_some_and(|col| !col.dropped))
    })
}

/// Encodes a single column value into memcomparable key bytes matching `col_ty`.
pub(crate) fn encode_pk_col_byte_li(
  val: &OwnedDatum,
  col_ty: SqlType,
  out: &mut IndexKeyBuf,
) -> Option<()> {
  if val.is_null() {
    return encode_key_col_into(Datum::Null, out).ok();
  }
  let raw_datum = val.as_datum();
  let coerced = match col_ty {
    SqlType::Bool => match datum_to_i64(val) {
      Some(v) => Datum::Bool(v != 0),
      None => raw_datum,
    },
    SqlType::Float4 | SqlType::Float8 => match raw_datum {
      Datum::Float4(v) => Datum::Float8(f64::from(v)),
      Datum::Int1(v) => Datum::Float8(f64::from(v)),
      Datum::Int2(v) => Datum::Float8(f64::from(v)),
      Datum::Int4(v) => Datum::Float8(f64::from(v)),
      Datum::Int8(v) => Datum::Float8(v as f64),
      _ => raw_datum,
    },
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Oid => {
      match datum_to_i64(val) {
        Some(v) if v >= 0 => Datum::Uint8(v as u64),
        _ => raw_datum,
      }
    }
    SqlType::Date => match raw_datum {
      Datum::Int4(v) => Datum::Date(v),
      _ => raw_datum,
    },
    _ => raw_datum,
  };
  if encode_key_col_into(coerced, out).is_ok() {
    return Some(());
  }
  let text = datum_text(val)?;
  encode_key_col_into(Datum::Bytea(&text), out).ok()
}

/// Encodes the declared primary-key tuple into a storage [`Handle`], or `None` when PK-less.
pub(crate) fn encode_pk_handle(meta: &TableMeta, row: &[(ColId, OwnedDatum)]) -> Option<Handle> {
  let pk_li = pk_col_li(meta)?;
  let mut val_li: Vec<&OwnedDatum> = Vec::with_capacity(pk_li.len());
  for &cid in pk_li {
    let val = row
      .iter()
      .find(|(id, _)| *id == cid)
      .map_or(&OwnedDatum::Null, |(_, v)| v);
    if val.is_null() {
      // A NULL key part cannot form a clustered handle; let the caller use a
      // synthetic handle so NOT NULL validation reports the real error.
      return None;
    }
    val_li.push(val);
  }
  if let [single] = val_li.as_slice() {
    let col_ty = meta
      .column(pk_li[0])
      .map_or(SqlType::Unknown, |col| col.pg_type);
    return anydb_exec::pk_handle_of_value(single, col_ty).ok();
  }
  let mut buf = IndexKeyBuf::with_capacity(pk_li.len() * 12);
  for (&cid, &val) in pk_li.iter().zip(&val_li) {
    let col_ty = meta.column(cid).map_or(SqlType::Unknown, |col| col.pg_type);
    encode_pk_col_byte_li(val, col_ty, &mut buf)?;
  }
  if buf.len() == size_of::<i64>() {
    buf.push(0xff);
  }
  Some(Handle::Common(buf.into_vec()))
}

/// Computes the storage [`Handle`] for an inserted row, allocating a synthetic id when PK-less.
pub(crate) async fn row_handle_for_insert(
  engine: &EngineCtx,
  meta: &TableMeta,
  row: &[(ColId, OwnedDatum)],
  budget: TimeoutBudget,
) -> PgResult<Handle> {
  match encode_pk_handle(meta, row) {
    Some(handle) => Ok(handle),
    None => Ok(Handle::Int(
      engine
        .alloc_row_id(meta.tenant_id, meta.db_id, budget)
        .await
        .map_err(store_diag)?,
    )),
  }
}

/// Converts a handle datum into its storage [`Handle`].
///
/// Integers keep TiKV's native `IntHandle`; every other type uses the
/// canonical order-preserving encoding from `sql/exec`, so short text and
/// non-`i64` integers sort identically to the rest of the engine.
pub(crate) fn handle_of(value: &OwnedDatum) -> Handle {
  let col_ty = value.sql_type().unwrap_or(SqlType::Unknown);
  if let Ok(handle) = anydb_exec::pk_handle_of_value(value, col_ty) {
    return handle;
  }
  let mut buf = IndexKeyBuf::with_capacity(16);
  if encode_pk_col_byte_li(value, col_ty, &mut buf).is_some() {
    if buf.len() == size_of::<i64>() {
      buf.push(0xff);
    }
    return Handle::Common(buf.into_vec());
  }
  let mut lossy = IndexKeyBuf::with_capacity(16);
  let _ = encode_key_col_into(Datum::Null, &mut lossy);
  Handle::Common(lossy.into_vec())
}

/// Encodes a literal datum according to the target primary-key column type.
pub(crate) fn typed_handle_of(value: &OwnedDatum, col_ty: SqlType) -> Handle {
  anydb_exec::pk_handle_of_value(value, col_ty).unwrap_or_else(|_| handle_of(value))
}

/// Converts a row into a full [`RowImage`] ordered by `meta.column_li`.
pub(crate) fn to_row_image(meta: &TableMeta, row: &[(ColId, OwnedDatum)]) -> RowImage {
  let mut val_li = Vec::with_capacity(meta.column_li.len());
  for col in &meta.column_li {
    let val = row
      .iter()
      .find(|(id, _)| *id == col.col_id)
      .map_or(OwnedDatum::Null, |(_, v)| v.clone());
    val_li.push(val);
  }
  RowImage::new(val_li)
}

/// Applies [`RowImage`] modifications back into `(ColId, OwnedDatum)` slice order.
pub(crate) fn from_row_image(meta: &TableMeta, image: &RowImage, out: &mut [(ColId, OwnedDatum)]) {
  for (cid, val) in out.iter_mut() {
    if let Some(updated) = image.get(meta, *cid) {
      *val = updated.clone();
    }
  }
}

pub(crate) fn col_ref_li(plan: &PlanRef<'_>, range: Range<u32>) -> PgResult<Vec<ColId>> {
  plan
    .col_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ColId]>::to_vec)
    .ok_or_else(|| internal("column reference range is out of bound"))
}

pub(crate) fn expr_ref_li(plan: &PlanRef<'_>, range: Range<u32>) -> PgResult<Vec<ExprId>> {
  plan
    .expr_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ExprId]>::to_vec)
    .ok_or_else(|| internal("expression range is out of bound"))
}

pub(crate) fn assignment_li(plan: &PlanRef<'_>, range: Range<u32>) -> PgResult<Vec<Assignment>> {
  plan
    .assignment_li
    .get(range.start as usize..range.end as usize)
    .map(<[Assignment]>::to_vec)
    .ok_or_else(|| internal("assignment range is out of bound"))
}

pub(super) fn extract_col_ref_li(
  plan: &PlanRef<'_>,
  range: Range<u32>,
) -> Result<Vec<ColId>, ExecError> {
  plan
    .col_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ColId]>::to_vec)
    .ok_or(ExecError::Invalid("column reference range is out of bound"))
}

pub(super) fn extract_expr_ref_li(
  plan: &PlanRef<'_>,
  range: Range<u32>,
) -> Result<Vec<ExprId>, ExecError> {
  plan
    .expr_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ExprId]>::to_vec)
    .ok_or(ExecError::Invalid("expression range is out of bound"))
}
