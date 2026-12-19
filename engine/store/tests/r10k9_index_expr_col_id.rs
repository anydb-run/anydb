//! r10k9: persisted index expression columns keep permanent column ids after
//! an unrelated prefix column is dropped.

use anydb_base::{ColId, IndexId, SqlType};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta};
use anydb_index::{EXPR_MAGIC, EXPR_VERSION, Error as IndexError};
use anydb_store::{Error as StoreError, TableStore};
use hio::MockRuntime;

mod support;

use support::{TestResult, table_meta};

/// Builds `Column(col) > 0` in the persisted expression wire format.
fn pred_bytes(col: u32) -> Vec<u8> {
  let mut raw = Vec::new();
  raw.extend_from_slice(&EXPR_MAGIC.to_le_bytes());
  raw.push(EXPR_VERSION);
  raw.extend_from_slice(&3_u32.to_le_bytes());
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw.push(17);
  raw.extend_from_slice(&col.to_le_bytes());
  raw.push(8);
  raw.extend_from_slice(&0_i64.to_le_bytes());
  raw.push(20);
  raw.push(15);
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw.extend_from_slice(&1_u32.to_le_bytes());
  raw.extend_from_slice(&2_u32.to_le_bytes());
  raw
}

/// Builds one identity `Column(col)` expression in the persisted wire format.
fn col_bytes(col: u32) -> Vec<u8> {
  let mut raw = Vec::new();
  raw.extend_from_slice(&EXPR_MAGIC.to_le_bytes());
  raw.push(EXPR_VERSION);
  raw.extend_from_slice(&1_u32.to_le_bytes());
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw.push(17);
  raw.extend_from_slice(&col.to_le_bytes());
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw
}

fn dropped_prefix_meta() -> anydb_catalog::TableMeta {
  let mut meta = table_meta(None);
  let mut dropped = ColumnMeta::new(ColId::new(2), "a", SqlType::Int8);
  dropped.dropped = true;
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    dropped,
    ColumnMeta::new(ColId::new(3), "b", SqlType::Int8),
    ColumnMeta::new(ColId::new(4), "c", SqlType::Int8),
  ];
  let mut pred = IndexMeta::new(
    IndexId::new(1),
    "idx_b",
    FIRST_USER_OID + 2,
    vec![ColId::new(1)],
  );
  pred.pred_raw = Some(pred_bytes(3));
  let mut expr = IndexMeta::new(
    IndexId::new(2),
    "idx_expr",
    FIRST_USER_OID + 3,
    Vec::new(),
  );
  expr.expr_raw = Some(col_bytes(3));
  meta.index_li = vec![pred, expr];
  meta
}

#[test]
fn dropped_prefix_column_keeps_index_expression_slots_stable() -> TestResult {
  let _rt = MockRuntime::new()?;
  let meta = dropped_prefix_meta();
  assert!(
    TableStore::new(meta, ColId::new(1)).is_ok(),
    "a live column referenced by persisted ColId must compile after a prefix drop"
  );

  let mut meta = dropped_prefix_meta();
  meta.index_li[0].pred_raw = Some(col_bytes(2));
  assert!(
    TableStore::new(meta, ColId::new(1)).is_err(),
    "an index expression referencing a dropped column must be rejected"
  );
  Ok(())
}

#[test]
fn legacy_expression_version_is_rejected_at_table_open() -> TestResult {
  let _rt = MockRuntime::new()?;
  let mut meta = dropped_prefix_meta();
  let mut raw = pred_bytes(3);
  raw[2] = 2;
  meta.index_li[0].pred_raw = Some(raw);
  let err = TableStore::new(meta, ColId::new(1))
    .err()
    .ok_or("an old expression version must fail the store")?;
  assert!(matches!(
    err,
    StoreError::Index(IndexError::BadExprRaw)
  ));
  Ok(())
}
