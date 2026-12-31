//! Table and row fixtures for the `BEFORE` row rewriting tests.

use core::num::NonZeroU32;

use anydb_base::{ColId, IndexId, OwnedDatum};
use anydb_catalog::{ConstraintKind, ConstraintMeta, GeneratedKind, IndexMeta, TableMeta};
use anydb_spi_type::SqlType;
use anydb_trigger::RowImage;
use hipstr::LocalHipStr;

use crate::support::{col, table_with};

/// Table with a generated total and one plain index.
pub fn rewrite_table() -> TableMeta {
  let mut id = col(1, "id", SqlType::Int4);
  id.not_null = true;
  let qty = col(2, "qty", SqlType::Int4);
  let mut total = col(3, "total", SqlType::Int8);
  total.attgenerated = GeneratedKind::Stored;
  let name = col(4, "name", SqlType::Text);
  let check = ConstraintMeta {
    name: LocalHipStr::from("qty_positive"),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::Check,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(2)],
    expr_raw: Some(vec![1]),
  };
  let index = IndexMeta::new(IndexId::new(7), "qty_idx", 700, vec![ColId::new(2)]);
  table_with(vec![id, qty, total, name], vec![check], vec![index])
}

/// Row matching [`rewrite_table`].
pub fn rewrite_row(qty: i32, total: i64, name: &str) -> RowImage {
  RowImage::new(vec![
    OwnedDatum::Int4(1),
    OwnedDatum::Int4(qty),
    OwnedDatum::Int8(total),
    OwnedDatum::Text(LocalHipStr::from(name)),
  ])
}
