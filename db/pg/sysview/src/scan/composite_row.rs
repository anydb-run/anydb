//! Composite row types and the array cells used by `pg_proc`.

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlArrayBuilder, SqlType};
use anydb_plan::TableSnapshot;

use super::{MetaSource, Row, Scope};
use crate::{datum, oid::derived_rel_type, source::schema_pg_oid};

/// Packs one OID list as an array with an explicit lower bound.
///
/// `pg_proc.proargtypes` is an `oidvector`, whose first element is addressed at
/// subscript zero, so its synthesized array keeps `lbound = 0`.
pub(super) fn oid_array(item_li: &[u32], lbound: i32) -> OwnedDatum {
  let Ok(len) = i32::try_from(item_li.len()) else {
    return OwnedDatum::Null;
  };
  let Ok(mut builder) = SqlArrayBuilder::with_dim_li(SqlType::Oid, &[len], &[lbound], false, 0)
  else {
    return OwnedDatum::Null;
  };
  for oid in item_li {
    if builder.push_datum(Datum::Oid(*oid)).is_err() {
      return OwnedDatum::Null;
    }
  }
  builder.finish().map_or(OwnedDatum::Null, OwnedDatum::Array)
}

/// Packs one text-name list, returning SQL NULL when no name is present.
pub(super) fn name_array(item_li: &[String]) -> OwnedDatum {
  if item_li.is_empty() {
    return OwnedDatum::Null;
  }
  let ref_li: Vec<&str> = item_li.iter().map(String::as_str).collect();
  SqlArray::from_text_slice(&ref_li).map_or(OwnedDatum::Null, OwnedDatum::Array)
}

/// One composite row type backing a table's `pg_class.reltype`.
fn composite_type_row(table: &TableSnapshot, oid: u32) -> Row {
  vec![
    datum::oid(oid),
    datum::text(table.meta.name.as_str()),
    datum::oid(schema_pg_oid(table.meta.schema_id)),
    datum::oid(10),
    datum::int(-1),
    datum::boolean(false),
    datum::text("c"),
    datum::text("C"),
    datum::boolean(false),
    datum::boolean(true),
    datum::text(","),
    datum::oid(table.meta.pg_oid),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::text("d"),
    datum::text("x"),
    datum::boolean(false),
    datum::oid(0),
    datum::int(-1),
    datum::int(0),
    datum::oid(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

/// Every visible table's composite row type in `pg_type`.
pub(super) fn composite_type_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for scope in scope_li {
    let mut index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, index) {
      row_li.push(composite_type_row(
        &table,
        derived_rel_type(table.meta.pg_oid),
      ));
      index += 1;
    }
  }
  row_li
}
