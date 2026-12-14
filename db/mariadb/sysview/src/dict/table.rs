//! Per-table chunk renderers shared by the full and chunked dictionary paths.
//!
//! The chunked cursor renders the static relation prefix once and then one
//! table batch per chunk, so these helpers emit only the stored-object rows.

use anydb_catalog::IndexState;

use super::{
  DictCatalog, DictRow, DictSession, DictValue,
  info::{self, ColumnRowSpec},
  text,
};

/// Renders the stored-table rows of `TABLES`.
pub(super) fn table_batch_row_li(
  catalog: &DictCatalog<'_>,
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  catalog
    .table_iter(session)
    .map(|table| {
      let db = catalog.database_name(table.tenant_id, table.db_id);
      info::build_table_row(
        db,
        table.name.as_str(),
        "BASE TABLE",
        "InnoDB",
        table.temporary,
      )
    })
    .collect()
}

/// Renders the stored-column rows of `COLUMNS`.
pub(super) fn column_batch_row_li(
  catalog: &DictCatalog<'_>,
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  let mut out = Vec::new();
  for table in catalog.table_iter(session) {
    let db = catalog.database_name(table.tenant_id, table.db_id);
    let pk_col_li = info::primary_col_li(table);
    for (index, column) in table
      .column_li
      .iter()
      .filter(|column| !column.dropped && column.state.is_public())
      .enumerate()
    {
      let key = if pk_col_li.contains(&column.col_id) {
        "PRI"
      } else {
        ""
      };
      out.push(info::build_column_row(ColumnRowSpec {
        schema: db,
        table: table.name.as_str(),
        column: column.name.as_str(),
        ordinal: index,
        default_val: info::default_text(column.default_val.as_ref()),
        nullable: !column.not_null,
        sql_type: column.pg_type,
        typmod: column.typmod,
        key,
        privileges: "select,insert,update,references",
      }));
    }
  }
  out
}

/// Renders the stored-index rows of `STATISTICS`.
pub(super) fn statistic_batch_row_li(
  catalog: &DictCatalog<'_>,
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  let mut out = Vec::new();
  for table in catalog.table_iter(session) {
    let db = catalog.database_name(table.tenant_id, table.db_id);
    let pk_col_li = info::primary_col_li(table);
    if !pk_col_li.is_empty() {
      info::push_index_row_li(&mut out, table, db, "PRIMARY", &pk_col_li, false);
    }
    for index in &table.index_li {
      if index.state != IndexState::Public {
        continue;
      }
      info::push_index_row_li(
        &mut out,
        table,
        db,
        index.name.as_str(),
        &index.key_col_li,
        !index.unique,
      );
    }
  }
  out
}

/// Renders the stored-index rows of `KEY_COLUMN_USAGE`.
pub(super) fn key_batch_row_li(
  catalog: &DictCatalog<'_>,
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  let mut out = Vec::new();
  for table in catalog.table_iter(session) {
    let db = catalog.database_name(table.tenant_id, table.db_id);
    let pk_col_li = info::primary_col_li(table);
    if !pk_col_li.is_empty() {
      info::push_key_row_li(&mut out, table, db, "PRIMARY", &pk_col_li);
    }
    for index in &table.index_li {
      if index.state != IndexState::Public {
        continue;
      }
      info::push_key_row_li(&mut out, table, db, index.name.as_str(), &index.key_col_li);
    }
  }
  out
}

/// Renders the stored-constraint rows of `TABLE_CONSTRAINTS`.
pub(super) fn constraint_batch_row_li(
  catalog: &DictCatalog<'_>,
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  let mut out = Vec::new();
  for table in catalog.table_iter(session) {
    let db = catalog.database_name(table.tenant_id, table.db_id);
    for constraint in &table.constraint_li {
      out.push(vec![
        text(info::CATALOG),
        text(db),
        text(constraint.name.as_str()),
        text(db),
        text(table.name.as_str()),
        text(info::constraint_type(constraint.kind)),
        text(if constraint.conenforced { "YES" } else { "NO" }),
      ]);
    }
  }
  out
}

/// Renders the stored-table rows of `PARTITIONS`.
pub(super) fn partition_batch_row_li(
  catalog: &DictCatalog<'_>,
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  catalog
    .table_iter(session)
    .map(|table| {
      let db = catalog.database_name(table.tenant_id, table.db_id);
      vec![
        text(info::CATALOG),
        text(db),
        text(table.name.as_str()),
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        DictValue::Uint(0),
        DictValue::Uint(0),
        DictValue::Uint(0),
        DictValue::Uint(0),
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        text(""),
        text("0"),
        DictValue::Null,
      ]
    })
    .collect()
}

/// Renders only the stored-object rows of a per-table relation.
///
/// The chunked cursor renders the static relation prefix once and then this
/// table batch, so the prefix rows are never repeated per batch.
pub(super) fn render_table_batch(
  catalog: &DictCatalog<'_>,
  name: &str,
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  match name {
    "tables" => table_batch_row_li(catalog, session),
    "columns" => column_batch_row_li(catalog, session),
    "statistics" => statistic_batch_row_li(catalog, session),
    "key_column_usage" => key_batch_row_li(catalog, session),
    "table_constraints" => constraint_batch_row_li(catalog, session),
    "partitions" => partition_batch_row_li(catalog, session),
    _ => Vec::new(),
  }
}
