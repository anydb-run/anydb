//! `SHOW CREATE TABLE` rendering helpers.

use anydb_base::{ColId, OwnedDatum, SqlType};
use anydb_catalog::{ConstraintKind, IndexState, TableMeta};

/// Primary-key columns of one table.
pub(super) fn primary_col_li(table: &TableMeta) -> Vec<ColId> {
  table
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map_or_else(Vec::new, |constraint| constraint.col_li.clone())
}

/// MariaDB type spelling of one engine-neutral type.
pub(super) fn column_type(sql_type: SqlType) -> &'static str {
  match sql_type {
    SqlType::Bool | SqlType::Int1 => "tinyint(1)",
    SqlType::Int2 => "smallint",
    SqlType::Int4 => "int",
    SqlType::Int8 | SqlType::Uint8 => "bigint",
    SqlType::Float4 => "float",
    SqlType::Float8 => "double",
    SqlType::Numeric => "decimal",
    SqlType::Char | SqlType::Bpchar => "char",
    SqlType::Varchar => "varchar",
    SqlType::Text | SqlType::Clob => "text",
    SqlType::Bytea | SqlType::Blob => "blob",
    SqlType::Date => "date",
    SqlType::Time => "time",
    SqlType::Timestamp => "datetime",
    SqlType::TimestampTz => "timestamp",
    SqlType::Json | SqlType::Jsonb => "longtext",
    _ => "text",
  }
}

/// Whether one type carries a character set.
pub(super) fn is_character(sql_type: SqlType) -> bool {
  matches!(
    sql_type,
    SqlType::Char | SqlType::Bpchar | SqlType::Varchar | SqlType::Text | SqlType::Name
  )
}

/// Rendered default value of one column.
pub(super) fn datum_text(value: &OwnedDatum) -> Option<String> {
  match value {
    OwnedDatum::Null => None,
    OwnedDatum::Bool(flag) => Some(u8::from(*flag).to_string()),
    OwnedDatum::Int8(int) => Some(int.to_string()),
    OwnedDatum::Int4(int) => Some(int.to_string()),
    OwnedDatum::Uint8(int) => Some(int.to_string()),
    OwnedDatum::Text(value) => Some(value.as_str().to_owned()),
    _ => None,
  }
}

/// Renders one `CREATE TABLE` statement.
pub(super) fn create_table_sql(meta: &TableMeta) -> String {
  let mut part_li = Vec::new();
  for column in meta
    .column_li
    .iter()
    .filter(|column| !column.dropped && column.state.is_public())
  {
    let mut line = format!(
      "  `{}` {}",
      column.name.as_str(),
      column_type(column.pg_type)
    );
    if column.not_null {
      line.push_str(" NOT NULL");
    }
    if let Some(default) = column.default_val.as_ref().and_then(datum_text) {
      line.push_str(&format!(" DEFAULT '{default}'"));
    }
    part_li.push(line);
  }
  let pk_col_li = primary_col_li(meta);
  if !pk_col_li.is_empty() {
    let name_li: Vec<String> = pk_col_li
      .iter()
      .filter_map(|col_id| meta.column(*col_id))
      .map(|column| format!("`{}`", column.name.as_str()))
      .collect();
    part_li.push(format!("  PRIMARY KEY ({})", name_li.join(",")));
  }
  for index in &meta.index_li {
    if index.state != IndexState::Public {
      continue;
    }
    let name_li: Vec<String> = index
      .key_col_li
      .iter()
      .filter_map(|col_id| meta.column(*col_id))
      .map(|column| format!("`{}`", column.name.as_str()))
      .collect();
    let keyword = if index.unique { "UNIQUE KEY" } else { "KEY" };
    part_li.push(format!(
      "  {keyword} `{}` ({})",
      index.name.as_str(),
      name_li.join(",")
    ));
  }
  format!(
    "CREATE TABLE `{}` (\n{}\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
    meta.name.as_str(),
    part_li.join(",\n")
  )
}
