//! `information_schema` and billing rows.

use anydb_base::{ColId, OwnedDatum, SqlType};
use anydb_catalog::{ConstraintKind, IndexState, TableMeta};

use super::{
  DictCatalog, DictGrant, DictRow, DictScope, DictSession, DictValue, priv_name_li, text, text_opt,
};

/// Catalog name reported by every `TABLE_CATALOG` column.
const CATALOG: &str = "def";
/// Character set reported by every character column.
const CHARSET: &str = "utf8mb4";
/// Default collation reported by the synthesized relations.
const COLLATION: &str = "utf8mb4_general_ci";

/// Renders one `information_schema` relation.
pub(super) fn render(
  catalog: &DictCatalog<'_>,
  name: &str,
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  match name {
    "schemata" => schemata_row_li(catalog, session),
    "tables" => table_row_li(catalog, session),
    "columns" => column_row_li(catalog, session),
    "statistics" => statistic_row_li(catalog, session),
    "key_column_usage" => key_column_usage_row_li(catalog, session),
    "table_constraints" => table_constraint_row_li(catalog, session),
    "referential_constraints" => Vec::new(),
    "views" => Vec::new(),
    "routines" => Vec::new(),
    "triggers" => Vec::new(),
    "partitions" => partition_row_li(catalog, session),
    "engines" => engine_row_li(),
    "collations" => collation_row_li(),
    "character_sets" => character_set_row_li(),
    "user_privileges" => user_privilege_row_li(catalog, session),
    "schema_privileges" => schema_privilege_row_li(catalog, session),
    "processlist" => processlist_row_li(session),
    "anydb_tenant_usage" => tenant_usage_row_li(catalog, session),
    "anydb_database_usage" => database_usage_row_li(catalog, session),
    _ => Vec::new(),
  }
}

/// Renders `SCHEMATA`.
fn schemata_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = vec![
    vec![
      text(CATALOG),
      text("information_schema"),
      text(CHARSET),
      text(COLLATION),
      DictValue::Null,
      text("NO"),
    ],
    vec![
      text(CATALOG),
      text("mysql"),
      text(CHARSET),
      text(COLLATION),
      DictValue::Null,
      text("NO"),
    ],
    vec![
      text(CATALOG),
      text("performance_schema"),
      text(CHARSET),
      text(COLLATION),
      DictValue::Null,
      text("NO"),
    ],
  ];
  out.extend(catalog.database_iter(session).map(|database| {
    vec![
      text(CATALOG),
      text(database.name.as_str()),
      text(CHARSET),
      text(database.collate.as_str()),
      DictValue::Null,
      text("NO"),
    ]
  }));
  out
}

/// Renders `TABLES`.
fn table_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  catalog
    .table_iter(session)
    .map(|table| {
      let db = catalog.database_name(table.tenant_id, table.db_id);
      vec![
        text(CATALOG),
        text(db),
        text(table.name.as_str()),
        text("BASE TABLE"),
        text("InnoDB"),
        DictValue::Int(10),
        text("Dynamic"),
        DictValue::Uint(0),
        DictValue::Uint(0),
        DictValue::Uint(0),
        DictValue::Null,
        DictValue::Uint(0),
        DictValue::Uint(0),
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        text(COLLATION),
        DictValue::Null,
        text(""),
        text(""),
        DictValue::Uint(0),
        text(if table.temporary { "Y" } else { "N" }),
      ]
    })
    .collect()
}

/// Renders `COLUMNS`.
fn column_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = Vec::new();
  for table in catalog.table_iter(session) {
    let db = catalog.database_name(table.tenant_id, table.db_id);
    let pk_col_li = primary_col_li(table);
    for (index, column) in table
      .column_li
      .iter()
      .filter(|column| !column.dropped && column.state.is_public())
      .enumerate()
    {
      let type_name = type_name(column.pg_type);
      let char_len = char_length(column.pg_type, column.typmod);
      let key = if pk_col_li.contains(&column.col_id) {
        "PRI"
      } else {
        ""
      };
      out.push(vec![
        text(CATALOG),
        text(db),
        text(table.name.as_str()),
        text(column.name.as_str()),
        DictValue::Uint(u64::try_from(index).unwrap_or(u64::MAX).saturating_add(1)),
        default_text(column.default_val.as_ref()),
        text(if column.not_null { "NO" } else { "YES" }),
        text(type_name),
        char_len.map_or(DictValue::Null, DictValue::Int),
        char_len.map_or(DictValue::Null, DictValue::Int),
        DictValue::Null,
        DictValue::Null,
        DictValue::Null,
        text_opt(is_character(column.pg_type).then_some(CHARSET)),
        text_opt(is_character(column.pg_type).then_some(COLLATION)),
        text(type_name),
        text(key),
        text(""),
        text("select,insert,update,references"),
        text(""),
        text("NEVER"),
        DictValue::Null,
      ]);
    }
  }
  out
}

/// Renders `STATISTICS`.
fn statistic_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = Vec::new();
  for table in catalog.table_iter(session) {
    let db = catalog.database_name(table.tenant_id, table.db_id);
    let pk_col_li = primary_col_li(table);
    if !pk_col_li.is_empty() {
      push_index_row_li(&mut out, table, db, "PRIMARY", &pk_col_li, false);
    }
    for index in &table.index_li {
      if index.state != IndexState::Public {
        continue;
      }
      push_index_row_li(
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

/// Appends the rows of one index.
fn push_index_row_li(
  out: &mut Vec<DictRow>,
  table: &TableMeta,
  db: &str,
  index_name: &str,
  key_col_li: &[ColId],
  non_unique: bool,
) {
  for (seq, col_id) in key_col_li.iter().enumerate() {
    let column_name = table
      .column(*col_id)
      .map_or("", |column| column.name.as_str());
    out.push(vec![
      text(CATALOG),
      text(db),
      text(table.name.as_str()),
      DictValue::Int(i64::from(non_unique)),
      text(db),
      text(index_name),
      DictValue::Uint(u64::try_from(seq).unwrap_or(u64::MAX).saturating_add(1)),
      text(column_name),
      text("A"),
      DictValue::Uint(0),
      DictValue::Null,
      DictValue::Null,
      text(""),
      text("BTREE"),
      text(""),
      text(""),
      text("NO"),
    ]);
  }
}

/// Renders `KEY_COLUMN_USAGE`.
fn key_column_usage_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = Vec::new();
  for table in catalog.table_iter(session) {
    let db = catalog.database_name(table.tenant_id, table.db_id);
    let pk_col_li = primary_col_li(table);
    if !pk_col_li.is_empty() {
      push_key_row_li(&mut out, table, db, "PRIMARY", &pk_col_li);
    }
    for index in &table.index_li {
      if index.state != IndexState::Public {
        continue;
      }
      push_key_row_li(&mut out, table, db, index.name.as_str(), &index.key_col_li);
    }
  }
  out
}

/// Appends the `KEY_COLUMN_USAGE` rows of one index.
fn push_key_row_li(
  out: &mut Vec<DictRow>,
  table: &TableMeta,
  db: &str,
  constraint: &str,
  key_col_li: &[ColId],
) {
  for (pos, col_id) in key_col_li.iter().enumerate() {
    let column_name = table
      .column(*col_id)
      .map_or("", |column| column.name.as_str());
    out.push(vec![
      text(CATALOG),
      text(db),
      text(constraint),
      text(CATALOG),
      text(db),
      text(table.name.as_str()),
      text(column_name),
      DictValue::Uint(u64::try_from(pos).unwrap_or(u64::MAX).saturating_add(1)),
      DictValue::Null,
      DictValue::Null,
      DictValue::Null,
      DictValue::Null,
    ]);
  }
}

/// Renders `TABLE_CONSTRAINTS`.
fn table_constraint_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = Vec::new();
  for table in catalog.table_iter(session) {
    let db = catalog.database_name(table.tenant_id, table.db_id);
    for constraint in &table.constraint_li {
      out.push(vec![
        text(CATALOG),
        text(db),
        text(constraint.name.as_str()),
        text(db),
        text(table.name.as_str()),
        text(constraint_type(constraint.kind)),
        text(if constraint.conenforced { "YES" } else { "NO" }),
      ]);
    }
  }
  out
}

/// Renders `PARTITIONS`.
fn partition_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  catalog
    .table_iter(session)
    .map(|table| {
      let db = catalog.database_name(table.tenant_id, table.db_id);
      vec![
        text(CATALOG),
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

/// Renders `ENGINES`.
type EngineRow = (&'static str, &'static str, &'static str, &'static str);

fn engine_row_li() -> Vec<DictRow> {
  const ENGINE_LI: [EngineRow; 6] = [
    (
      "InnoDB",
      "DEFAULT",
      "Supports transactions, row-level locking, and foreign keys",
      "YES",
    ),
    (
      "Aria",
      "YES",
      "Crash-safe tables with MyISAM heritage",
      "NO",
    ),
    (
      "MyISAM",
      "YES",
      "Non-transactional engine with good performance",
      "NO",
    ),
    ("MEMORY", "YES", "Hash based, stored in memory", "NO"),
    ("CSV", "YES", "CSV storage engine", "NO"),
    ("BLACKHOLE", "YES", "/dev/null storage engine", "NO"),
  ];
  ENGINE_LI
    .iter()
    .map(|(engine, support, comment, transactions)| {
      vec![
        text(engine),
        text(support),
        text(comment),
        text(transactions),
        text(if *transactions == "YES" { "YES" } else { "NO" }),
        text(if *transactions == "YES" { "YES" } else { "NO" }),
      ]
    })
    .collect()
}

/// Renders `COLLATIONS`.
fn collation_row_li() -> Vec<DictRow> {
  const COLLATION_LI: [(&str, u64, &str); 6] = [
    ("utf8mb4_general_ci", 45, "Yes"),
    ("utf8mb4_bin", 46, "No"),
    ("utf8mb4_unicode_ci", 224, "No"),
    ("utf8mb4_0900_ai_ci", 255, "No"),
    ("latin1_swedish_ci", 8, "Yes"),
    ("binary", 63, "Yes"),
  ];
  COLLATION_LI
    .iter()
    .map(|(name, id, default)| {
      let charset = name.split('_').next().unwrap_or(CHARSET);
      vec![
        text(name),
        text(charset),
        DictValue::Uint(*id),
        text(default),
        text("Yes"),
        DictValue::Uint(1),
      ]
    })
    .collect()
}

/// Renders `CHARACTER_SETS`.
type CharsetRow = (&'static str, &'static str, &'static str, u64);

fn character_set_row_li() -> Vec<DictRow> {
  const CHARSET_LI: [CharsetRow; 5] = [
    ("utf8mb4", "utf8mb4_general_ci", "UTF-8 Unicode", 4),
    ("utf8mb3", "utf8mb3_general_ci", "UTF-8 Unicode", 3),
    ("latin1", "latin1_swedish_ci", "cp1252 West European", 1),
    ("ascii", "ascii_general_ci", "US ASCII", 1),
    ("binary", "binary", "Binary pseudo charset", 1),
  ];
  CHARSET_LI
    .iter()
    .map(|(name, collation, description, maxlen)| {
      vec![
        text(name),
        text(collation),
        text(description),
        DictValue::Uint(*maxlen),
      ]
    })
    .collect()
}

/// Renders `USER_PRIVILEGES`.
fn user_privilege_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = Vec::new();
  for user in catalog.user_li {
    if !catalog.user_visible(user, session) {
      continue;
    }
    let grantee = format!("'{}'@'{}'", user.name, user.host);
    for name in priv_name_li(user.global_priv) {
      out.push(vec![
        text(&grantee),
        text(CATALOG),
        text(name),
        text(if user.grant_option { "YES" } else { "NO" }),
      ]);
    }
  }
  out
}

/// Renders `SCHEMA_PRIVILEGES`.
fn schema_privilege_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = Vec::new();
  for grant in catalog.grant_iter(session) {
    let Some(schema) = grant_schema(grant) else {
      continue;
    };
    let grantee = format!("'{}'@'{}'", grant.user, grant.host);
    for name in priv_name_li(grant.priv_flag) {
      out.push(vec![
        text(&grantee),
        text(CATALOG),
        text(schema),
        text(name),
        text(if grant.grant_option { "YES" } else { "NO" }),
      ]);
    }
  }
  out
}

/// Schema name of one database-scoped grant.
fn grant_schema(grant: &DictGrant) -> Option<&str> {
  match &grant.scope {
    DictScope::Database(name) => Some(name.as_str()),
    DictScope::Global | DictScope::Table(..) => None,
  }
}

/// Renders `PROCESSLIST`.
fn processlist_row_li(session: &DictSession<'_>) -> Vec<DictRow> {
  vec![vec![
    DictValue::Uint(session.connection_id),
    text(session.user),
    text(session.host),
    text_opt((!session.db_name.is_empty()).then_some(session.db_name)),
    text("Query"),
    DictValue::Int(0),
    DictValue::Null,
    DictValue::Null,
    DictValue::Int(0),
    DictValue::Uint(0),
    DictValue::Uint(0),
    DictValue::Int(0),
    DictValue::Uint(0),
    DictValue::Uint(0),
    DictValue::Uint(0),
  ]]
}

/// Renders `ANYDB_TENANT_USAGE`.
fn tenant_usage_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  catalog
    .usage_li
    .iter()
    .filter(|usage| usage.tenant_id == session.tenant_id)
    .map(|usage| {
      vec![
        DictValue::Uint(usage.tenant_id.get()),
        text(&usage.engine),
        DictValue::Uint(usage.window_start_ms),
        DictValue::Uint(usage.counter.net_byte_cnt),
        DictValue::Uint(usage.counter.read_op_cnt),
        DictValue::Uint(usage.counter.write_op_cnt),
        DictValue::Uint(usage.counter.sql_cpu_us),
        DictValue::Uint(usage.counter.tikv_cpu_us),
        DictValue::Uint(usage.counter.processed_byte_cnt),
        DictValue::Uint(usage.counter.write_byte_cnt),
        DictValue::Int(usage.counter.logical_byte_delta),
      ]
    })
    .collect()
}

/// Renders `ANYDB_DATABASE_USAGE`.
fn database_usage_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  catalog
    .usage_li
    .iter()
    .filter(|usage| usage.tenant_id == session.tenant_id)
    .filter(|usage| catalog.db_visible(usage.db_id, session))
    .map(|usage| {
      vec![
        DictValue::Uint(usage.tenant_id.get()),
        DictValue::Uint(usage.db_id.get()),
        text(&usage.db_name),
        text(&usage.engine),
        DictValue::Uint(usage.window_start_ms),
        DictValue::Uint(usage.counter.net_byte_cnt),
        DictValue::Uint(usage.counter.read_op_cnt),
        DictValue::Uint(usage.counter.write_op_cnt),
        DictValue::Uint(usage.counter.sql_cpu_us),
        DictValue::Uint(usage.counter.tikv_cpu_us),
        DictValue::Uint(usage.counter.processed_byte_cnt),
        DictValue::Uint(usage.counter.write_byte_cnt),
        DictValue::Int(usage.counter.logical_byte_delta),
      ]
    })
    .collect()
}

/// Primary-key columns of one table.
fn primary_col_li(table: &TableMeta) -> Vec<ColId> {
  table
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map_or_else(Vec::new, |constraint| constraint.col_li.clone())
}

/// MariaDB `CONSTRAINT_TYPE` spelling.
fn constraint_type(kind: ConstraintKind) -> &'static str {
  match kind {
    ConstraintKind::PrimaryKey => "PRIMARY KEY",
    ConstraintKind::Unique => "UNIQUE",
    ConstraintKind::ForeignKey => "FOREIGN KEY",
    ConstraintKind::Check | ConstraintKind::NotNull => "CHECK",
    ConstraintKind::Trigger | ConstraintKind::Exclusion => "CHECK",
  }
}

/// MariaDB spelling of one engine-neutral type.
fn type_name(sql_type: SqlType) -> &'static str {
  match sql_type {
    SqlType::Bool | SqlType::Int1 => "tinyint",
    SqlType::Int2 => "smallint",
    SqlType::Int4 => "int",
    SqlType::Int8 | SqlType::Uint8 | SqlType::Uint4 | SqlType::Uint2 | SqlType::Uint1 => "bigint",
    SqlType::Float4 | SqlType::BinaryFloat => "float",
    SqlType::Float8 | SqlType::BinaryDouble => "double",
    SqlType::Numeric => "decimal",
    SqlType::Char | SqlType::Bpchar => "char",
    SqlType::Varchar => "varchar",
    SqlType::Text | SqlType::Name | SqlType::Clob => "text",
    SqlType::Bytea | SqlType::Blob => "blob",
    SqlType::Date => "date",
    SqlType::Time => "time",
    SqlType::Timestamp => "datetime",
    SqlType::TimestampTz => "timestamp",
    SqlType::Year => "year",
    SqlType::Json | SqlType::Jsonb => "longtext",
    SqlType::Uuid => "char",
    _ => "text",
  }
}

/// Whether one type carries a character set.
fn is_character(sql_type: SqlType) -> bool {
  matches!(
    sql_type,
    SqlType::Char
      | SqlType::Bpchar
      | SqlType::Varchar
      | SqlType::Text
      | SqlType::Name
      | SqlType::Clob
  )
}

/// Declared character length of one column.
fn char_length(sql_type: SqlType, typmod: i32) -> Option<i64> {
  if !is_character(sql_type) {
    return None;
  }
  (typmod > 0).then(|| i64::from(typmod))
}

/// Rendered default value of one column.
fn default_text(value: Option<&OwnedDatum>) -> DictValue {
  let Some(value) = value else {
    return DictValue::Null;
  };
  match value {
    OwnedDatum::Null => DictValue::Null,
    OwnedDatum::Bool(flag) => text(if *flag { "1" } else { "0" }),
    OwnedDatum::Int8(int) => text(&int.to_string()),
    OwnedDatum::Int4(int) => text(&int.to_string()),
    OwnedDatum::Uint8(int) => text(&int.to_string()),
    OwnedDatum::Text(value) => text(value.as_str()),
    _ => DictValue::Null,
  }
}
