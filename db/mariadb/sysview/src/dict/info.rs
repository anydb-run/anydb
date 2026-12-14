//! `information_schema` and billing rows.

use anydb_base::{ColId, OwnedDatum, SqlType};
use anydb_catalog::{ConstraintKind, TableMeta};

use super::{
  DictCatalog, DictGrant, DictRow, DictScope, DictSession, DictValue, priv_name_li, process_row_li,
  program, text, text_opt,
};
use crate::{
  MYSQL_SCHEMA, MariaDbSysView, RELATION_LI,
  meta::{CHARSET_SPEC_LI, COLLATION_SPEC_LI, ENGINE_SPEC_LI},
};

/// Catalog name reported by every `TABLE_CATALOG` column.
pub(super) const CATALOG: &str = "def";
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
    "routines" => program::routine_row_li(catalog.program_li, session),
    "triggers" => program::trigger_row_li(catalog.program_li, session),
    "parameters" => program::parameter_row_li(catalog.program_li, session),
    // `EVENTS` renders no rows by design: the engine has no `CREATE EVENT`
    // surface yet, so the view keeps its column layout with an empty set.
    "events" => program::event_row_li(),
    "plugins" => plugin_row_li(),
    "partitions" => partition_row_li(catalog, session),
    "engines" => engine_row_li(),
    "collations" => collation_row_li(),
    "collation_character_set_applicability" => collation_applicability_row_li(),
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
  out.extend(
    catalog
      .database_iter(session)
      .filter(|database| !MariaDbSysView::is_system_schema(database.name.as_str()))
      .map(|database| {
        vec![
          text(CATALOG),
          text(database.name.as_str()),
          text(CHARSET),
          text(database.collate.as_str()),
          DictValue::Null,
          text("NO"),
        ]
      }),
  );
  out
}

/// Builds one `TABLES` metadata row.
pub(super) fn build_table_row(
  schema: &str,
  name: &str,
  table_type: &str,
  engine: &str,
  temporary: bool,
) -> DictRow {
  vec![
    text(CATALOG),
    text(schema),
    text(name),
    text(table_type),
    text(engine),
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
    text(if temporary { "Y" } else { "N" }),
  ]
}

/// Renders `TABLES`.
fn table_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out: Vec<DictRow> = RELATION_LI
    .iter()
    .map(|rel| {
      let is_mysql = rel.schema == MYSQL_SCHEMA;
      build_table_row(
        rel.schema,
        rel.name,
        if is_mysql {
          "BASE TABLE"
        } else {
          "SYSTEM VIEW"
        },
        if is_mysql { "InnoDB" } else { "MEMORY" },
        false,
      )
    })
    .collect();
  out.extend(super::table::table_batch_row_li(catalog, session));
  out
}

/// Input fields used to format one `COLUMNS` row.
pub(super) struct ColumnRowSpec<'a> {
  pub(super) schema: &'a str,
  pub(super) table: &'a str,
  pub(super) column: &'a str,
  pub(super) ordinal: usize,
  pub(super) default_val: DictValue,
  pub(super) nullable: bool,
  pub(super) sql_type: SqlType,
  pub(super) typmod: i32,
  pub(super) key: &'a str,
  pub(super) privileges: &'a str,
}

/// Builds one `COLUMNS` metadata row.
pub(super) fn build_column_row(spec: ColumnRowSpec<'_>) -> DictRow {
  let col_type = type_name(spec.sql_type);
  let char_len = char_length(spec.sql_type, spec.typmod);
  vec![
    text(CATALOG),
    text(spec.schema),
    text(spec.table),
    text(spec.column),
    DictValue::Uint(
      u64::try_from(spec.ordinal)
        .unwrap_or(u64::MAX)
        .saturating_add(1),
    ),
    spec.default_val,
    text(if spec.nullable { "YES" } else { "NO" }),
    text(col_type),
    char_len.map_or(DictValue::Null, DictValue::Int),
    char_len.map_or(DictValue::Null, DictValue::Int),
    DictValue::Null,
    DictValue::Null,
    DictValue::Null,
    text_opt(is_character(spec.sql_type).then_some(CHARSET)),
    text_opt(is_character(spec.sql_type).then_some(COLLATION)),
    text(col_type),
    text(spec.key),
    text(""),
    text(spec.privileges),
    text(""),
    text("NEVER"),
    DictValue::Null,
    DictValue::Null,
  ]
}

/// Renders `COLUMNS`.
fn column_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = Vec::new();
  for rel in RELATION_LI {
    for (index, column) in rel.col_li.iter().enumerate() {
      out.push(build_column_row(ColumnRowSpec {
        schema: rel.schema,
        table: rel.name,
        column: column.name,
        ordinal: index,
        default_val: DictValue::Null,
        nullable: column.nullable,
        sql_type: column.sql_type,
        typmod: 0,
        key: "",
        privileges: "select",
      }));
    }
  }
  out.extend(super::table::column_batch_row_li(catalog, session));
  out
}

/// Renders `STATISTICS`.
fn statistic_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  super::table::statistic_batch_row_li(catalog, session)
}

/// Appends the rows of one index.
pub(super) fn push_index_row_li(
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
  super::table::key_batch_row_li(catalog, session)
}

/// Appends the `KEY_COLUMN_USAGE` rows of one index.
pub(super) fn push_key_row_li(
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
  super::table::constraint_batch_row_li(catalog, session)
}

/// Renders `PARTITIONS`.
fn partition_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  super::table::partition_batch_row_li(catalog, session)
}

/// Renders `ENGINES`.
fn engine_row_li() -> Vec<DictRow> {
  ENGINE_SPEC_LI
    .iter()
    .map(|spec| {
      let tx = if spec.transactions { "YES" } else { "NO" };
      vec![
        text(spec.name),
        text(spec.support),
        text(spec.comment),
        text(tx),
        text(tx),
        text(tx),
      ]
    })
    .collect()
}

/// Renders `PLUGINS`.
fn plugin_row_li() -> Vec<DictRow> {
  let mut out: Vec<DictRow> = ENGINE_SPEC_LI
    .iter()
    .map(|spec| {
      vec![
        text(spec.name),
        text("1.0"),
        text("ACTIVE"),
        text("STORAGE ENGINE"),
        text("13.2"),
        DictValue::Null,
        DictValue::Null,
        text("AnyDB"),
        text(spec.comment),
        text("MulanPSL-2.0"),
        text("ON"),
        text("Stable"),
        DictValue::Null,
      ]
    })
    .collect();
  for (name, desc) in [
    ("mysql_native_password", "Native MySQL authentication"),
    ("caching_sha2_password", "Caching SHA-2 authentication"),
  ] {
    out.push(vec![
      text(name),
      text("1.0"),
      text("ACTIVE"),
      text("AUTHENTICATION"),
      text("1.0"),
      DictValue::Null,
      DictValue::Null,
      text("AnyDB"),
      text(desc),
      text("MulanPSL-2.0"),
      text("ON"),
      text("Stable"),
      text("1.0"),
    ]);
  }
  out
}

/// Renders `COLLATIONS`.
fn collation_row_li() -> Vec<DictRow> {
  COLLATION_SPEC_LI
    .iter()
    .map(|spec| {
      vec![
        text(spec.name),
        text(spec.charset),
        DictValue::Uint(spec.id),
        text(if spec.is_default { "Yes" } else { "" }),
        text("Yes"),
        DictValue::Uint(spec.sortlen),
      ]
    })
    .collect()
}

/// Renders `COLLATION_CHARACTER_SET_APPLICABILITY`.
fn collation_applicability_row_li() -> Vec<DictRow> {
  COLLATION_SPEC_LI
    .iter()
    .map(|spec| {
      vec![
        text(spec.name),
        text(spec.charset),
        text(spec.name),
        DictValue::Uint(spec.id),
        text(if spec.is_default { "Yes" } else { "" }),
      ]
    })
    .collect()
}

/// Renders `CHARACTER_SETS`.
fn character_set_row_li() -> Vec<DictRow> {
  CHARSET_SPEC_LI
    .iter()
    .map(|spec| {
      vec![
        text(spec.name),
        text(spec.default_collation),
        text(spec.description),
        DictValue::Uint(spec.maxlen),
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
///
/// Every row comes from the listener process registry snapshot the server
/// publishes before dispatching each command, mirroring `SHOW [FULL]
/// PROCESSLIST`. A non-administrative caller only sees its own sessions; the
/// fallback keeps a standalone render answerable from the caller alone.
fn processlist_row_li(session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = Vec::new();
  for row in process_row_li() {
    if !session.is_admin && row.user != session.user {
      continue;
    }
    out.push(vec![
      DictValue::Uint(row.conn_id),
      text(&row.user),
      text(&row.host),
      text_opt(row.db.as_deref()),
      text(&row.command),
      DictValue::Int(row.time_ms / 1000),
      text_opt(row.state.as_deref()),
      text_opt(row.info.as_deref()),
      DictValue::Int(row.time_ms),
      DictValue::Uint(0),
      DictValue::Uint(0),
      DictValue::Int(0),
      DictValue::Uint(0),
      DictValue::Uint(0),
      DictValue::Uint(0),
    ]);
  }
  if out.is_empty() {
    out.push(vec![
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
    ]);
  }
  out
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
pub(super) fn primary_col_li(table: &TableMeta) -> Vec<ColId> {
  table
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map_or_else(Vec::new, |constraint| constraint.col_li.clone())
}

/// MariaDB `CONSTRAINT_TYPE` spelling.
pub(super) fn constraint_type(kind: ConstraintKind) -> &'static str {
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
pub(super) fn default_text(value: Option<&OwnedDatum>) -> DictValue {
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
