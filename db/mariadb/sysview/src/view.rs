use anydb_base::SchemaId;
use anydb_sql_dialect::SysViewProviderSpi;

use crate::{
  Error, Result,
  relation::{INFORMATION_SCHEMA, MYSQL_SCHEMA, PERFORMANCE_SCHEMA, RELATION_LI, relation},
};

/// Synthetic identifier of the primary MariaDB system schema.
pub const SYSTEM_SCHEMA_ID: u64 = u64::MAX - 2;
/// Synthetic identifier of the `mysql` system schema.
pub const MYSQL_SCHEMA_ID: u64 = u64::MAX - 1;
/// Synthetic identifier of the `performance_schema` system schema.
pub const PERFORMANCE_SCHEMA_ID: u64 = u64::MAX;

/// Synthesized MariaDB system schemas.
pub const SYSTEM_SCHEMA_LI: [&str; 3] = [INFORMATION_SCHEMA, MYSQL_SCHEMA, PERFORMANCE_SCHEMA];

/// Canonical synthesized system views exposed by this crate.
pub const SYSTEM_VIEW_LI: [&str; 31] = [
  "schemata",
  "tables",
  "columns",
  "statistics",
  "key_column_usage",
  "table_constraints",
  "referential_constraints",
  "views",
  "routines",
  "triggers",
  "partitions",
  "engines",
  "collations",
  "character_sets",
  "user_privileges",
  "schema_privileges",
  "processlist",
  "anydb_tenant_usage",
  "anydb_database_usage",
  "user",
  "global_priv",
  "db",
  "tables_priv",
  "columns_priv",
  "proc",
  "time_zone_name",
  "session_variables",
  "global_variables",
  "threads",
  "events_statements_summary_by_digest",
  "events_statements_summary_global_by_event_name",
];

/// First identifier reserved for synthesized system metadata.
const SYSTEM_ID_BEGIN: u32 = 1;

/// Last identifier reserved for synthesized system metadata.
const SYSTEM_ID_END: u32 = 0x3fff;

/// First metering view identifier.
pub const BILLING_VIEW_BEGIN: u32 = 0x8000;

/// Last metering view identifier.
pub const BILLING_VIEW_END: u32 = 0x8fff;

/// Last tenant-scope metering view identifier.
const TENANT_VIEW_END: u32 = 0x87ff;

/// Zero-sized MariaDB system-view provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MariaDbSysView;

impl SysViewProviderSpi for MariaDbSysView {
  fn is_system_schema(schema: &str) -> bool {
    schema_id_of(schema).is_some()
  }

  fn implicit_system_schema() -> Option<&'static str> {
    None
  }

  fn system_schema_id() -> SchemaId {
    SchemaId::new(SYSTEM_SCHEMA_ID)
  }

  fn system_schema_name() -> &'static str {
    INFORMATION_SCHEMA
  }

  fn system_schema_of(schema: &str) -> Option<SchemaId> {
    schema_id_of(schema)
  }

  fn system_schema_name_of(schema: &str) -> Option<&'static str> {
    let id = schema_id_of(schema)?;
    Self::system_schema_name_of_id(id)
  }

  fn system_schema_name_of_id(schema_id: SchemaId) -> Option<&'static str> {
    match schema_id.get() {
      SYSTEM_SCHEMA_ID => Some(INFORMATION_SCHEMA),
      MYSQL_SCHEMA_ID => Some(MYSQL_SCHEMA),
      PERFORMANCE_SCHEMA_ID => Some(PERFORMANCE_SCHEMA),
      _ => None,
    }
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    // The relation must exist in the named schema: `mysql.tables` is a
    // bogus pair, while `information_schema.tables` and `mysql.user` are not.
    Self::is_system_schema(schema) && relation(schema, name).is_some()
  }

  fn is_billing_view(view_id: u32) -> bool {
    (BILLING_VIEW_BEGIN..=BILLING_VIEW_END).contains(&view_id)
  }

  fn is_tenant_scope_view(view_id: u32) -> bool {
    (BILLING_VIEW_BEGIN..=TENANT_VIEW_END).contains(&view_id)
  }

  fn is_readonly_system_id(id: u32) -> bool {
    (SYSTEM_ID_BEGIN..=SYSTEM_ID_END).contains(&id)
  }

  fn is_typeof_fn(_name: &str) -> bool {
    false
  }
}

/// Maps one schema name onto its synthetic identifier.
fn schema_id_of(schema: &str) -> Option<SchemaId> {
  let id = if schema.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
    SYSTEM_SCHEMA_ID
  } else if schema.eq_ignore_ascii_case(MYSQL_SCHEMA) {
    MYSQL_SCHEMA_ID
  } else if schema.eq_ignore_ascii_case(PERFORMANCE_SCHEMA) {
    PERFORMANCE_SCHEMA_ID
  } else {
    return None;
  };
  Some(SchemaId::new(id))
}

/// Resolves a synthesized system view name.
///
/// # Errors
///
/// Returns [`Error::UnknownView`] for names outside the synthesized catalogue.
pub fn canonical_view(name: &str) -> Result<&'static str> {
  RELATION_LI
    .iter()
    .map(|relation| relation.name)
    .find(|view| name.eq_ignore_ascii_case(view))
    .ok_or_else(|| Error::UnknownView(name.to_owned()))
}
