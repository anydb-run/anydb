//! Static schemas of the synthesized MariaDB system relations.
//!
//! Every virtual relation is described once here. The planner turns a spec into
//! a detached table snapshot and the executor renders its rows on demand, so the
//! catalog never stores a per-tenant copy of these definitions.

use anydb_base::SqlType;

/// Synthesized `information_schema` schema.
pub const INFORMATION_SCHEMA: &str = "information_schema";
/// Synthesized `mysql` schema.
pub const MYSQL_SCHEMA: &str = "mysql";
/// Synthesized `performance_schema` schema.
pub const PERFORMANCE_SCHEMA: &str = "performance_schema";

/// One synthetic column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VirtualColumn {
  /// Canonical column name.
  pub name: &'static str,
  /// Engine-neutral declared type.
  pub sql_type: SqlType,
  /// Whether the column may be `NULL`.
  pub nullable: bool,
}

/// One synthetic relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VirtualRelation {
  /// Owning schema.
  pub schema: &'static str,
  /// Canonical lower-case relation name.
  pub name: &'static str,
  /// Stable virtual relation identifier used by `SysViewScan`.
  pub view_id: u32,
  /// Columns in declaration order.
  pub col_li: &'static [VirtualColumn],
}

macro_rules! col {
  ($name:literal, $ty:ident, $null:literal) => {
    VirtualColumn {
      name: $name,
      sql_type: SqlType::$ty,
      nullable: $null,
    }
  };
}

macro_rules! rel {
  ($schema:expr, $name:literal, $id:expr, [$(($column:literal, $ty:ident, $null:literal)),* $(,)?]) => {
    VirtualRelation {
      schema: $schema,
      name: $name,
      view_id: $id,
      col_li: &[$(col!($column, $ty, $null)),*],
    }
  };
}

/// First virtual relation identifier of the information schema.
const INFO_ID_BEGIN: u32 = 1;
/// First virtual relation identifier of the mysql schema.
const MYSQL_ID_BEGIN: u32 = 0x1000;
/// First virtual relation identifier of the performance schema.
const PERF_ID_BEGIN: u32 = 0x2000;

/// Every synthesized relation, searched by schema and name.
pub static RELATION_LI: &[VirtualRelation] = &[
  rel!(
    INFORMATION_SCHEMA,
    "schemata",
    INFO_ID_BEGIN,
    [
      ("CATALOG_NAME", Text, false),
      ("SCHEMA_NAME", Text, false),
      ("DEFAULT_CHARACTER_SET_NAME", Text, false),
      ("DEFAULT_COLLATION_NAME", Text, false),
      ("SQL_PATH", Text, true),
      ("DEFAULT_ENCRYPTION", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "tables",
    INFO_ID_BEGIN + 1,
    [
      ("TABLE_CATALOG", Text, false),
      ("TABLE_SCHEMA", Text, false),
      ("TABLE_NAME", Text, false),
      ("TABLE_TYPE", Text, false),
      ("ENGINE", Text, true),
      ("VERSION", Int8, true),
      ("ROW_FORMAT", Text, true),
      ("TABLE_ROWS", Uint8, true),
      ("AVG_ROW_LENGTH", Uint8, true),
      ("DATA_LENGTH", Uint8, true),
      ("MAX_DATA_LENGTH", Uint8, true),
      ("INDEX_LENGTH", Uint8, true),
      ("DATA_FREE", Uint8, true),
      ("AUTO_INCREMENT", Uint8, true),
      ("CREATE_TIME", Text, true),
      ("UPDATE_TIME", Text, true),
      ("CHECK_TIME", Text, true),
      ("TABLE_COLLATION", Text, true),
      ("CHECKSUM", Uint8, true),
      ("CREATE_OPTIONS", Text, false),
      ("TABLE_COMMENT", Text, false),
      ("MAX_INDEX_LENGTH", Uint8, true),
      ("TEMPORARY", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "columns",
    INFO_ID_BEGIN + 2,
    [
      ("TABLE_CATALOG", Text, false),
      ("TABLE_SCHEMA", Text, false),
      ("TABLE_NAME", Text, false),
      ("COLUMN_NAME", Text, false),
      ("ORDINAL_POSITION", Uint8, false),
      ("COLUMN_DEFAULT", Text, true),
      ("IS_NULLABLE", Text, false),
      ("DATA_TYPE", Text, false),
      ("CHARACTER_MAXIMUM_LENGTH", Int8, true),
      ("CHARACTER_OCTET_LENGTH", Int8, true),
      ("NUMERIC_PRECISION", Uint8, true),
      ("NUMERIC_SCALE", Uint8, true),
      ("DATETIME_PRECISION", Uint8, true),
      ("CHARACTER_SET_NAME", Text, true),
      ("COLLATION_NAME", Text, true),
      ("COLUMN_TYPE", Text, false),
      ("COLUMN_KEY", Text, false),
      ("EXTRA", Text, false),
      ("PRIVILEGES", Text, false),
      ("COLUMN_COMMENT", Text, false),
      ("IS_GENERATED", Text, false),
      ("GENERATION_EXPRESSION", Text, true),
      ("SRS_ID", Uint8, true),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "statistics",
    INFO_ID_BEGIN + 3,
    [
      ("TABLE_CATALOG", Text, false),
      ("TABLE_SCHEMA", Text, false),
      ("TABLE_NAME", Text, false),
      ("NON_UNIQUE", Int8, false),
      ("INDEX_SCHEMA", Text, false),
      ("INDEX_NAME", Text, false),
      ("SEQ_IN_INDEX", Uint8, false),
      ("COLUMN_NAME", Text, true),
      ("COLLATION", Text, true),
      ("CARDINALITY", Uint8, true),
      ("SUB_PART", Uint8, true),
      ("PACKED", Text, true),
      ("NULLABLE", Text, false),
      ("INDEX_TYPE", Text, false),
      ("COMMENT", Text, false),
      ("INDEX_COMMENT", Text, false),
      ("IGNORED", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "key_column_usage",
    INFO_ID_BEGIN + 4,
    [
      ("CONSTRAINT_CATALOG", Text, false),
      ("CONSTRAINT_SCHEMA", Text, false),
      ("CONSTRAINT_NAME", Text, false),
      ("TABLE_CATALOG", Text, false),
      ("TABLE_SCHEMA", Text, false),
      ("TABLE_NAME", Text, false),
      ("COLUMN_NAME", Text, false),
      ("ORDINAL_POSITION", Uint8, false),
      ("POSITION_IN_UNIQUE_CONSTRAINT", Uint8, true),
      ("REFERENCED_TABLE_SCHEMA", Text, true),
      ("REFERENCED_TABLE_NAME", Text, true),
      ("REFERENCED_COLUMN_NAME", Text, true),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "table_constraints",
    INFO_ID_BEGIN + 5,
    [
      ("CONSTRAINT_CATALOG", Text, false),
      ("CONSTRAINT_SCHEMA", Text, false),
      ("CONSTRAINT_NAME", Text, false),
      ("TABLE_SCHEMA", Text, false),
      ("TABLE_NAME", Text, false),
      ("CONSTRAINT_TYPE", Text, false),
      ("ENFORCED", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "referential_constraints",
    INFO_ID_BEGIN + 6,
    [
      ("CONSTRAINT_CATALOG", Text, false),
      ("CONSTRAINT_SCHEMA", Text, false),
      ("CONSTRAINT_NAME", Text, false),
      ("UNIQUE_CONSTRAINT_CATALOG", Text, false),
      ("UNIQUE_CONSTRAINT_SCHEMA", Text, true),
      ("UNIQUE_CONSTRAINT_NAME", Text, true),
      ("MATCH_OPTION", Text, false),
      ("UPDATE_RULE", Text, false),
      ("DELETE_RULE", Text, false),
      ("TABLE_NAME", Text, false),
      ("REFERENCED_TABLE_NAME", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "views",
    INFO_ID_BEGIN + 7,
    [
      ("TABLE_CATALOG", Text, false),
      ("TABLE_SCHEMA", Text, false),
      ("TABLE_NAME", Text, false),
      ("VIEW_DEFINITION", Text, false),
      ("CHECK_OPTION", Text, false),
      ("IS_UPDATABLE", Text, false),
      ("DEFINER", Text, false),
      ("SECURITY_TYPE", Text, false),
      ("CHARACTER_SET_CLIENT", Text, false),
      ("COLLATION_CONNECTION", Text, false),
      ("ALGORITHM", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "routines",
    INFO_ID_BEGIN + 8,
    [
      ("SPECIFIC_NAME", Text, false),
      ("ROUTINE_CATALOG", Text, false),
      ("ROUTINE_SCHEMA", Text, false),
      ("ROUTINE_NAME", Text, false),
      ("ROUTINE_TYPE", Text, false),
      ("DATA_TYPE", Text, false),
      ("CHARACTER_MAXIMUM_LENGTH", Int8, true),
      ("NUMERIC_PRECISION", Uint8, true),
      ("NUMERIC_SCALE", Uint8, true),
      ("DTD_IDENTIFIER", Text, true),
      ("ROUTINE_BODY", Text, false),
      ("ROUTINE_DEFINITION", Text, true),
      ("IS_DETERMINISTIC", Text, false),
      ("SQL_DATA_ACCESS", Text, false),
      ("SECURITY_TYPE", Text, false),
      ("DEFINER", Text, false),
      ("SQL_MODE", Text, false),
      ("ROUTINE_COMMENT", Text, false),
      ("CHARACTER_SET_CLIENT", Text, true),
      ("COLLATION_CONNECTION", Text, true),
      ("DATABASE_COLLATION", Text, false),
      ("CREATED", Text, true),
      ("LAST_ALTERED", Text, true),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "triggers",
    INFO_ID_BEGIN + 9,
    [
      ("TRIGGER_CATALOG", Text, false),
      ("TRIGGER_SCHEMA", Text, false),
      ("TRIGGER_NAME", Text, false),
      ("EVENT_MANIPULATION", Text, false),
      ("EVENT_OBJECT_CATALOG", Text, false),
      ("EVENT_OBJECT_SCHEMA", Text, false),
      ("EVENT_OBJECT_TABLE", Text, false),
      ("ACTION_ORDER", Uint8, false),
      ("ACTION_CONDITION", Text, true),
      ("ACTION_STATEMENT", Text, false),
      ("ACTION_ORIENTATION", Text, false),
      ("ACTION_TIMING", Text, false),
      ("SQL_MODE", Text, false),
      ("DEFINER", Text, false),
      ("CHARACTER_SET_CLIENT", Text, false),
      ("COLLATION_CONNECTION", Text, false),
      ("DATABASE_COLLATION", Text, false),
      ("CREATED", Text, true),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "partitions",
    INFO_ID_BEGIN + 10,
    [
      ("TABLE_CATALOG", Text, false),
      ("TABLE_SCHEMA", Text, false),
      ("TABLE_NAME", Text, false),
      ("PARTITION_NAME", Text, true),
      ("SUBPARTITION_NAME", Text, true),
      ("PARTITION_ORDINAL_POSITION", Uint8, true),
      ("SUBPARTITION_ORDINAL_POSITION", Uint8, true),
      ("PARTITION_METHOD", Text, true),
      ("SUBPARTITION_METHOD", Text, true),
      ("PARTITION_EXPRESSION", Text, true),
      ("SUBPARTITION_EXPRESSION", Text, true),
      ("PARTITION_DESCRIPTION", Text, true),
      ("TABLE_ROWS", Uint8, true),
      ("DATA_LENGTH", Uint8, true),
      ("INDEX_LENGTH", Uint8, true),
      ("DATA_FREE", Uint8, true),
      ("CREATE_TIME", Text, true),
      ("UPDATE_TIME", Text, true),
      ("CHECK_TIME", Text, true),
      ("CHECKSUM", Uint8, true),
      ("PARTITION_COMMENT", Text, false),
      ("NODEGROUP", Text, false),
      ("TABLESPACE_NAME", Text, true),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "engines",
    INFO_ID_BEGIN + 11,
    [
      ("ENGINE", Text, false),
      ("SUPPORT", Text, false),
      ("COMMENT", Text, false),
      ("TRANSACTIONS", Text, true),
      ("XA", Text, true),
      ("SAVEPOINTS", Text, true),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "collations",
    INFO_ID_BEGIN + 12,
    [
      ("COLLATION_NAME", Text, false),
      ("CHARACTER_SET_NAME", Text, false),
      ("ID", Uint8, false),
      ("IS_DEFAULT", Text, false),
      ("IS_COMPILED", Text, false),
      ("SORTLEN", Uint8, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "character_sets",
    INFO_ID_BEGIN + 13,
    [
      ("CHARACTER_SET_NAME", Text, false),
      ("DEFAULT_COLLATE_NAME", Text, false),
      ("DESCRIPTION", Text, false),
      ("MAXLEN", Uint8, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "user_privileges",
    INFO_ID_BEGIN + 14,
    [
      ("GRANTEE", Text, false),
      ("TABLE_CATALOG", Text, false),
      ("PRIVILEGE_TYPE", Text, false),
      ("IS_GRANTABLE", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "schema_privileges",
    INFO_ID_BEGIN + 15,
    [
      ("GRANTEE", Text, false),
      ("TABLE_CATALOG", Text, false),
      ("TABLE_SCHEMA", Text, false),
      ("PRIVILEGE_TYPE", Text, false),
      ("IS_GRANTABLE", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "processlist",
    INFO_ID_BEGIN + 16,
    [
      ("ID", Uint8, false),
      ("USER", Text, false),
      ("HOST", Text, false),
      ("DB", Text, true),
      ("COMMAND", Text, false),
      ("TIME", Int8, false),
      ("STATE", Text, true),
      ("INFO", Text, true),
      ("TIME_MS", Int8, false),
      ("STAGE", Uint8, false),
      ("MAX_STAGE", Uint8, false),
      ("PROGRESS", Int8, false),
      ("MEMORY_USED", Uint8, false),
      ("EXAMINED_ROWS", Uint8, false),
      ("QUERY_ID", Uint8, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "collation_character_set_applicability",
    INFO_ID_BEGIN + 19,
    [
      ("COLLATION_NAME", Text, false),
      ("CHARACTER_SET_NAME", Text, false),
      ("FULL_COLLATION_NAME", Text, false),
      ("ID", Uint8, false),
      ("IS_DEFAULT", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "parameters",
    INFO_ID_BEGIN + 17,
    [
      ("SPECIFIC_CATALOG", Text, false),
      ("SPECIFIC_SCHEMA", Text, false),
      ("SPECIFIC_NAME", Text, false),
      ("ORDINAL_POSITION", Int8, false),
      ("PARAMETER_MODE", Text, true),
      ("PARAMETER_NAME", Text, true),
      ("DATA_TYPE", Text, false),
      ("CHARACTER_MAXIMUM_LENGTH", Int8, true),
      ("CHARACTER_OCTET_LENGTH", Int8, true),
      ("NUMERIC_PRECISION", Uint8, true),
      ("NUMERIC_SCALE", Int8, true),
      ("DATETIME_PRECISION", Uint8, true),
      ("CHARACTER_SET_NAME", Text, true),
      ("COLLATION_NAME", Text, true),
      ("DTD_IDENTIFIER", Text, false),
      ("ROUTINE_TYPE", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "events",
    INFO_ID_BEGIN + 18,
    [
      ("EVENT_CATALOG", Text, false),
      ("EVENT_SCHEMA", Text, false),
      ("EVENT_NAME", Text, false),
      ("DEFINER", Text, false),
      ("TIME_ZONE", Text, false),
      ("EVENT_BODY", Text, false),
      ("EVENT_DEFINITION", Text, false),
      ("EVENT_TYPE", Text, false),
      ("EXECUTE_AT", Text, true),
      ("INTERVAL_VALUE", Text, true),
      ("INTERVAL_FIELD", Text, true),
      ("SQL_MODE", Text, false),
      ("STARTS", Text, true),
      ("ENDS", Text, true),
      ("STATUS", Text, false),
      ("ON_COMPLETION", Text, false),
      ("CREATED", Text, false),
      ("LAST_ALTERED", Text, false),
      ("LAST_EXECUTED", Text, true),
      ("EVENT_COMMENT", Text, false),
      ("ORIGINATOR", Int8, false),
      ("CHARACTER_SET_CLIENT", Text, false),
      ("COLLATION_CONNECTION", Text, false),
      ("DATABASE_COLLATION", Text, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "plugins",
    INFO_ID_BEGIN + 20,
    [
      ("PLUGIN_NAME", Text, false),
      ("PLUGIN_VERSION", Text, false),
      ("PLUGIN_STATUS", Text, false),
      ("PLUGIN_TYPE", Text, false),
      ("PLUGIN_TYPE_VERSION", Text, false),
      ("PLUGIN_LIBRARY", Text, true),
      ("PLUGIN_LIBRARY_VERSION", Text, true),
      ("PLUGIN_AUTHOR", Text, true),
      ("PLUGIN_DESCRIPTION", Text, true),
      ("PLUGIN_LICENSE", Text, true),
      ("LOAD_OPTION", Text, false),
      ("PLUGIN_MATURITY", Text, false),
      ("PLUGIN_AUTH_VERSION", Text, true),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "anydb_tenant_usage",
    0x8000,
    [
      ("TENANT_ID", Uint8, false),
      ("ENGINE", Text, false),
      ("WINDOW_START_MS", Uint8, false),
      ("NET_BYTE_CNT", Uint8, false),
      ("READ_OP_CNT", Uint8, false),
      ("WRITE_OP_CNT", Uint8, false),
      ("SQL_CPU_US", Uint8, false),
      ("TIKV_CPU_US", Uint8, false),
      ("PROCESSED_BYTE_CNT", Uint8, false),
      ("WRITE_BYTE_CNT", Uint8, false),
      ("LOGICAL_BYTE_DELTA", Int8, false),
    ]
  ),
  rel!(
    INFORMATION_SCHEMA,
    "anydb_database_usage",
    0x8800,
    [
      ("TENANT_ID", Uint8, false),
      ("DATABASE_ID", Uint8, false),
      ("DATABASE_NAME", Text, false),
      ("ENGINE", Text, false),
      ("WINDOW_START_MS", Uint8, false),
      ("NET_BYTE_CNT", Uint8, false),
      ("READ_OP_CNT", Uint8, false),
      ("WRITE_OP_CNT", Uint8, false),
      ("SQL_CPU_US", Uint8, false),
      ("TIKV_CPU_US", Uint8, false),
      ("PROCESSED_BYTE_CNT", Uint8, false),
      ("WRITE_BYTE_CNT", Uint8, false),
      ("LOGICAL_BYTE_DELTA", Int8, false),
    ]
  ),
  rel!(
    MYSQL_SCHEMA,
    "user",
    MYSQL_ID_BEGIN,
    [
      ("Host", Text, false),
      ("User", Text, false),
      ("Password", Text, false),
      ("plugin", Text, false),
      ("authentication_string", Text, true),
      ("Select_priv", Text, false),
      ("Insert_priv", Text, false),
      ("Update_priv", Text, false),
      ("Delete_priv", Text, false),
      ("Create_priv", Text, false),
      ("Drop_priv", Text, false),
      ("Grant_priv", Text, false),
      ("Super_priv", Text, false),
      ("account_locked", Text, false),
    ]
  ),
  rel!(
    MYSQL_SCHEMA,
    "global_priv",
    MYSQL_ID_BEGIN + 1,
    [
      ("Host", Text, false),
      ("User", Text, false),
      ("Priv", Text, false),
    ]
  ),
  rel!(
    MYSQL_SCHEMA,
    "db",
    MYSQL_ID_BEGIN + 2,
    [
      ("Host", Text, false),
      ("Db", Text, false),
      ("User", Text, false),
      ("Select_priv", Text, false),
      ("Insert_priv", Text, false),
      ("Update_priv", Text, false),
      ("Delete_priv", Text, false),
      ("Create_priv", Text, false),
      ("Drop_priv", Text, false),
      ("Grant_priv", Text, false),
    ]
  ),
  rel!(
    MYSQL_SCHEMA,
    "tables_priv",
    MYSQL_ID_BEGIN + 3,
    [
      ("Host", Text, false),
      ("Db", Text, false),
      ("User", Text, false),
      ("Table_name", Text, false),
      ("Grantor", Text, false),
      ("Timestamp", Text, false),
      ("Table_priv", Text, false),
      ("Column_priv", Text, false),
    ]
  ),
  rel!(
    MYSQL_SCHEMA,
    "columns_priv",
    MYSQL_ID_BEGIN + 4,
    [
      ("Host", Text, false),
      ("Db", Text, false),
      ("User", Text, false),
      ("Table_name", Text, false),
      ("Column_name", Text, false),
      ("Timestamp", Text, false),
      ("Column_priv", Text, false),
    ]
  ),
  rel!(
    MYSQL_SCHEMA,
    "proc",
    MYSQL_ID_BEGIN + 5,
    [
      ("Db", Text, false),
      ("Name", Text, false),
      ("Type", Text, false),
      ("Specific_name", Text, false),
      ("Language", Text, false),
      ("Sql_data_access", Text, false),
      ("Is_deterministic", Text, false),
      ("Security_type", Text, false),
      ("Param_list", Text, false),
      ("Returns", Text, true),
      ("Body", Text, false),
      ("Definer", Text, false),
      ("Created", Text, false),
      ("Modified", Text, false),
      ("Sql_mode", Text, false),
      ("Comment", Text, false),
      ("Character_set_client", Text, false),
      ("Collation_connection", Text, false),
      ("Db_collation", Text, false),
      ("Body_utf8", Text, false),
    ]
  ),
  rel!(
    MYSQL_SCHEMA,
    "time_zone_name",
    MYSQL_ID_BEGIN + 6,
    [("Name", Text, false), ("Time_zone_id", Uint8, false),]
  ),
  rel!(
    PERFORMANCE_SCHEMA,
    "session_variables",
    PERF_ID_BEGIN,
    [
      ("VARIABLE_NAME", Text, false),
      ("VARIABLE_VALUE", Text, true),
    ]
  ),
  rel!(
    PERFORMANCE_SCHEMA,
    "global_variables",
    PERF_ID_BEGIN + 1,
    [
      ("VARIABLE_NAME", Text, false),
      ("VARIABLE_VALUE", Text, true),
    ]
  ),
  rel!(
    PERFORMANCE_SCHEMA,
    "threads",
    PERF_ID_BEGIN + 2,
    [
      ("THREAD_ID", Uint8, false),
      ("NAME", Text, false),
      ("TYPE", Text, false),
      ("PROCESSLIST_ID", Uint8, true),
      ("PROCESSLIST_USER", Text, true),
      ("PROCESSLIST_HOST", Text, true),
      ("PROCESSLIST_DB", Text, true),
      ("PROCESSLIST_COMMAND", Text, true),
      ("PROCESSLIST_TIME", Int8, true),
      ("PROCESSLIST_STATE", Text, true),
      ("PROCESSLIST_INFO", Text, true),
    ]
  ),
  rel!(
    PERFORMANCE_SCHEMA,
    "events_statements_summary_by_digest",
    PERF_ID_BEGIN + 3,
    [
      ("SCHEMA_NAME", Text, true),
      ("DIGEST", Text, true),
      ("DIGEST_TEXT", Text, true),
      ("COUNT_STAR", Uint8, false),
      ("SUM_TIMER_WAIT", Uint8, false),
      ("MIN_TIMER_WAIT", Uint8, false),
      ("AVG_TIMER_WAIT", Uint8, false),
      ("MAX_TIMER_WAIT", Uint8, false),
      ("SUM_ROWS_AFFECTED", Uint8, false),
      ("SUM_ROWS_SENT", Uint8, false),
      ("SUM_ROWS_EXAMINED", Uint8, false),
      ("SUM_NO_INDEX_USED", Uint8, false),
      ("SUM_CREATED_TMP_TABLES", Uint8, false),
      ("SUM_SORT_ROWS", Uint8, false),
      ("FIRST_SEEN", Text, true),
      ("LAST_SEEN", Text, true),
    ]
  ),
  rel!(
    PERFORMANCE_SCHEMA,
    "events_statements_summary_global_by_event_name",
    PERF_ID_BEGIN + 4,
    [
      ("EVENT_NAME", Text, false),
      ("COUNT_STAR", Uint8, false),
      ("SUM_TIMER_WAIT", Uint8, false),
      ("MIN_TIMER_WAIT", Uint8, false),
      ("AVG_TIMER_WAIT", Uint8, false),
      ("MAX_TIMER_WAIT", Uint8, false),
      ("SUM_LOCK_TIME", Uint8, false),
      ("SUM_ERRORS", Uint8, false),
      ("SUM_WARNINGS", Uint8, false),
      ("SUM_ROWS_AFFECTED", Uint8, false),
      ("SUM_ROWS_SENT", Uint8, false),
      ("SUM_ROWS_EXAMINED", Uint8, false),
    ]
  ),
];

/// Looks up one relation by schema and canonical name.
#[must_use]
pub fn relation(schema: &str, name: &str) -> Option<&'static VirtualRelation> {
  RELATION_LI.iter().find(|relation| {
    relation.schema.eq_ignore_ascii_case(schema) && relation.name.eq_ignore_ascii_case(name)
  })
}

/// Looks up one relation by virtual identifier.
#[must_use]
pub fn relation_by_id(view_id: u32) -> Option<&'static VirtualRelation> {
  RELATION_LI
    .iter()
    .find(|relation| relation.view_id == view_id)
}
