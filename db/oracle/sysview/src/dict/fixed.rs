//! Row synthesis for fixed-name dictionary and dynamic performance views.

use super::{DictCatalog, DictRow, DictRowList, DictSession, model::id_i64};

/// Oracle compatibility version reported by the dynamic performance views.
pub const ORACLE_VERSION: &str = "19.0.0.0.0";

/// Primary `V$VERSION.BANNER` text.
pub const ORACLE_BANNER: &str =
  "Oracle Database 19c Enterprise Edition Release 19.0.0.0.0 - Production";

/// `V$VERSION.BANNER_FULL` text.
pub const ORACLE_BANNER_FULL: &str =
  "Oracle Database 19c Enterprise Edition Release 19.0.0.0.0 - Production\nVersion 19.0.0.0.0";

/// Database-level `NLS_*` parameter rows.
const NLS_DATABASE_LI: [(&str, &str); 19] = [
  ("NLS_CALENDAR", "GREGORIAN"),
  ("NLS_CHARACTERSET", "AL32UTF8"),
  ("NLS_COMP", "BINARY"),
  ("NLS_CURRENCY", "$"),
  ("NLS_DATE_FORMAT", "DD-MON-RR"),
  ("NLS_DATE_LANGUAGE", "AMERICAN"),
  ("NLS_DUAL_CURRENCY", "$"),
  ("NLS_ISO_CURRENCY", "AMERICA"),
  ("NLS_LANGUAGE", "AMERICAN"),
  ("NLS_LENGTH_SEMANTICS", "BYTE"),
  ("NLS_NCHAR_CHARACTERSET", "AL16UTF16"),
  ("NLS_NCHAR_CONV_EXCP", "FALSE"),
  ("NLS_NUMERIC_CHARACTERS", ".,"),
  ("NLS_SORT", "BINARY"),
  ("NLS_TERRITORY", "AMERICA"),
  ("NLS_TIME_FORMAT", "HH.MI.SSXFF AM"),
  ("NLS_TIMESTAMP_FORMAT", "DD-MON-RR HH.MI.SSXFF AM"),
  ("NLS_TIMESTAMP_TZ_FORMAT", "DD-MON-RR HH.MI.SSXFF AM TZR"),
  ("NLS_TIME_TZ_FORMAT", "HH.MI.SSXFF AM TZR"),
];

/// Session-level `NLS_*` parameter rows.
const NLS_SESSION_LI: [(&str, &str); 19] = [
  ("NLS_CALENDAR", "GREGORIAN"),
  ("NLS_CHARACTERSET", "AL32UTF8"),
  ("NLS_COMP", "BINARY"),
  ("NLS_CURRENCY", "$"),
  ("NLS_DATE_FORMAT", "YYYY-MM-DD HH24:MI:SS"),
  ("NLS_DATE_LANGUAGE", "AMERICAN"),
  ("NLS_DUAL_CURRENCY", "$"),
  ("NLS_ISO_CURRENCY", "AMERICA"),
  ("NLS_LANGUAGE", "AMERICAN"),
  ("NLS_LENGTH_SEMANTICS", "BYTE"),
  ("NLS_NCHAR_CHARACTERSET", "AL16UTF16"),
  ("NLS_NCHAR_CONV_EXCP", "FALSE"),
  ("NLS_NUMERIC_CHARACTERS", ".,"),
  ("NLS_SORT", "BINARY"),
  ("NLS_TERRITORY", "AMERICA"),
  ("NLS_TIME_FORMAT", "HH24:MI:SS"),
  ("NLS_TIMESTAMP_FORMAT", "YYYY-MM-DD HH24:MI:SS.FF"),
  (
    "NLS_TIMESTAMP_TZ_FORMAT",
    "YYYY-MM-DD HH24:MI:SS.FF TZH:TZM",
  ),
  ("NLS_TIME_TZ_FORMAT", "HH24:MI:SS.FF TZH:TZM"),
];

/// Synthesizes `NLS_DATABASE_PARAMETERS`.
pub(crate) fn nls_database_row_li<'a>() -> DictRowList<'a> {
  NLS_DATABASE_LI
    .iter()
    .map(|(name, value)| DictRow::new().text("PARAMETER", name).text("VALUE", value))
    .collect()
}

/// Synthesizes `NLS_SESSION_PARAMETERS`.
pub(crate) fn nls_session_row_li<'a>() -> DictRowList<'a> {
  NLS_SESSION_LI
    .iter()
    .map(|(name, value)| DictRow::new().text("PARAMETER", name).text("VALUE", value))
    .collect()
}

/// Synthesizes `V$VERSION`.
pub(crate) fn v_version_row_li<'a>(session: &DictSession) -> DictRowList<'a> {
  vec![
    DictRow::new()
      .text("BANNER", ORACLE_BANNER)
      .text("BANNER_FULL", ORACLE_BANNER_FULL)
      .text("BANNER_LEGACY", ORACLE_BANNER_FULL)
      .int("CON_ID", id_i64(session.db_id.get())),
  ]
}

/// Synthesizes `V$SESSION` for the caller session.
pub(crate) fn v_session_row_li<'a>(session: &DictSession) -> DictRowList<'a> {
  let sid = id_i64(session.schema_id.get());
  vec![
    DictRow::new()
      .int("SID", sid)
      .int("SERIAL#", 1)
      .int("AUDSID", sid)
      .int("USER#", sid)
      .owned("USERNAME", session.user_name.clone())
      .int("SCHEMA#", sid)
      .owned("SCHEMANAME", session.user_name.clone())
      .text("STATUS", "ACTIVE")
      .text("SERVER", "DEDICATED")
      .text("TYPE", "USER")
      .text("OSUSER", "anydb")
      .text("MACHINE", "anydb")
      .text("TERMINAL", "UNKNOWN")
      .text("PROGRAM", "anydb@localhost")
      .text("MODULE", "anydb")
      .text("ACTION", "")
      .owned("CLIENT_IDENTIFIER", session.user_name.clone())
      .text("STATE", "WAITING")
      .int("LAST_CALL_ET", 0)
      .int("INST_ID", 1)
      .text("SERVICE_NAME", "anydb")
      .int("CON_ID", id_i64(session.db_id.get())),
  ]
}

/// Synthesizes `V$INSTANCE`.
pub(crate) fn v_instance_row_li<'a>(session: &DictSession) -> DictRowList<'a> {
  vec![
    DictRow::new()
      .int("INSTANCE_NUMBER", 1)
      .text("INSTANCE_NAME", "anydb")
      .text("HOST_NAME", "anydb")
      .text("VERSION", ORACLE_VERSION)
      .text("STATUS", "OPEN")
      .text("PARALLEL", "YES")
      .text("ARCHIVER", "STOPPED")
      .int("THREAD#", 1)
      .text("ARCHIVE", "STOPPED")
      .text("LOGINS", "ALLOWED")
      .text("SHUTDOWN_PENDING", "NO")
      .text("DATABASE_STATUS", "ACTIVE")
      .text("INSTANCE_ROLE", "PRIMARY_INSTANCE")
      .text("ACTIVE_STATE", "NORMAL")
      .text("BLOCKED", "NO")
      .text("INSTANCE_MODE", "READ-WRITE")
      .text("EDITION", "EE")
      .text("FAMILY", "RDBMS")
      .text("DATABASE_TYPE", "SINGLE")
      .int("CON_ID", id_i64(session.db_id.get())),
  ]
}

/// Synthesizes `V$DATABASE` for the caller database.
pub(crate) fn v_database_row_li<'a>(
  cat: &'a DictCatalog,
  session: &DictSession,
) -> DictRowList<'a> {
  let Some(database) = cat.database(session) else {
    return Vec::new();
  };
  vec![
    DictRow::new()
      .int("DBID", id_i64(database.db_id.get()))
      .text("NAME", database.name.as_str())
      .text("DB_UNIQUE_NAME", database.name.as_str())
      .text("OPEN_MODE", database.open_mode)
      .text("DATABASE_ROLE", "PRIMARY")
      .text("LOG_MODE", "NOARCHIVELOG")
      .text("CONTROLFILE_TYPE", "CURRENT")
      .text("OPEN_RESETLOGS", "NO")
      .text("PROTECTION_MODE", "MAXIMUM PERFORMANCE")
      .text("PROTECTION_LEVEL", "MAXIMUM PERFORMANCE")
      .text("REMOTE_ARCHIVE", "ENABLED")
      .text("ARCHIVELOG_COMPRESSION", "DISABLED")
      .text("SWITCHOVER_STATUS", "NOT ALLOWED")
      .text("DATAGUARD_BROKER", "DISABLED")
      .text("GUARD_STATUS", "NONE")
      .text("SUPPLEMENTAL_LOG_DATA_MIN", "NO")
      .text("SUPPLEMENTAL_LOG_DATA_PK", "NO")
      .text("SUPPLEMENTAL_LOG_DATA_UI", "NO")
      .text("FORCE_LOGGING", "NO")
      .text("PLATFORM_NAME", "Linux x86 64-bit")
      .text("LOGGING", "YES")
      .text("FS_FAILOVER_STATUS", "DISABLED")
      .text("CDB", "NO")
      .int("CON_ID", id_i64(session.db_id.get()))
      .int("PDB_COUNT", 0),
  ]
}

/// Synthesizes `DBA_ANYDB_USAGE` for the caller tenant and database.
pub(crate) fn anydb_usage_row_li<'a>(
  cat: &'a DictCatalog,
  session: &DictSession,
) -> DictRowList<'a> {
  cat
    .usage_li
    .iter()
    .filter(|usage| cat.usage_visible(usage, session))
    .map(|usage| {
      let counter = usage.counter;
      DictRow::new()
        .int("TENANT_ID", id_i64(usage.tenant_id.get()))
        .int("DB_ID", id_i64(usage.db_id.get()))
        .int("ROLE_ID", id_i64(usage.role_id.get()))
        .int("SQL_CPU_US", id_i64(counter.sql_cpu_us))
        .int("TIKV_CPU_US", id_i64(counter.tikv_cpu_us))
        .int("READ_OP_CNT", id_i64(counter.read_op_cnt))
        .int("WRITE_OP_CNT", id_i64(counter.write_op_cnt))
        .int("PROCESSED_BYTE_CNT", id_i64(counter.processed_byte_cnt))
        .int("WRITE_BYTE_CNT", id_i64(counter.write_byte_cnt))
        .int("NET_BYTE_CNT", id_i64(counter.net_byte_cnt))
        .int("LOGICAL_BYTE_DELTA", counter.logical_byte_delta)
    })
    .collect()
}
