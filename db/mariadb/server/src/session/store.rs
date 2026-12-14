//! Typed MariaDB session variables over the shared four-layer store.
//!
//! The wire surface keeps MariaDB's textual spellings, while the store holds
//! typed [`VarValue`] entries: `sql_mode` is a [`MariaDbSqlMode`] bitset and
//! transaction settings are a [`TxnSetting`] rebuilt into the storage
//! configuration by the executor.

use std::env::consts::{ARCH, OS};

use anydb_base::{DatabaseId, TenantId};
use anydb_mariadb_proto::SERVER_VERSION;
use anydb_mariadb_sysview::{
  CHARSET_SPEC_LI, COLLATION_SPEC_LI, canonical_charset, canonical_collation,
};
use anydb_sql_dialect::{
  MariaDbDialect, MariaDbSqlMode, SQL_MODE_VAR, SessionVarStore, TXN_SETTING_VAR, TxnIsolation,
  TxnSetting, VarValue,
};

/// Time zones known to the session surface.
pub const TIME_ZONE_LI: [&str; 4] = ["SYSTEM", "UTC", "+00:00", "Etc/UTC"];
/// Default character set name.
pub const CHARSET_DEFAULT: &str = CHARSET_SPEC_LI[0].name;
/// Default connection collation name.
pub const COLLATION_DEFAULT: &str = COLLATION_SPEC_LI[0].name;
/// Every session variable name reported by `SHOW VARIABLES`.
pub const VAR_NAME_LI: [&str; 46] = [
  "version",
  "version_comment",
  "sql_mode",
  "autocommit",
  "transaction_isolation",
  "tx_isolation",
  "lower_case_table_names",
  "max_allowed_packet",
  "character_set_client",
  "character_set_connection",
  "character_set_results",
  "character_set_server",
  "collation_connection",
  "collation_server",
  "time_zone",
  "system_time_zone",
  "max_execution_time",
  "init_connect",
  "lc_messages",
  "interactive_timeout",
  "wait_timeout",
  "net_write_timeout",
  "net_read_timeout",
  "sql_auto_is_null",
  "default_storage_engine",
  "have_innodb",
  "innodb_buffer_pool_size",
  "innodb_log_file_size",
  "innodb_log_files_in_group",
  "key_buffer_size",
  "key_cache_block_size",
  "max_connections",
  "max_heap_table_size",
  "open_files_limit",
  "slow_launch_time",
  "slow_query_log",
  "long_query_time",
  "thread_cache_size",
  "tmp_table_size",
  "concurrent_insert",
  "version_compile_machine",
  "version_compile_os",
  "log_slow_queries",
  "query_cache_size",
  "query_cache_type",
  "query_cache_limit",
];

/// Builds a store seeded with the MariaDB session defaults.
pub(crate) fn default_store(
  tenant_id: TenantId,
  db_id: DatabaseId,
) -> SessionVarStore<MariaDbDialect> {
  let mut store = SessionVarStore::new(tenant_id, db_id);
  store.set_global("max_execution_time", 0_i64);
  store.set_global("autocommit", true);
  store.set_global(SQL_MODE_VAR, VarValue::SqlMode(MariaDbSqlMode::DEFAULT));
  store.set_global(TXN_SETTING_VAR, VarValue::Txn(TxnSetting::new()));
  store.set_global("time_zone", "SYSTEM");
  store.set_global("character_set_client", CHARSET_DEFAULT);
  store.set_global("character_set_connection", CHARSET_DEFAULT);
  store.set_global("character_set_results", CHARSET_DEFAULT);
  store.set_global("collation_connection", COLLATION_DEFAULT);
  store.set_global("collation_server", COLLATION_DEFAULT);
  store.set_global("interactive_timeout", 28_800_i64);
  store.set_global("wait_timeout", 28_800_i64);
  store.set_global("net_write_timeout", 60_i64);
  store.set_global("net_read_timeout", 30_i64);
  store.set_global("max_allowed_packet", 16 * 1024 * 1024_i64);
  store.set_global("sql_auto_is_null", false);
  store.set_global("lower_case_table_names", 0_i64);
  store.set_global("init_connect", "");
  store.set_global("lc_messages", "en_US");
  store
}

/// Default typed value of one resettable session variable.
pub(crate) fn default_var_value(key: &str) -> Option<VarValue> {
  Some(match key {
    "max_execution_time" | "lower_case_table_names" => VarValue::Int(0),
    "autocommit" => VarValue::Bool(true),
    "sql_auto_is_null" => VarValue::Bool(false),
    "sql_mode" => VarValue::SqlMode(MariaDbSqlMode::DEFAULT),
    "time_zone" => VarValue::Text(String::from("SYSTEM")),
    "character_set_client" | "character_set_connection" | "character_set_results" => {
      VarValue::Text(String::from(CHARSET_DEFAULT))
    }
    "collation_connection" | "collation_server" => VarValue::Text(String::from(COLLATION_DEFAULT)),
    "init_connect" => VarValue::Text(String::new()),
    "lc_messages" => VarValue::Text(String::from("en_US")),
    "interactive_timeout" | "wait_timeout" => VarValue::Int(28_800),
    "net_write_timeout" => VarValue::Int(60),
    "net_read_timeout" => VarValue::Int(30),
    "max_allowed_packet" => VarValue::Int(16 * 1024 * 1024),
    "long_query_time" => VarValue::Text(String::from("10.000000")),
    _ => return None,
  })
}

/// Textual value of one system variable, or `None` for an unknown name.
pub(crate) fn var_text(store: &SessionVarStore<MariaDbDialect>, raw: &str) -> Option<String> {
  let key = normalize_system_name(raw)?;
  Some(match key.as_str() {
    "version" => String::from(SERVER_VERSION),
    "version_comment" => String::from("AnyDB MariaDB-compatible server"),
    "sql_mode" => sql_mode(store).to_text(),
    "transaction_isolation" | "tx_isolation" => isolation_text(txn_isolation(store)),
    "system_time_zone" => String::from("UTC"),
    "license" => String::from("MulanPSL-2.0"),
    "default_storage_engine" => String::from("InnoDB"),
    "character_set_server" => String::from(CHARSET_DEFAULT),
    "collation_database" => String::from(var_str(store, "collation_server")),
    "sql_auto_is_null" => u8::from(var_bool(store, "sql_auto_is_null")).to_string(),
    "have_innodb" => String::from("YES"),
    "innodb_buffer_pool_size" => String::from("134217728"),
    "innodb_log_file_size" => String::from("50331648"),
    "innodb_log_files_in_group" => String::from("2"),
    "key_buffer_size" => String::from("8388608"),
    "key_cache_block_size" => String::from("1024"),
    "max_connections" => String::from("151"),
    "max_heap_table_size" => String::from("16777216"),
    "open_files_limit" => String::from("65536"),
    "slow_launch_time" => String::from("2"),
    "slow_query_log" => String::from("OFF"),
    "long_query_time" => store
      .get("long_query_time")
      .map(value_text)
      .unwrap_or_else(|| String::from("10.000000")),
    "thread_cache_size" => String::from("8"),
    "tmp_table_size" => String::from("16777216"),
    "concurrent_insert" => String::from("AUTO"),
    "version_compile_machine" => String::from(ARCH),
    "version_compile_os" => String::from(OS),
    "log_slow_queries" => String::from("OFF"),
    "query_cache_size" => String::from("0"),
    "query_cache_type" => String::from("OFF"),
    "query_cache_limit" => String::from("1048576"),
    _ => value_text(store.get(&key)?),
  })
}

/// Textual value of one system variable, defaulting to the empty string.
pub(crate) fn var_text_or_empty(store: &SessionVarStore<MariaDbDialect>, raw: &str) -> String {
  var_text(store, raw).unwrap_or_default()
}

/// Typed `sql_mode` of the store, or the MariaDB default.
pub(crate) fn sql_mode(store: &SessionVarStore<MariaDbDialect>) -> MariaDbSqlMode {
  match store.sql_mode() {
    Some(mode) => mode,
    None => MariaDbSqlMode::DEFAULT,
  }
}

/// Typed transaction settings of the store, or the MariaDB default.
pub(crate) fn txn_setting(store: &SessionVarStore<MariaDbDialect>) -> TxnSetting {
  match store.txn_setting() {
    Some(setting) => *setting,
    None => TxnSetting::new(),
  }
}

/// Requested isolation level of the next transaction.
pub(crate) fn txn_isolation(store: &SessionVarStore<MariaDbDialect>) -> TxnIsolation {
  txn_setting(store).isolation
}

/// Reads one boolean variable, defaulting to `false` when it is unset.
pub(crate) fn var_bool(store: &SessionVarStore<MariaDbDialect>, key: &str) -> bool {
  matches!(store.get(key).and_then(VarValue::as_bool), Some(true))
}

/// Reads one integer variable, defaulting to zero when it is unset.
pub(crate) fn var_int(store: &SessionVarStore<MariaDbDialect>, key: &str) -> i64 {
  store.get(key).and_then(VarValue::as_i64).unwrap_or(0)
}

/// Reads one unsigned variable, defaulting to zero when it is unset.
pub(crate) fn var_u64(store: &SessionVarStore<MariaDbDialect>, key: &str) -> u64 {
  u64::try_from(var_int(store, key)).unwrap_or(0)
}

/// Reads one small unsigned variable, defaulting to zero when it is unset.
pub(crate) fn var_u8(store: &SessionVarStore<MariaDbDialect>, key: &str) -> u8 {
  u8::try_from(var_int(store, key)).unwrap_or(0)
}

/// Reads one unsigned 32-bit variable, defaulting to zero when it is unset.
pub(crate) fn var_u32(store: &SessionVarStore<MariaDbDialect>, key: &str) -> u32 {
  u32::try_from(var_int(store, key)).unwrap_or(0)
}

/// Reads one text variable, defaulting to the empty string when it is unset.
pub(crate) fn var_str<'a>(store: &'a SessionVarStore<MariaDbDialect>, key: &str) -> &'a str {
  store.get_str(key).unwrap_or("")
}

/// Renders one typed value in its MariaDB textual spelling.
pub(crate) fn value_text(value: &VarValue) -> String {
  match value {
    VarValue::Bool(flag) => on_off(*flag),
    VarValue::Int(int) => int.to_string(),
    VarValue::Float(float) => float.to_string(),
    VarValue::Text(text) => text.clone(),
    VarValue::TextList(item_li) => item_li.join(","),
    VarValue::SqlMode(mode) => mode.to_text(),
    VarValue::Txn(setting) => isolation_text(setting.isolation),
  }
}

/// `ON` / `OFF` spelling of one boolean value.
pub(crate) fn on_off(flag: bool) -> String {
  String::from(if flag { "ON" } else { "OFF" })
}

/// Canonical wire spelling of one isolation level.
pub(crate) fn isolation_text(isolation: TxnIsolation) -> String {
  match isolation {
    TxnIsolation::ReadCommitted => String::from("READ-COMMITTED"),
    TxnIsolation::RepeatableRead | TxnIsolation::Default => String::from("REPEATABLE-READ"),
    TxnIsolation::Serializable => String::from("SERIALIZABLE"),
  }
}

/// Parses one isolation level name.
pub(crate) fn parse_isolation(raw: &str) -> Option<TxnIsolation> {
  match raw.trim().to_ascii_uppercase().as_str() {
    "READ UNCOMMITTED" | "READ-UNCOMMITTED" => Some(TxnIsolation::ReadCommitted),
    "READ COMMITTED" | "READ-COMMITTED" => Some(TxnIsolation::ReadCommitted),
    "REPEATABLE READ" | "REPEATABLE-READ" => Some(TxnIsolation::RepeatableRead),
    "SERIALIZABLE" => Some(TxnIsolation::Serializable),
    _ => None,
  }
}

/// Compact overlay code of one isolation level.
pub(crate) const fn isolation_code(isolation: TxnIsolation) -> u8 {
  match isolation {
    TxnIsolation::ReadCommitted => 2,
    TxnIsolation::RepeatableRead | TxnIsolation::Default => 3,
    TxnIsolation::Serializable => 4,
  }
}

/// Decodes one compact overlay isolation code.
pub(crate) const fn isolation_from(code: u8) -> TxnIsolation {
  match code {
    2 => TxnIsolation::ReadCommitted,
    4 => TxnIsolation::Serializable,
    _ => TxnIsolation::RepeatableRead,
  }
}

/// Maps one character-set name onto its index.
pub(crate) fn charset_index(raw: &str) -> Option<u8> {
  let canonical = canonical_charset(raw);
  CHARSET_SPEC_LI
    .iter()
    .position(|charset| charset.name.eq_ignore_ascii_case(canonical))
    .and_then(|index| u8::try_from(index).ok())
}

/// Maps one collation name onto its index.
pub(crate) fn collation_index(raw: &str) -> Option<u8> {
  let canonical = canonical_collation(raw);
  COLLATION_SPEC_LI
    .iter()
    .position(|collation| collation.name.eq_ignore_ascii_case(canonical))
    .and_then(|index| u8::try_from(index).ok())
}

/// Maps one time-zone name onto its index.
pub(crate) fn time_zone_index(raw: &str) -> Option<u8> {
  TIME_ZONE_LI
    .iter()
    .position(|zone| zone.eq_ignore_ascii_case(raw))
    .and_then(|index| u8::try_from(index).ok())
}

/// Character-set name of one checked index.
pub(crate) fn charset_text(index: u8) -> String {
  match CHARSET_SPEC_LI.get(usize::from(index)) {
    Some(spec) => String::from(spec.name),
    None => String::from(CHARSET_DEFAULT),
  }
}

/// Collation name of one checked index.
pub(crate) fn collation_text(index: u8) -> String {
  match COLLATION_SPEC_LI.get(usize::from(index)) {
    Some(spec) => String::from(spec.name),
    None => String::from(COLLATION_DEFAULT),
  }
}

/// Time-zone name of one checked index.
pub(crate) fn time_zone_text(index: u8) -> String {
  match TIME_ZONE_LI.get(usize::from(index)).copied() {
    Some(name) => String::from(name),
    None => String::from("SYSTEM"),
  }
}

/// Normalizes a system variable reference to its bare lowercase name.
pub(crate) fn normalize_system_name(raw: &str) -> Option<String> {
  let text = raw.trim();
  if text.starts_with('@') && !text.starts_with("@@") {
    return None;
  }
  let mut text = text.trim_start_matches('@');
  for prefix in ["session.", "global.", "local."] {
    if let Some(rest) = strip_prefix_ascii(text, prefix) {
      text = rest;
      break;
    }
  }
  let text = text.trim_matches(|ch| ch == '`' || ch == '"');
  (!text.is_empty()).then(|| text.to_ascii_lowercase())
}

/// Case-insensitive ASCII prefix strip.
fn strip_prefix_ascii<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
  let head = text.get(..prefix.len())?;
  head
    .eq_ignore_ascii_case(prefix)
    .then_some(&text[prefix.len()..])
}
