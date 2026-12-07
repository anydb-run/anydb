//! MariaDB session variables and their compact dehydration form.

use anydb_mariadb_proto::SERVER_VERSION;
use hipstr::LocalHipStr;

/// Character sets known to the session surface.
pub const CHARSET_LI: [&str; 5] = ["utf8mb4", "utf8mb3", "latin1", "ascii", "binary"];
/// Default character set index.
const CHARSET_DEFAULT: u8 = 0;
/// Collations and the character set each one belongs to.
pub const COLLATION_LI: [(&str, &str); 6] = [
  ("utf8mb4_general_ci", "utf8mb4"),
  ("utf8mb4_bin", "utf8mb4"),
  ("utf8mb4_unicode_ci", "utf8mb4"),
  ("latin1_swedish_ci", "latin1"),
  ("ascii_general_ci", "ascii"),
  ("binary", "binary"),
];
/// Default connection collation index.
const COLLATION_DEFAULT: u8 = 0;
/// Time zones known to the session surface.
pub const TIME_ZONE_LI: [&str; 4] = ["SYSTEM", "UTC", "+00:00", "Etc/UTC"];
/// `sql_mode` flags in display order.
pub const SQL_MODE_LI: [(&str, u16); 9] = [
  ("STRICT_TRANS_TABLES", 1 << 0),
  ("STRICT_ALL_TABLES", 1 << 1),
  ("NO_ZERO_IN_DATE", 1 << 2),
  ("NO_ZERO_DATE", 1 << 3),
  ("ERROR_FOR_DIVISION_BY_ZERO", 1 << 4),
  ("NO_ENGINE_SUBSTITUTION", 1 << 5),
  ("ANSI_QUOTES", 1 << 6),
  ("PIPES_AS_CONCAT", 1 << 7),
  ("ONLY_FULL_GROUP_BY", 1 << 8),
];
/// Default `sql_mode` bit mask.
const SQL_MODE_DEFAULT: u16 = (1 << 0) | (1 << 4) | (1 << 5);
/// Every session variable name reported by `SHOW VARIABLES`.
pub const VAR_NAME_LI: [&str; 24] = [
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
  "interactive_timeout",
  "wait_timeout",
  "net_write_timeout",
  "net_read_timeout",
  "sql_auto_is_null",
  "default_storage_engine",
];

/// Isolation level of the next transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationKind {
  /// `READ UNCOMMITTED`.
  ReadUncommitted,
  /// `READ COMMITTED`.
  ReadCommitted,
  /// `REPEATABLE READ`.
  #[default]
  RepeatableRead,
  /// `SERIALIZABLE`.
  Serializable,
}

impl IsolationKind {
  /// Wire spelling of one isolation level.
  #[must_use]
  pub const fn text(self) -> &'static str {
    match self {
      Self::ReadUncommitted => "READ-UNCOMMITTED",
      Self::ReadCommitted => "READ-COMMITTED",
      Self::RepeatableRead => "REPEATABLE-READ",
      Self::Serializable => "SERIALIZABLE",
    }
  }

  /// Parses one isolation level name.
  #[must_use]
  pub fn parse(raw: &str) -> Option<Self> {
    match raw.trim().to_ascii_uppercase().as_str() {
      "READ UNCOMMITTED" | "READ-UNCOMMITTED" => Some(Self::ReadUncommitted),
      "READ COMMITTED" | "READ-COMMITTED" => Some(Self::ReadCommitted),
      "REPEATABLE READ" | "REPEATABLE-READ" => Some(Self::RepeatableRead),
      "SERIALIZABLE" => Some(Self::Serializable),
      _ => None,
    }
  }
}

/// Session variables MariaDB clients can change at runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionVar {
  /// `max_execution_time`, in milliseconds; zero disables the limit.
  pub max_execution_time_ms: u64,
  /// `autocommit` mode.
  pub autocommit: bool,
  /// `sql_mode` bit mask.
  pub sql_mode: u16,
  /// Isolation level of the next transaction.
  pub isolation: IsolationKind,
  /// `time_zone` index into [`TIME_ZONE_LI`].
  pub time_zone: u8,
  /// `character_set_client` index into [`CHARSET_LI`].
  pub charset_client: u8,
  /// `character_set_connection` index into [`CHARSET_LI`].
  pub charset_connection: u8,
  /// `character_set_results` index into [`CHARSET_LI`].
  pub charset_results: u8,
  /// `collation_connection` index into [`COLLATION_LI`].
  pub collation_connection: u8,
  /// `collation_server` index into [`COLLATION_LI`].
  pub collation_server: u8,
  /// `interactive_timeout`, in seconds.
  pub interactive_timeout: u32,
  /// `wait_timeout`, in seconds.
  pub wait_timeout: u32,
  /// `net_write_timeout`, in seconds.
  pub net_write_timeout: u32,
  /// `net_read_timeout`, in seconds.
  pub net_read_timeout: u32,
  /// `max_allowed_packet`, in bytes.
  pub max_allowed_packet: u32,
  /// `sql_auto_is_null`.
  pub sql_auto_is_null: bool,
  /// `lower_case_table_names`.
  pub lower_case_table_names: u8,
  /// `init_connect`.
  pub init_connect: LocalHipStr<'static>,
}

impl Default for SessionVar {
  #[inline]
  fn default() -> Self {
    Self {
      max_execution_time_ms: 0,
      autocommit: true,
      sql_mode: SQL_MODE_DEFAULT,
      isolation: IsolationKind::default(),
      time_zone: 0,
      charset_client: CHARSET_DEFAULT,
      charset_connection: CHARSET_DEFAULT,
      charset_results: CHARSET_DEFAULT,
      collation_connection: COLLATION_DEFAULT,
      collation_server: COLLATION_DEFAULT,
      interactive_timeout: 28_800,
      wait_timeout: 28_800,
      net_write_timeout: 60,
      net_read_timeout: 30,
      max_allowed_packet: 16 * 1024 * 1024,
      sql_auto_is_null: false,
      lower_case_table_names: 0,
      init_connect: LocalHipStr::from(String::new()),
    }
  }
}

impl SessionVar {
  /// Textual value of one session variable.
  ///
  /// The name is normalized to its bare lowercase form first, so
  /// `@@SQL_MODE`, `@@GLOBAL.VERSION` and `@@SESSION.AUTOCOMMIT` resolve to
  /// the same entries as their `SHOW` spellings.
  #[must_use]
  pub fn text(&self, name: &str) -> Option<String> {
    let name = normalize_name(name);
    let value = match name.as_str() {
      "version" => String::from(SERVER_VERSION),
      "version_comment" => String::from("AnyDB MariaDB-compatible server"),
      "sql_mode" => self.sql_mode_text(),
      "autocommit" => on_off(self.autocommit),
      "transaction_isolation" | "tx_isolation" => String::from(self.isolation.text()),
      "lower_case_table_names" => self.lower_case_table_names.to_string(),
      "max_allowed_packet" => self.max_allowed_packet.to_string(),
      "character_set_client" => charset_text(self.charset_client),
      "character_set_connection" => charset_text(self.charset_connection),
      "character_set_results" => charset_text(self.charset_results),
      "character_set_server" => charset_text(0),
      "collation_connection" => collation_text(self.collation_connection),
      "collation_server" => collation_text(self.collation_server),
      "time_zone" => time_zone_text(self.time_zone),
      "system_time_zone" => String::from("UTC"),
      "max_execution_time" => self.max_execution_time_ms.to_string(),
      "init_connect" => self.init_connect.as_str().to_owned(),
      "interactive_timeout" => self.interactive_timeout.to_string(),
      "wait_timeout" => self.wait_timeout.to_string(),
      "net_write_timeout" => self.net_write_timeout.to_string(),
      "net_read_timeout" => self.net_read_timeout.to_string(),
      "sql_auto_is_null" => u8::from(self.sql_auto_is_null).to_string(),
      "default_storage_engine" => String::from("InnoDB"),
      "license" => String::from("MulanPSL-2.0"),
      _ => return None,
    };
    Some(value)
  }

  /// Rendered `sql_mode` value.
  #[must_use]
  pub fn sql_mode_text(&self) -> String {
    let mut part_li = Vec::new();
    for (name, bit) in SQL_MODE_LI {
      if self.sql_mode & bit != 0 {
        part_li.push(name);
      }
    }
    part_li.join(",")
  }
}

/// `ON` / `OFF` spelling of one boolean variable.
fn on_off(flag: bool) -> String {
  String::from(if flag { "ON" } else { "OFF" })
}

/// Normalizes a variable reference to its bare lowercase name.
///
/// Leading `@` sigils, an optional `SESSION.` / `GLOBAL.` / `LOCAL.` scope and
/// backtick or double-quote wrapping are all stripped case-insensitively.
#[must_use]
fn normalize_name(raw: &str) -> String {
  let mut text = raw.trim().trim_start_matches('@');
  for prefix in ["session.", "global.", "local."] {
    if let Some(rest) = strip_prefix_ascii(text, prefix) {
      text = rest;
      break;
    }
  }
  text
    .trim_matches(|ch| ch == '`' || ch == '"')
    .to_ascii_lowercase()
}

/// Case-insensitive ASCII prefix strip.
fn strip_prefix_ascii<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
  let head = text.get(..prefix.len())?;
  head
    .eq_ignore_ascii_case(prefix)
    .then_some(&text[prefix.len()..])
}

/// Character-set name of one checked index.
fn charset_text(index: u8) -> String {
  CHARSET_LI
    .get(usize::from(index))
    .copied()
    .unwrap_or("utf8mb4")
    .to_owned()
}

/// Collation name of one checked index.
fn collation_text(index: u8) -> String {
  COLLATION_LI
    .get(usize::from(index))
    .map_or("utf8mb4_general_ci", |(name, _)| *name)
    .to_owned()
}

/// Time-zone name of one checked index.
fn time_zone_text(index: u8) -> String {
  TIME_ZONE_LI
    .get(usize::from(index))
    .copied()
    .unwrap_or("SYSTEM")
    .to_owned()
}

/// Compact overlay code of one isolation level.
pub(super) const fn isolation_code(isolation: IsolationKind) -> u8 {
  match isolation {
    IsolationKind::ReadUncommitted => 1,
    IsolationKind::ReadCommitted => 2,
    IsolationKind::RepeatableRead => 3,
    IsolationKind::Serializable => 4,
  }
}

/// Decodes one compact overlay isolation code.
pub(super) fn isolation_from(code: u8) -> IsolationKind {
  match code {
    1 => IsolationKind::ReadUncommitted,
    2 => IsolationKind::ReadCommitted,
    4 => IsolationKind::Serializable,
    _ => IsolationKind::RepeatableRead,
  }
}

/// Strips one layer of SQL quoting.
pub(super) fn unquote(raw: &str) -> &str {
  raw
    .trim()
    .trim_matches(|ch| ch == '\'' || ch == '"' || ch == '`')
}

/// Maps one character-set name onto its index.
pub(super) fn charset_index(raw: &str) -> Option<u8> {
  let name = unquote(raw);
  CHARSET_LI
    .iter()
    .position(|charset| charset.eq_ignore_ascii_case(name))
    .and_then(|index| u8::try_from(index).ok())
}

/// Maps one collation name onto its index.
pub(super) fn collation_index(raw: &str) -> Option<u8> {
  let name = unquote(raw);
  COLLATION_LI
    .iter()
    .position(|(collation, _)| collation.eq_ignore_ascii_case(name))
    .and_then(|index| u8::try_from(index).ok())
}

/// Parses a comma-separated `sql_mode` list into its bit mask.
pub(super) fn sql_mode_mask(raw: &str) -> u16 {
  let mut mask = 0;
  for part in raw.split(',') {
    let name = part.trim();
    if name.is_empty() {
      continue;
    }
    if name.eq_ignore_ascii_case("TRADITIONAL") {
      mask |= (1 << 0) | (1 << 2) | (1 << 3) | (1 << 4) | (1 << 5);
      continue;
    }
    if name.eq_ignore_ascii_case("ANSI") {
      mask |= (1 << 6) | (1 << 8);
      continue;
    }
    for (known, bit) in SQL_MODE_LI {
      if name.eq_ignore_ascii_case(known) {
        mask |= bit;
        break;
      }
    }
  }
  mask
}

/// Parses a boolean session value.
pub(super) fn parse_bool(raw: &str) -> Option<bool> {
  let text = raw.trim_matches(|ch| ch == '\'' || ch == '"');
  if text == "1" || text.eq_ignore_ascii_case("on") || text.eq_ignore_ascii_case("true") {
    return Some(true);
  }
  if text == "0" || text.eq_ignore_ascii_case("off") || text.eq_ignore_ascii_case("false") {
    return Some(false);
  }
  None
}
