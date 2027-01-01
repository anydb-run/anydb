//! SQL generation helpers shared by the administrative commands.

use anydb_pg_proto::quote_ident;
use itoa::Buffer;

use crate::error::{Error, Result};

/// One org or database timeout cap in milliseconds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TimeoutSet {
  /// `statement_timeout`.
  pub statement_ms: Option<u64>,
  /// `lock_timeout`.
  pub lock_ms: Option<u64>,
  /// `transaction_timeout`.
  pub transaction_ms: Option<u64>,
  /// `idle_in_transaction_session_timeout`.
  pub idle_in_txn_ms: Option<u64>,
  /// `idle_session_timeout`.
  pub idle_session_ms: Option<u64>,
  /// `lock_ttl_cap`.
  pub lock_ttl_cap_ms: Option<u64>,
}

impl TimeoutSet {
  /// Whether every field is unset.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.statement_ms.is_none()
      && self.lock_ms.is_none()
      && self.transaction_ms.is_none()
      && self.idle_in_txn_ms.is_none()
      && self.idle_session_ms.is_none()
      && self.lock_ttl_cap_ms.is_none()
  }

  /// Applies the `.nt` fallback statement timeout when nothing else is set.
  pub fn with_default(&mut self, default_ms: Option<u64>) {
    if self.is_empty()
      && let Some(value) = default_ms
    {
      self.statement_ms = Some(value);
    }
  }

  /// Renders the `name = value` option list without parentheses.
  pub fn option_li(&self) -> Vec<String> {
    let mut option_li = Vec::with_capacity(6);
    if let Some(value) = self.statement_ms {
      option_li.push(option(STATEMENT, value));
    }
    if let Some(value) = self.lock_ms {
      option_li.push(option(LOCK, value));
    }
    if let Some(value) = self.transaction_ms {
      option_li.push(option(TRANSACTION, value));
    }
    if let Some(value) = self.idle_in_txn_ms {
      option_li.push(option(IDLE_IN_TRANSACTION, value));
    }
    if let Some(value) = self.idle_session_ms {
      option_li.push(option(IDLE_SESSION, value));
    }
    if let Some(value) = self.lock_ttl_cap_ms {
      option_li.push(option(LOCK_TTL_CAP, value));
    }
    option_li
  }
}

/// Option name of `statement_timeout`.
pub const STATEMENT: &str = "statement_timeout";
/// Option name of `lock_timeout`.
pub const LOCK: &str = "lock_timeout";
/// Option name of `transaction_timeout`.
pub const TRANSACTION: &str = "transaction_timeout";
/// Option name of `idle_in_transaction_session_timeout`.
pub const IDLE_IN_TRANSACTION: &str = "idle_in_transaction_session_timeout";
/// Option name of `idle_session_timeout`.
pub const IDLE_SESSION: &str = "idle_session_timeout";
/// Option name of `lock_ttl_cap`.
pub const LOCK_TTL_CAP: &str = "lock_ttl_cap";
/// Option name of `max_conn`.
pub const MAX_CONN: &str = "max_conn";
/// Option name of `require_tls`.
pub const REQUIRE_TLS: &str = "require_tls";

/// Result of one lexical scan over a SQL script.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SqlSplit {
  /// Complete statements, in script order.
  pub statement_li: Vec<String>,
  /// Whether the scanner ended outside every quote, comment and dollar body
  /// and the final statement was terminated by a top-level semicolon.
  pub complete: bool,
}

/// Splits a script on top-level semicolons.
pub fn split_statement(text: &str) -> Vec<String> {
  split_statement_state(text).statement_li
}

/// Splits a script and reports whether it forms a complete submission.
///
/// A single-pass state machine covers `'...'`, `E'...'` backslash escapes,
/// `"..."`, `--` line comments, nested `/* ... */` block comments and
/// `$tag$ ... $tag$` bodies, so a semicolon inside any of them never
/// terminates a statement.
pub fn split_statement_state(text: &str) -> SqlSplit {
  #[derive(Clone, Copy, PartialEq, Eq)]
  enum State {
    Neutral,
    Single,
    Escape,
    Double,
    LineComment,
    BlockComment(usize),
    Dollar,
  }
  let bytes = text.as_bytes();
  let mut out = Vec::new();
  let mut start = 0_usize;
  let mut index = 0_usize;
  let mut state = State::Neutral;
  let mut terminated = false;
  let mut dollar_delim: &[u8] = b"";
  while index < bytes.len() {
    let byte = bytes[index];
    let next = bytes.get(index + 1).copied();
    match state {
      State::Neutral => match byte {
        b'\'' => {
          state = if is_escape_prefix(bytes, index) {
            State::Escape
          } else {
            State::Single
          };
          index += 1;
        }
        b'"' => {
          state = State::Double;
          index += 1;
        }
        b'-' if next == Some(b'-') => {
          state = State::LineComment;
          index += 2;
        }
        b'/' if next == Some(b'*') => {
          state = State::BlockComment(1);
          index += 2;
        }
        b'$' => match dollar_delim_at(bytes, index) {
          Some(delim) => {
            dollar_delim = delim;
            state = State::Dollar;
            index += delim.len();
          }
          None => index += 1,
        },
        b';' => {
          let part = text[start..index].trim();
          if !part.is_empty() {
            out.push(String::from(part));
          }
          start = index + 1;
          terminated = true;
          index += 1;
        }
        byte if byte.is_ascii_whitespace() => index += 1,
        _ => {
          terminated = false;
          index += 1;
        }
      },
      State::Single => {
        if byte == b'\'' {
          if next == Some(b'\'') {
            index += 2;
          } else {
            state = State::Neutral;
            index += 1;
          }
        } else {
          index += 1;
        }
      }
      State::Escape => {
        if byte == b'\\' {
          index += 2;
        } else if byte == b'\'' {
          if next == Some(b'\'') {
            index += 2;
          } else {
            state = State::Neutral;
            index += 1;
          }
        } else {
          index += 1;
        }
      }
      State::Double => {
        if byte == b'"' {
          if next == Some(b'"') {
            index += 2;
          } else {
            state = State::Neutral;
            index += 1;
          }
        } else {
          index += 1;
        }
      }
      State::LineComment => {
        if byte == b'\n' {
          state = State::Neutral;
          if terminated {
            start = index + 1;
          }
        }
        index += 1;
      }
      State::BlockComment(depth) => {
        if byte == b'/' && next == Some(b'*') {
          state = State::BlockComment(depth + 1);
          index += 2;
        } else if byte == b'*' && next == Some(b'/') {
          state = if depth <= 1 {
            State::Neutral
          } else {
            State::BlockComment(depth - 1)
          };
          index += 2;
          if depth <= 1 && terminated {
            start = index;
          }
        } else {
          index += 1;
        }
      }
      State::Dollar => {
        if bytes[index..].starts_with(dollar_delim) {
          index += dollar_delim.len();
          state = State::Neutral;
        } else {
          index += 1;
        }
      }
    }
  }
  if terminated && state == State::LineComment {
    // A trailing line comment after a semicolon is not a new statement.
    start = text.len();
  }
  let tail = text[start..].trim();
  if !tail.is_empty() {
    out.push(String::from(tail));
  }
  SqlSplit {
    statement_li: out,
    complete: terminated && matches!(state, State::Neutral | State::LineComment),
  }
}

/// Whether the quote at `index` follows an `E`/`e` escape-string prefix.
fn is_escape_prefix(bytes: &[u8], index: usize) -> bool {
  if index == 0 || !matches!(bytes[index - 1], b'E' | b'e') {
    return false;
  }
  index == 1
    || !matches!(
      bytes[index - 2],
      b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' | b'$'
    )
}

/// Returns the `$tag$` delimiter starting at `index`, if any.
fn dollar_delim_at(bytes: &[u8], index: usize) -> Option<&[u8]> {
  let mut end = index + 1;
  if bytes.get(end) == Some(&b'$') {
    return Some(&bytes[index..=end]);
  }
  if !matches!(bytes.get(end), Some(b'a'..=b'z' | b'A'..=b'Z' | b'_')) {
    return None;
  }
  end += 1;
  while matches!(
    bytes.get(end),
    Some(b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_')
  ) {
    end += 1;
  }
  if bytes.get(end) == Some(&b'$') {
    Some(&bytes[index..=end])
  } else {
    None
  }
}

/// Quotes one SQL string literal.
pub fn quote_literal(value: &str) -> String {
  let mut out = String::with_capacity(value.len() + 2);
  out.push('\'');
  for ch in value.chars() {
    if ch == '\'' {
      out.push('\'');
    }
    out.push(ch);
  }
  out.push('\'');
  out
}

/// Quotes a possibly qualified relation name.
pub fn quote_qualified(name: &str) -> String {
  name
    .split('.')
    .map(quote_ident)
    .collect::<Vec<_>>()
    .join(".")
}

/// Builds `CREATE ORG`.
pub fn create_org(
  name: &str,
  timeout: &TimeoutSet,
  extra_li: &[String],
  if_not_exists: bool,
) -> String {
  let mut out = String::from("CREATE ORG ");
  if if_not_exists {
    out.push_str("IF NOT EXISTS ");
  }
  out.push_str(&quote_ident(name));
  let mut option_li = timeout.option_li();
  option_li.extend_from_slice(extra_li);
  if !option_li.is_empty() {
    out.push_str(" WITH (");
    out.push_str(&option_li.join(", "));
    out.push(')');
  }
  out
}

/// Builds `ALTER ORG ... SET (...)`.
pub fn alter_org_set(name: &str, option_li: &[String]) -> Result<String> {
  if option_li.is_empty() {
    return Err(Error::Invalid(String::from("org update has no options")));
  }
  Ok(format!(
    "ALTER ORG {} SET ({})",
    quote_ident(name),
    option_li.join(", ")
  ))
}

/// Builds `DROP ORG`.
pub fn drop_org(name: &str, cascade: bool) -> String {
  let mut out = format!("DROP ORG {}", quote_ident(name));
  if cascade {
    out.push_str(" CASCADE");
  }
  out
}

/// Builds `CREATE DATABASE`.
pub fn create_database(name: &str, timeout: &TimeoutSet, max_conn: Option<u64>) -> String {
  let mut out = format!("CREATE DATABASE {}", quote_ident(name));
  let mut option_li = timeout.option_li();
  if let Some(value) = max_conn {
    option_li.push(option(MAX_CONN, value));
  }
  if !option_li.is_empty() {
    out.push_str(" WITH (");
    out.push_str(&option_li.join(", "));
    out.push(')');
  }
  out
}

/// Builds one `ALTER DATABASE ... SET/RESET` statement per option.
pub fn alter_database(
  name: &str,
  set: &TimeoutSet,
  max_conn: Option<u64>,
  reset_li: &[String],
) -> Result<Vec<String>> {
  let ident = quote_ident(name);
  let option_li = set.option_li();
  let mut sql_li = Vec::with_capacity(option_li.len() + 1 + reset_li.len());
  for option_text in option_li {
    sql_li.push(format!("ALTER DATABASE {ident} SET {option_text}"));
  }
  if let Some(value) = max_conn {
    sql_li.push(format!("ALTER DATABASE {ident} SET {MAX_CONN} = {value}"));
  }
  for option_text in reset_li {
    sql_li.push(format!("ALTER DATABASE {ident} RESET {option_text}"));
  }
  if sql_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "database alter needs a set or reset option",
    )));
  }
  Ok(sql_li)
}

/// Attributes of one `CREATE ROLE`.
#[derive(Debug, Clone, Default)]
pub struct RoleOption<'a> {
  /// Whether `LOGIN` is granted.
  pub login: bool,
  /// Whether `SUPERUSER` is granted.
  pub superuser: bool,
  /// Whether `REPLICATION` is granted.
  pub replication: bool,
  /// Optional plaintext password.
  pub password: Option<&'a str>,
  /// Optional connection limit; `-1` inherits the upper layers.
  pub conn_limit: Option<i64>,
}

/// Builds `CREATE ROLE` followed by one `ALTER ROLE ... SET` per timeout.
pub fn create_role(name: &str, option: &RoleOption<'_>, timeout: &TimeoutSet) -> Vec<String> {
  let ident = quote_ident(name);
  let mut out = format!("CREATE ROLE {ident}");
  if option.login {
    out.push_str(" LOGIN");
  }
  if option.superuser {
    out.push_str(" SUPERUSER");
  }
  if option.replication {
    out.push_str(" REPLICATION");
  }
  if let Some(value) = option.conn_limit {
    out.push_str(" CONNECTION LIMIT ");
    push_i64(&mut out, value);
  }
  if let Some(password) = option.password {
    out.push_str(" PASSWORD ");
    out.push_str(&quote_literal(password));
  }
  let option_li = timeout.option_li();
  let mut sql_li = Vec::with_capacity(1 + option_li.len());
  sql_li.push(out);
  for option_text in option_li {
    sql_li.push(format!("ALTER ROLE {ident} SET {option_text}"));
  }
  sql_li
}

/// Builds one `ALTER ROLE ... SET/RESET/CONNECTION LIMIT` statement per option.
pub fn alter_role(
  name: &str,
  set: &TimeoutSet,
  conn_limit: Option<i64>,
  reset_li: &[String],
) -> Result<Vec<String>> {
  let ident = quote_ident(name);
  let option_li = set.option_li();
  let mut sql_li = Vec::with_capacity(option_li.len() + 2 + reset_li.len());
  for option_text in option_li {
    sql_li.push(format!("ALTER ROLE {ident} SET {option_text}"));
  }
  for option_text in reset_li {
    if option_text == MAX_CONN {
      sql_li.push(format!("ALTER ROLE {ident} CONNECTION LIMIT -1"));
    } else {
      sql_li.push(format!("ALTER ROLE {ident} RESET {option_text}"));
    }
  }
  if let Some(value) = conn_limit {
    let mut statement = format!("ALTER ROLE {ident} CONNECTION LIMIT ");
    push_i64(&mut statement, value);
    sql_li.push(statement);
  }
  if sql_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "role alter needs a set, reset or connection limit option",
    )));
  }
  Ok(sql_li)
}

/// Builds `DROP ROLE`.
pub fn drop_role(name: &str) -> String {
  format!("DROP ROLE {}", quote_ident(name))
}

/// Default token label used when `--label` is omitted.
pub const TOKEN_DEFAULT_LABEL: &str = "default";
/// Default engine mask matching the SQL function default (PostgreSQL bit).
pub const TOKEN_DEFAULT_ENGINE_MASK: u64 = 1;
/// Default capability mask matching the SQL function default.
pub const TOKEN_DEFAULT_CAP_MASK: u64 = 0;

/// Attributes of one `anydb.token_new` call.
#[derive(Debug, Clone, Default)]
pub struct TokenCreateOption<'a> {
  /// Human-readable token label.
  pub label: Option<&'a str>,
  /// Bound principal identifier.
  pub principal_id: Option<u64>,
  /// Engine scope bitmask.
  pub engine_mask: Option<u64>,
  /// Capability scope bitmask.
  pub cap_mask: Option<u64>,
  /// Optional resource scope identifier.
  pub resource_id: Option<u64>,
  /// Optional expiry timestamp in Unix milliseconds.
  pub expires_ms: Option<u64>,
}

/// Builds `SELECT anydb.token_new(...)` using the narrowest SQL overload.
pub fn token_new(option: &TokenCreateOption<'_>) -> String {
  let label = option.label.unwrap_or(TOKEN_DEFAULT_LABEL);
  let engine_mask = option.engine_mask.unwrap_or(TOKEN_DEFAULT_ENGINE_MASK);
  let cap_mask = option.cap_mask.unwrap_or(TOKEN_DEFAULT_CAP_MASK);
  let principal_id = option.principal_id.filter(|value| *value > 0);
  let resource_id = option.resource_id;
  let expires_ms = option.expires_ms;
  let arg_li: Vec<String> = if let Some(principal_id) = principal_id {
    vec![
      principal_id.to_string(),
      quote_literal(label),
      mask_i64_literal(engine_mask),
      mask_i64_literal(cap_mask),
      optional_u64(resource_id),
      optional_u64(expires_ms),
    ]
  } else if resource_id.is_some() || expires_ms.is_some() {
    vec![
      quote_literal(label),
      mask_i64_literal(engine_mask),
      mask_i64_literal(cap_mask),
      optional_u64(resource_id),
      optional_u64(expires_ms),
    ]
  } else if option.engine_mask.is_some() {
    vec![
      quote_literal(label),
      mask_i64_literal(engine_mask),
      mask_i64_literal(cap_mask),
    ]
  } else if option.cap_mask.is_some() {
    vec![quote_literal(label), mask_i64_literal(cap_mask)]
  } else if option.label.is_some() {
    vec![quote_literal(label)]
  } else {
    Vec::new()
  };
  format!("SELECT anydb.token_new({})", arg_li.join(", "))
}

/// Builds `SELECT anydb.token_ls(...)`.
pub fn token_ls(principal_id: Option<u64>) -> String {
  match principal_id.filter(|value| *value > 0) {
    Some(value) => format!("SELECT anydb.token_ls({value})"),
    None => String::from("SELECT anydb.token_ls()"),
  }
}

/// Builds `SELECT anydb.token_revoke(...)`.
pub fn token_revoke(credential_id: u64) -> String {
  format!("SELECT anydb.token_revoke({credential_id})")
}

fn optional_u64(value: Option<u64>) -> String {
  match value {
    Some(value) => value.to_string(),
    None => String::from("NULL"),
  }
}

/// Formats a 64-bit bitmask as a signed SQL `bigint` expression without losing bit 63.
///
/// Negative signed bit patterns (such as `CAP_TENANT_ADMIN = 1 << 63` or
/// `u64::MAX`) parenthesize the unary minus before `::bigint` because PG's `::`
/// binds tighter than `-`, preventing `-9223372036854775808::bigint` overflow.
fn mask_i64_literal(value: u64) -> String {
  let signed = value as i64;
  let mut out = String::new();
  if signed >= 0 {
    push_i64(&mut out, signed);
  } else {
    out.push('(');
    push_i64(&mut out, signed);
    out.push_str(")::bigint");
  }
  out
}

/// Maps one `--reset` value to an option name.
pub fn reset_option(value: &str) -> Result<String> {
  let name = match value {
    "statement" | "statement-timeout" => STATEMENT,
    "lock" | "lock-timeout" => LOCK,
    "transaction" | "transaction-timeout" => TRANSACTION,
    "idle-in-transaction" | "idle-in-transaction-timeout" => IDLE_IN_TRANSACTION,
    "idle-session" | "idle-session-timeout" => IDLE_SESSION,
    "lock-ttl-cap" => LOCK_TTL_CAP,
    "max-conn" => MAX_CONN,
    other => {
      return Err(Error::Invalid(format!("unknown timeout `{other}`")));
    }
  };
  Ok(String::from(name))
}

/// Resolves every `--reset` value, validating each before expanding `all`.
pub fn reset_option_li(value_li: &[String]) -> Result<Vec<String>> {
  let mut out = Vec::with_capacity(value_li.len());
  let mut expand_all = false;
  for value in value_li {
    if value == "all" {
      expand_all = true;
    } else {
      out.push(reset_option(value)?);
    }
  }
  if expand_all {
    return Ok(
      [
        STATEMENT,
        LOCK,
        TRANSACTION,
        IDLE_IN_TRANSACTION,
        IDLE_SESSION,
        LOCK_TTL_CAP,
        MAX_CONN,
      ]
      .into_iter()
      .map(String::from)
      .collect(),
    );
  }
  Ok(out)
}

fn option(name: &str, value: u64) -> String {
  let mut out = String::with_capacity(name.len() + 16);
  out.push_str(name);
  out.push_str(" = ");
  push_u64(&mut out, value);
  out
}

/// Appends an unsigned integer without allocating a temporary String.
fn push_u64(out: &mut String, value: u64) {
  let mut buf = Buffer::new();
  out.push_str(buf.format(value));
}

/// Appends a signed integer without allocating a temporary String.
fn push_i64(out: &mut String, value: i64) {
  let mut buf = Buffer::new();
  out.push_str(buf.format(value));
}
