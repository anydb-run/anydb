//! SQL generation helpers shared by the administrative commands.

use itoa::Buffer;

use crate::{
  cfg::Target,
  error::{Error, Result},
};

/// One tenant or database timeout cap in milliseconds.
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

/// Splits a script on top-level semicolons.
///
/// Single- and double-quoted regions are skipped, including doubled quote
/// escapes, so a semicolon inside a literal never terminates a statement.
pub fn split_statement(text: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut start = 0;
  let mut in_single = false;
  let mut in_double = false;
  let mut char_iter = text.char_indices().peekable();
  while let Some((index, ch)) = char_iter.next() {
    match ch {
      '\'' if !in_double => {
        if in_single {
          if char_iter.peek().map(|(_, next)| *next) == Some('\'') {
            char_iter.next();
          } else {
            in_single = false;
          }
        } else {
          in_single = true;
        }
      }
      '"' if !in_single => {
        if in_double {
          if char_iter.peek().map(|(_, next)| *next) == Some('"') {
            char_iter.next();
          } else {
            in_double = false;
          }
        } else {
          in_double = true;
        }
      }
      ';' if !in_single && !in_double => {
        let part = text[start..index].trim();
        if !part.is_empty() {
          out.push(String::from(part));
        }
        start = index + 1;
      }
      _ => {}
    }
  }
  let tail = text[start..].trim();
  if !tail.is_empty() {
    out.push(String::from(tail));
  }
  out
}

/// Quotes one SQL identifier.
pub fn quote_ident(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 2);
  out.push('"');
  for ch in name.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
  out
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

/// Builds `CREATE TENANT`.
pub fn create_tenant(
  name: &str,
  timeout: &TimeoutSet,
  extra_li: &[String],
  if_not_exists: bool,
) -> String {
  let mut out = String::from("CREATE TENANT ");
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

/// Builds `ALTER TENANT ... SET (...)`.
pub fn alter_tenant_set(name: &str, option_li: &[String]) -> Result<String> {
  if option_li.is_empty() {
    return Err(Error::Invalid(String::from("tenant update has no options")));
  }
  Ok(format!(
    "ALTER TENANT {} SET ({})",
    quote_ident(name),
    option_li.join(", ")
  ))
}

/// Builds `DROP TENANT`.
pub fn drop_tenant(name: &str, cascade: bool) -> String {
  let mut out = format!("DROP TENANT {}", quote_ident(name));
  if cascade {
    out.push_str(" CASCADE");
  }
  out
}

/// Builds `SET anydb.tenant`.
pub fn use_tenant(name: &str) -> String {
  format!("SET anydb.tenant = {}", quote_literal(name))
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
  let mut sql_li = Vec::with_capacity(set.option_li().len() + 1 + reset_li.len());
  for option_text in set.option_li() {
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
    out.push_str(&i64_text(value));
  }
  if let Some(password) = option.password {
    out.push_str(" PASSWORD ");
    out.push_str(&quote_literal(password));
  }
  let mut sql_li = Vec::with_capacity(1 + timeout.option_li().len());
  sql_li.push(out);
  for option_text in timeout.option_li() {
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
  let mut sql_li = Vec::with_capacity(set.option_li().len() + 2 + reset_li.len());
  for option_text in set.option_li() {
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
    sql_li.push(format!(
      "ALTER ROLE {ident} CONNECTION LIMIT {}",
      i64_text(value)
    ));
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

/// Resolves every `--reset` value, expanding `all` to every timeout name.
pub fn reset_option_li(value_li: &[String]) -> Result<Vec<String>> {
  if value_li.iter().any(|value| value == "all") {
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
  value_li.iter().map(|value| reset_option(value)).collect()
}

/// Startup `options` value that carries a tenant hint.
pub fn tenant_option(target: &Target) -> Option<String> {
  target
    .tenant
    .as_ref()
    .map(|tenant| format!("-c tenant={tenant}"))
}

fn option(name: &str, value: u64) -> String {
  let mut out = String::with_capacity(name.len() + 16);
  out.push_str(name);
  out.push_str(" = ");
  out.push_str(&u64_text(value));
  out
}

/// Formats an unsigned integer without a temporary buffer borrow.
fn u64_text(value: u64) -> String {
  let mut buf = Buffer::new();
  String::from(buf.format(value))
}

/// Formats a signed integer without a temporary buffer borrow.
fn i64_text(value: i64) -> String {
  let mut buf = Buffer::new();
  String::from(buf.format(value))
}

#[cfg(test)]
mod test {
  use super::{
    TimeoutSet, alter_database, alter_role, create_tenant, quote_ident, quote_literal,
    tenant_option,
  };
  use crate::cfg::Target;

  #[test]
  fn quotes_identifier_and_literal() {
    assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
    assert_eq!(quote_literal("a'b"), "'a''b'");
  }

  #[test]
  fn renders_create_tenant_with_timeouts() {
    let timeout = TimeoutSet {
      statement_ms: Some(5_000),
      lock_ms: Some(1_000),
      ..TimeoutSet::default()
    };
    let sql = create_tenant("acme", &timeout, &[], true);
    assert_eq!(
      sql,
      "CREATE TENANT IF NOT EXISTS \"acme\" WITH (statement_timeout = 5000, lock_timeout = 1000)"
    );
  }

  #[test]
  fn splits_scripts_without_breaking_quoted_semicolons() {
    assert_eq!(
      super::split_statement("SELECT ';'; SELECT \";\"; SELECT 3"),
      vec![
        String::from("SELECT ';'"),
        String::from("SELECT \";\""),
        String::from("SELECT 3"),
      ]
    );
  }

  #[test]
  fn rejects_empty_alter() {
    assert!(alter_database("app", &TimeoutSet::default(), None, &[]).is_err());
  }

  #[test]
  fn database_alter_uses_one_assignment_per_statement() {
    let timeout = TimeoutSet {
      statement_ms: Some(5_000),
      ..TimeoutSet::default()
    };
    let sql_li = alter_database("app", &timeout, Some(2), &[String::from(super::LOCK)]).unwrap();
    assert_eq!(
      sql_li,
      vec![
        String::from("ALTER DATABASE \"app\" SET statement_timeout = 5000"),
        String::from("ALTER DATABASE \"app\" SET max_conn = 2"),
        String::from("ALTER DATABASE \"app\" RESET lock_timeout"),
      ]
    );
  }

  #[test]
  fn role_reset_of_connection_limit_uses_inherit_value() {
    let sql_li = alter_role(
      "alice",
      &TimeoutSet::default(),
      None,
      &[String::from(super::MAX_CONN)],
    )
    .unwrap();
    assert_eq!(
      sql_li,
      vec![String::from("ALTER ROLE \"alice\" CONNECTION LIMIT -1")]
    );
  }

  #[test]
  fn carries_tenant_option() {
    let target = Target {
      host: String::from("h"),
      port: 1,
      user: String::from("postgres"),
      tenant: Some(String::from("acme")),
      database: None,
    };
    assert_eq!(tenant_option(&target).unwrap(), "-c tenant=acme");
  }
}
