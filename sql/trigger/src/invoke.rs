//! Async path-based `anydb.invoke('/path')` trigger descriptor helpers.

use hipstr::LocalHipStr;

use crate::error::EngineError;

/// Canonical schema-qualified trigger function name for async worker invocation.
pub const ANYDB_INVOKE_FN: &str = "anydb.invoke";

/// Default retry limit stored with SQL-originated trigger outbox entries.
pub const DEFAULT_INVOKE_MAX_RETRY: u32 = 5;

/// Returns `true` when `name` refers to `anydb.invoke` (ASCII case-insensitive).
pub fn is_anydb_invoke_fn(name: &str) -> bool {
  name.eq_ignore_ascii_case(ANYDB_INVOKE_FN)
}

/// Returns `true` when `(schema, name)` refers to `anydb.invoke` (ASCII case-insensitive).
pub fn is_anydb_invoke_parts(schema: Option<&str>, name: &str) -> bool {
  schema.is_some_and(|s| s.eq_ignore_ascii_case("anydb")) && name.eq_ignore_ascii_case("invoke")
}

/// Parses and validates the single path literal passed to `anydb.invoke('/path')`.
pub fn parse_invoke_path(arg_li: &[LocalHipStr<'_>]) -> Result<String, EngineError> {
  if arg_li.len() != 1 {
    return Err(EngineError::InvalidInvokePath(
      "anydb.invoke() requires exactly one path string argument",
    ));
  }
  let raw = decode_sql_literal(arg_li[0].as_str())?;
  if !raw.starts_with('/') {
    return Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path must start with '/'",
    ));
  }
  if raw.len() <= 1 {
    return Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path must not be root '/' alone",
    ));
  }
  if raw.contains('\\') || raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
    return Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path contains illegal control or backslash character",
    ));
  }
  for seg in raw.split('/') {
    if seg == ".." || seg == "." {
      return Err(EngineError::InvalidInvokePath(
        "anydb.invoke() path must not contain '.' or '..' segments",
      ));
    }
  }
  Ok(raw)
}

fn decode_sql_literal(raw: &str) -> Result<String, EngineError> {
  let trimmed = raw.trim();
  let (escape_mode, body) = if let Some(rest) = trimmed.strip_prefix('\'') {
    let Some(inner) = rest.strip_suffix('\'') else {
      return Err(EngineError::InvalidInvokePath(
        "unterminated string literal in anydb.invoke()",
      ));
    };
    (false, inner)
  } else if let Some(rest) = trimmed
    .strip_prefix("E'")
    .or_else(|| trimmed.strip_prefix("e'"))
  {
    let Some(inner) = rest.strip_suffix('\'') else {
      return Err(EngineError::InvalidInvokePath(
        "unterminated escape string literal in anydb.invoke()",
      ));
    };
    (true, inner)
  } else {
    return Err(EngineError::InvalidInvokePath(
      "anydb.invoke() argument must be a single-quoted path literal",
    ));
  };
  let mut out = String::with_capacity(body.len());
  let mut chars = body.chars().peekable();
  while let Some(ch) = chars.next() {
    if escape_mode && ch == '\\' {
      let Some(next) = chars.next() else {
        return Err(EngineError::InvalidInvokePath(
          "dangling escape in anydb.invoke() path",
        ));
      };
      out.push(match next {
        'n' => '\n',
        't' => '\t',
        'r' => '\r',
        other => other,
      });
    } else if ch == '\'' && chars.peek() == Some(&'\'') {
      chars.next();
      out.push('\'');
    } else {
      out.push(ch);
    }
  }
  Ok(out)
}
