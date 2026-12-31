//! Shared SQL quoting primitives used across protocol, plugin and generator layers.

/// Quotes `name` unconditionally with double quotes and doubles embedded quotes.
#[must_use]
pub fn quote_ident_always(name: &str) -> String {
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

/// Escapes `raw` as a single-quoted SQL literal using standard quote doubling.
#[must_use]
pub fn escape_sql_literal(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len() + 2);
  out.push('\'');
  for ch in raw.chars() {
    if ch == '\'' {
      out.push('\'');
    }
    out.push(ch);
  }
  out.push('\'');
  out
}

/// Unescapes the inner payload of a single-quoted PostgreSQL literal.
///
/// Standard string syntax escapes an embedded quote by doubling it, so each
/// `''` pair collapses to one `'`. The returned string owns its payload; when
/// there is no doubled quote the input is copied unchanged.
#[must_use]
pub fn unescape_sql_literal_inner(inner: &str) -> String {
  if !inner.contains("''") {
    return inner.to_owned();
  }
  inner.replace("''", "'")
}
