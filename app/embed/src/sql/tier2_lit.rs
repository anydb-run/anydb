//! Literal argument parsing and folding for direct SQL routine invocations.

use anydb_base::OwnedDatum;
use hipstr::LocalHipStr;

use super::util;

/// Splits the argument list of one `CALL` / `SELECT fn(...)` call.
pub(super) fn routine_arg_text_li(text: &str) -> Vec<&str> {
  let body = text.trim().trim_end_matches(';').trim();
  let Some(open) = body.find('(') else {
    return Vec::new();
  };
  let Some(close) = body.rfind(')') else {
    return Vec::new();
  };
  if close <= open {
    return Vec::new();
  }
  let inner = body[open + 1..close].trim();
  if inner.is_empty() {
    return Vec::new();
  }
  util::split_top_level(inner, ',')
    .into_iter()
    .map(str::trim)
    .filter(|arg| !arg.is_empty())
    .collect()
}

/// Whether an argument expression is a literal the parser can fold directly.
pub(super) fn looks_literal(arg: &str) -> bool {
  let text = arg.trim();
  text.eq_ignore_ascii_case("null")
    || text.eq_ignore_ascii_case("true")
    || text.eq_ignore_ascii_case("false")
    || quoted_literal_text(text).is_some()
    || is_numeric_literal(text)
}

/// Whether `text` is a numeric literal rather than a bare identifier.
///
/// `f64::from_str` accepts `nan`, `inf` and `infinity`, but PostgreSQL treats
/// those as column names unless they are quoted; only a leading digit, sign or
/// decimal point may start a numeric literal.
fn is_numeric_literal(text: &str) -> bool {
  let unsigned = text
    .strip_prefix('+')
    .or_else(|| text.strip_prefix('-'))
    .unwrap_or(text);
  let starts_numeric = unsigned
    .as_bytes()
    .first()
    .is_some_and(|byte| byte.is_ascii_digit())
    || (unsigned.starts_with('.') && unsigned.as_bytes().get(1).is_some_and(u8::is_ascii_digit));
  if !starts_numeric {
    return false;
  }
  let cleaned: String = text.chars().filter(|ch| *ch != '_').collect();
  cleaned.parse::<i64>().is_ok() || cleaned.parse::<f64>().is_ok()
}

/// Decodes `text` as exactly one single-quoted literal.
///
/// A doubled quote inside the body is an escaped quote. The closing delimiter
/// must be the very last byte, so compound expressions such as `'a' || 'b'`
/// and casts such as `'a'::text` are not treated as literals.
fn quoted_literal_text(text: &str) -> Option<LocalHipStr<'static>> {
  let byte_li = text.as_bytes();
  if byte_li.first() != Some(&b'\'') || byte_li.last() != Some(&b'\'') || byte_li.len() < 2 {
    return None;
  }
  let end = byte_li.len() - 1;
  let mut out = String::with_capacity(end.saturating_sub(1));
  let mut idx = 1;
  while idx < end {
    if byte_li[idx] == b'\'' {
      if byte_li.get(idx + 1) != Some(&b'\'') {
        return None;
      }
      out.push('\'');
      idx += 2;
      continue;
    }
    let ch = text.get(idx..)?.chars().next()?;
    out.push(ch);
    idx += ch.len_utf8();
  }
  (idx == end).then(|| LocalHipStr::from(out))
}

/// Materializes a list of literal argument expressions.
pub(super) fn literal_arg_li(arg_text_li: &[&str]) -> Option<Vec<OwnedDatum>> {
  arg_text_li
    .iter()
    .map(|arg| literal_text_datum(arg))
    .collect()
}

/// Evaluates one textual literal; anything else yields `None`.
fn literal_text_datum(raw: &str) -> Option<OwnedDatum> {
  let text = raw.trim();
  if text.eq_ignore_ascii_case("null") {
    return Some(OwnedDatum::Null);
  }
  if text.eq_ignore_ascii_case("true") {
    return Some(OwnedDatum::Bool(true));
  }
  if text.eq_ignore_ascii_case("false") {
    return Some(OwnedDatum::Bool(false));
  }
  if let Some(inner) = quoted_literal_text(text) {
    return Some(OwnedDatum::Text(inner));
  }
  if !is_numeric_literal(text) {
    return None;
  }
  let cleaned: String = text.chars().filter(|ch| *ch != '_').collect();
  cleaned
    .parse::<i64>()
    .map(OwnedDatum::Int8)
    .ok()
    .or_else(|| cleaned.parse::<f64>().ok().map(OwnedDatum::Float8))
}
