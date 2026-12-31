//! Shared SQL helper utilities reused across embedded execution, DDL, DML, and Tier-2 modules.

use core::{
  future::{Future, poll_fn},
  mem::take,
  pin::Pin,
  task::{Context, Poll},
};

use anydb_base::now_ms;
use anydb_gen::quote_ident;
use anydb_pg_parser::parse;
use anydb_sql_dialect::PgDialect;
use ihash::HashMap;
use pg_sql_lex::{ErrorKind, Lexer, TokenKind};

/// Split one rendered `search_path` value into schema names.
pub(crate) fn search_path_li(value: &str) -> Vec<String> {
  let mut out = Vec::new();
  for part in split_top_level(value, ',') {
    let token = part.trim();
    if token.is_empty() {
      continue;
    }
    let inner = unquote(token);
    if inner.is_empty() {
      continue;
    }
    let quoted = inner.len() != token.len();
    let name = if !quoted {
      if inner == "$user" {
        String::from("$user")
      } else {
        inner.to_ascii_lowercase()
      }
    } else if token.starts_with('"') && inner.contains("\"\"") {
      inner.replace("\"\"", "\"")
    } else if token.starts_with('\'') && inner.contains("''") {
      inner.replace("''", "'")
    } else {
      inner.to_owned()
    };
    out.push(name);
  }
  out
}

/// Effective `search_path` of one session.
///
/// An unset GUC keeps the PostgreSQL default `"$user", public`; an explicitly
/// empty value resolves to an empty path instead of silently restoring the
/// default.
pub(crate) fn effective_search_path(guc: Option<&HashMap<String, String>>) -> Vec<String> {
  match guc.and_then(|map| map.get("search_path")) {
    None => vec![String::from("$user"), String::from("public")],
    Some(raw) => search_path_li(raw),
  }
}

/// Canonical rendering of one `search_path` value.
pub(crate) fn canonical_search_path(value: &str) -> String {
  search_path_li(value)
    .into_iter()
    .map(|name| {
      if name == "$user" {
        String::from("\"$user\"")
      } else {
        quote_ident::<PgDialect>(&name)
      }
    })
    .collect::<Vec<_>>()
    .join(", ")
}

/// Removes one matching outer pair of single or double quotes when present.
pub(crate) fn unquote(value: &str) -> &str {
  let raw = value.as_bytes();
  if raw.len() >= 2 {
    let first = raw[0];
    let last = raw[raw.len() - 1];
    if (first == b'\'' && last == b'\'') || (first == b'"' && last == b'"') {
      return &value[1..value.len() - 1];
    }
  }
  value
}

/// Parses a `$tag$` dollar-quote delimiter at the start of `s`, returning its byte length.
pub(crate) fn parse_dollar_tag(s: &str) -> Option<usize> {
  let byte_li = s.as_bytes();
  if byte_li.first() != Some(&b'$') {
    return None;
  }
  for (idx, b) in byte_li.iter().enumerate().skip(1) {
    if *b == b'$' {
      return Some(idx + 1);
    }
    if !(b.is_ascii_alphanumeric() || *b == b'_') {
      return None;
    }
  }
  None
}

/// Checks whether `text` begins with the sequence of ASCII keywords `kw_li`,
/// allowing arbitrary whitespace and SQL comments between tokens.
pub(crate) fn has_kw_prefix(text: &str, kw_li: &[&str]) -> bool {
  if kw_li.is_empty() {
    return true;
  }
  let mut lexer = Lexer::new(text);
  let mut last_end = 0usize;
  for kw in kw_li {
    let token = match lexer.next_token() {
      Ok(token) => token,
      Err(_) => {
        return false;
      }
    };
    let start = token.span.0 as usize;
    let end = token.span.1 as usize;
    let matched = match &token.kind {
      TokenKind::Keyword { .. } => text[start..end].eq_ignore_ascii_case(kw),
      TokenKind::Ident { quoted, .. } => !*quoted && text[start..end].eq_ignore_ascii_case(kw),
      _ => false,
    };
    if !matched {
      return false;
    }
    last_end = end;
  }
  text
    .as_bytes()
    .get(last_end)
    .is_none_or(|byte| byte.is_ascii_whitespace() || matches!(*byte, b'(' | b'$' | b';'))
}

/// Splits `text` on `sep` outside `'...'`, `E'...'` (with `\'`), `"..."`, `$tag$...$tag$`,
/// comments (`--`, `/* ... */`), parentheses `(...)`, and brackets `[...]`.
pub(crate) fn split_top_level(text: &str, sep: char) -> Vec<&str> {
  let mut out = Vec::new();
  let mut paren_depth = 0_u32;
  let mut bracket_depth = 0_u32;
  let mut start = 0usize;
  let mut lexer = Lexer::new(text);
  loop {
    let token = match lexer.next_token() {
      Ok(token) => token,
      Err(err) => {
        let pos = err.pos as usize;
        if err.kind == ErrorKind::Syntax && pos < text.len() {
          let ch_len = text[pos..].chars().next().map_or(1, char::len_utf8);
          lexer = Lexer::at(text, pos + ch_len);
          continue;
        }
        break;
      }
    };
    let token_start = token.span.0 as usize;
    let token_end = token.span.1 as usize;
    match token.kind {
      TokenKind::Eof => break,
      TokenKind::LParen => paren_depth = paren_depth.saturating_add(1),
      TokenKind::RParen => paren_depth = paren_depth.saturating_sub(1),
      TokenKind::LBracket => bracket_depth = bracket_depth.saturating_add(1),
      TokenKind::RBracket => bracket_depth = bracket_depth.saturating_sub(1),
      _ => {
        if paren_depth == 0
          && bracket_depth == 0
          && token_end == token_start + sep.len_utf8()
          && text[token_start..].starts_with(sep)
        {
          out.push(&text[start..token_start]);
          start = token_end;
        }
      }
    }
  }
  out.push(&text[start..]);
  out
}

/// Splits a multi-statement SQL string into trimmed non-empty statements.
pub(crate) fn split_sql_stmt_li(sql: &str) -> Vec<&str> {
  if let Ok(parsed) = parse(sql)
    && !parsed.stmt_li.is_empty()
  {
    let mut out: Vec<&str> = parsed
      .stmt_li
      .iter()
      .map(|id| parsed.stmt(*id).span().slice(sql).trim())
      .filter(|text| !text.is_empty())
      .collect();
    if out.is_empty() {
      out.push("");
    }
    return out;
  }
  let mut out: Vec<&str> = split_top_level(sql, ';')
    .into_iter()
    .map(str::trim)
    .filter(|text| !text.is_empty())
    .collect();
  if out.is_empty() {
    out.push("");
  }
  out
}

/// Current wall-clock timestamp in milliseconds since the Unix epoch.
pub(crate) fn unix_now_ms() -> u64 {
  now_ms()
}

/// Polls a bounded batch of fallible futures concurrently, preserving input order
/// and returning on the first error.
pub(crate) async fn join_wave<F, T, E>(fut_li: Vec<F>) -> Result<Vec<T>, E>
where
  F: Future<Output = Result<T, E>>,
{
  type PendingWave<F> = Vec<(usize, Pin<Box<F>>)>;
  let len = fut_li.len();
  let mut pending_li: PendingWave<F> = fut_li
    .into_iter()
    .enumerate()
    .map(|(idx, fut)| (idx, Box::pin(fut)))
    .collect();
  let mut out: Vec<Option<T>> = (0..len).map(|_| None).collect();
  poll_fn(|cx: &mut Context<'_>| {
    let mut idx = 0usize;
    while idx < pending_li.len() {
      let (slot_idx, fut) = &mut pending_li[idx];
      match fut.as_mut().poll(cx) {
        Poll::Ready(Ok(val)) => {
          out[*slot_idx] = Some(val);
          pending_li.swap_remove(idx);
        }
        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
        Poll::Pending => idx += 1,
      }
    }
    if pending_li.is_empty() {
      Poll::Ready(Ok(take(&mut out).into_iter().flatten().collect()))
    } else {
      Poll::Pending
    }
  })
  .await
}

/// Strips the PostgreSQL `pg_catalog.` qualifier before the engine-neutral
/// configuration lookup.
pub(crate) fn pg_config_name(raw: &str) -> &str {
  let name = raw.trim();
  match name.as_bytes().get(..11) {
    Some(prefix) if prefix.eq_ignore_ascii_case(b"pg_catalog.") => &name[11..],
    _ => name,
  }
}
