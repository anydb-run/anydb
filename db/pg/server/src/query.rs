//! Simple-query splitting and prepared-statement bookkeeping.
//!
//! A `SimpleQuery` may carry several statements. The splitter walks the
//! `anydb_parser` lexer once, so semicolons inside quoted strings, dollar
//! quoted bodies, comments and escape strings never split a statement. Each
//! fragment keeps its byte offset so an engine diagnostic can report a position
//! relative to the original query text.

use anydb_base::Oid;
use anydb_parser::{Lexer, Tag, TokenKind};
use anydb_pg_err::PgDiag;
use hipstr::LocalHipStr;
use ihash::HashMap;

/// One top-level statement of a simple query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fragment<'a> {
  /// Statement text without surrounding whitespace.
  pub text: &'a str,
  /// Number of characters before the fragment in the original query.
  pub char_base: u32,
}

/// Splits `sql` on top-level semicolons.
///
/// # Errors
///
/// Returns the lexer diagnostic when a quote, dollar delimiter or comment is not
/// terminated, so the client sees PostgreSQL's `42601` instead of a truncated
/// batch.
pub fn split_simple<'a>(sql: &'a str) -> Result<Vec<Fragment<'a>>, Box<PgDiag>> {
  let mut lexer = Lexer::new(sql);
  let mut frag_li = Vec::new();
  let mut start = 0usize;
  // Comments and whitespace are trivia, so a fragment only exists when at
  // least one real token appeared between two semicolons.
  let mut has_token = false;
  loop {
    let token = lexer.next_token().map_err(|err| {
      Box::new(PgDiag::new(err.sqlstate(), err.message.clone()).with_position(err.char_pos.max(1)))
    })?;
    match token.tag() {
      Tag::Semicolon => {
        push_fragment(
          sql,
          start,
          token.span.start() as usize,
          has_token,
          &mut frag_li,
        );
        has_token = false;
        start = token.span.end() as usize;
      }
      Tag::Eof => {
        push_fragment(sql, start, sql.len(), has_token, &mut frag_li);
        break;
      }
      _ => has_token = true,
    }
  }
  Ok(frag_li)
}

/// Appends one non-empty fragment to the batch.
fn push_fragment<'a>(
  sql: &'a str,
  start: usize,
  end: usize,
  has_token: bool,
  out: &mut Vec<Fragment<'a>>,
) {
  if !has_token {
    return;
  }
  let raw = &sql[start..end];
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return;
  }
  let lead = raw.len() - raw.trim_start().len();
  let frag_start = start + lead;
  out.push(Fragment {
    text: trimmed,
    char_base: sql[..frag_start].chars().count() as u32,
  });
}

/// One prepared statement remembered by the wire front end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepEntry {
  /// Original SQL text.
  pub sql: String,
  /// Parameter type OIDs supplied by `Parse`.
  pub param_oid_li: Vec<Oid>,
}

/// Prepared statements of one session, keyed by the wire name.
pub type PrepTable = HashMap<LocalHipStr<'static>, PrepEntry>;

/// Shifts a diagnostic position so it points inside the full simple query.
#[must_use]
pub fn offset_diag(mut diag: PgDiag, char_base: u32) -> PgDiag {
  if let Some(position) = diag.position {
    diag.position = Some(position.saturating_add(char_base));
  }
  diag
}

/// Extracts the snapshot identifier of `SET TRANSACTION SNAPSHOT '<id>'`.
///
/// The engine executes the statement; the server recognizes it so the session
/// can associate the snapshot with the transaction boundary and reject a
/// statement outside a transaction block with PostgreSQL's `25001`.
#[must_use]
pub fn set_transaction_snapshot(sql: &str) -> Option<String> {
  let mut lexer = Lexer::new(sql);
  for expected in ["set", "transaction", "snapshot"] {
    let token = lexer.next_token().ok()?;
    let matched = match &token.kind {
      TokenKind::Keyword { text, .. } => text.eq_ignore_ascii_case(expected),
      TokenKind::Ident { name, .. } => name.as_str().eq_ignore_ascii_case(expected),
      _ => return None,
    };
    if !matched {
      return None;
    }
  }
  let token = lexer.next_token().ok()?;
  match token.kind {
    TokenKind::String { value, .. } => Some(value.as_str().to_owned()),
    _ => None,
  }
}
