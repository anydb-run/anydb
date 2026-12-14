//! Statement splitting and comment removal for a MariaDB client script.
//!
//! The scanner honours `DELIMITER` directives, keeps byte offsets stable by
//! replacing removed comments with spaces, and inlines the body of MySQL and
//! MariaDB versioned comments such as `/*!40101 SET NAMES utf8 */`.
//!
//! Versioned comments are executed only when their declared version is not
//! newer than the server: `/*M!NNNNN ... */` compares against MariaDB 13.2.1
//! (`130201`), while `/*!NNNNN ... */` compares against the MySQL
//! compatibility version (`50799`), so MySQL 8 only comments such as
//! `/*!80011 ... */` are treated as ordinary comments.

use anydb_sql_ir::{Error as IrError, Result as IrResult};

use crate::ParseOpt;

/// MariaDB version number used by `/*M!...*/` comments.
const MARIADB_NUM_VERSION: u32 = 130_201;

/// Highest MySQL compatibility version whose `/*!...*/` body MariaDB executes.
const MYSQL_COMPAT_NUM_VERSION: u32 = 50_799;

/// One executable statement together with its byte offset in the script.
pub(crate) struct Chunk {
  /// Comment-free statement text; the byte length equals the source span.
  pub(crate) text: String,
  /// Byte offset of the source span.
  pub(crate) offset: usize,
}

/// Header of a versioned block comment.
struct VersionTag {
  /// First byte of the executable body, after the version digits.
  body: usize,
  /// Declared version, or `None` when the comment carries no digits.
  version: Option<u32>,
  /// Highest version this front end executes.
  limit: u32,
}

/// Splits a script into executable statements.
pub(crate) fn split(sql: &str, opt: &ParseOpt) -> IrResult<Vec<Chunk>> {
  let byte_li = sql.as_bytes();
  let len = byte_li.len();
  let mut chunk_li = Vec::new();
  let mut delim = b";".to_vec();
  let mut chunk_start = 0;
  let mut i = 0;
  let mut line_head = true;
  let mut stmt_head = true;
  while i < len {
    if line_head
      && stmt_head
      && let Some((next, new_delim)) = delimiter_directive(sql, i)
    {
      delim = new_delim;
      chunk_start = next;
      i = next;
      line_head = true;
      continue;
    }
    let byte = byte_li[i];
    match byte {
      b'\'' => {
        i = scan_quote(byte_li, i, b'\'', opt.backslash_escape)?;
        line_head = false;
        stmt_head = false;
      }
      b'"' => {
        let backslash = !opt.ansi_quote && opt.backslash_escape;
        i = scan_quote(byte_li, i, b'"', backslash)?;
        line_head = false;
        stmt_head = false;
      }
      b'`' => {
        i = scan_quote(byte_li, i, b'`', false)?;
        line_head = false;
        stmt_head = false;
      }
      b'#' => {
        let (next, newline) = skip_line(byte_li, i);
        i = next;
        line_head = newline;
      }
      b'-' if is_dash_comment(byte_li, i) => {
        let (next, newline) = skip_line(byte_li, i);
        i = next;
        line_head = newline;
      }
      b'/' if byte_li.get(i + 1) == Some(&b'*') => {
        let end = block_end(byte_li, i, opt)?;
        line_head = line_head || byte_li[i..end].contains(&b'\n');
        i = end;
      }
      _ if byte_li[i..].starts_with(&delim) => {
        push_chunk(&mut chunk_li, sql, chunk_start, i, opt)?;
        i += delim.len();
        chunk_start = i;
        line_head = false;
        stmt_head = true;
      }
      _ => {
        if byte == b'\n' {
          line_head = true;
        } else if !byte.is_ascii_whitespace() {
          line_head = false;
          stmt_head = false;
        }
        i += 1;
      }
    }
  }
  push_chunk(&mut chunk_li, sql, chunk_start, len, opt)?;
  Ok(chunk_li)
}

/// Appends the statement spanning `start..end` when it has executable text.
fn push_chunk(
  chunk_li: &mut Vec<Chunk>,
  sql: &str,
  start: usize,
  end: usize,
  opt: &ParseOpt,
) -> IrResult<()> {
  let raw = &sql[start..end];
  let text = clean(raw, opt)?;
  if text.trim().is_empty() {
    return Ok(());
  }
  chunk_li.push(Chunk {
    text,
    offset: start,
  });
  Ok(())
}

/// Recognises `DELIMITER <token>` at the start of a line.
fn delimiter_directive(sql: &str, start: usize) -> Option<(usize, Vec<u8>)> {
  let rest = sql.get(start..)?;
  let head = rest.get(..9)?;
  if !head.eq_ignore_ascii_case("DELIMITER") {
    return None;
  }
  let after = rest.as_bytes().get(9).copied()?;
  if !after.is_ascii_whitespace() {
    return None;
  }
  let mut i = start + 9;
  let byte_li = sql.as_bytes();
  while byte_li.get(i).is_some_and(u8::is_ascii_whitespace) && byte_li[i] != b'\n' {
    i += 1;
  }
  let token_start = i;
  while byte_li
    .get(i)
    .is_some_and(|byte| !byte.is_ascii_whitespace())
  {
    i += 1;
  }
  let delim = &byte_li[token_start..i];
  if delim.is_empty() {
    return None;
  }
  let next = if byte_li.get(i) == Some(&b'\n') {
    i + 1
  } else {
    i
  };
  Some((next, delim.to_vec()))
}

/// Returns `true` when `--` starts a line comment at `start`.
fn is_dash_comment(byte_li: &[u8], start: usize) -> bool {
  if byte_li.get(start + 1) != Some(&b'-') {
    return false;
  }
  match byte_li.get(start + 2) {
    None => true,
    Some(byte) => byte.is_ascii_whitespace(),
  }
}

/// Skips a line comment and returns the index after its newline.
fn skip_line(byte_li: &[u8], start: usize) -> (usize, bool) {
  let mut i = start;
  while i < byte_li.len() {
    if byte_li[i] == b'\n' {
      return (i + 1, true);
    }
    i += 1;
  }
  (i, false)
}

/// Returns the index after the `*/` that closes a block comment.
///
/// Ordinary comments end at the first `*/`. A versioned comment is scanned
/// like SQL, so a `*/` inside a quoted token or a nested comment does not
/// terminate it early.
fn block_end(byte_li: &[u8], start: usize, opt: &ParseOpt) -> IrResult<usize> {
  if version_tag(byte_li, start).is_none() {
    return plain_block_end(byte_li, start);
  }
  let mut i = start + 2;
  let mut depth = 1u32;
  while i < byte_li.len() {
    let byte = byte_li[i];
    match byte {
      b'\'' => {
        i = quoted_end(byte_li, i, b'\'', opt.backslash_escape)
          .ok_or_else(|| syntax_err(start, "unterminated block comment"))?;
      }
      b'"' => {
        let backslash = !opt.ansi_quote && opt.backslash_escape;
        i = quoted_end(byte_li, i, b'"', backslash)
          .ok_or_else(|| syntax_err(start, "unterminated block comment"))?;
      }
      b'`' => {
        i = quoted_end(byte_li, i, b'`', false)
          .ok_or_else(|| syntax_err(start, "unterminated block comment"))?;
      }
      b'/' if byte_li.get(i + 1) == Some(&b'*') => {
        depth += 1;
        i += 2;
      }
      b'*' if byte_li.get(i + 1) == Some(&b'/') => {
        depth -= 1;
        i += 2;
        if depth == 0 {
          return Ok(i);
        }
      }
      _ => i += 1,
    }
  }
  syntax(start, "unterminated block comment")
}

/// Returns the index after the first `*/` of an ordinary block comment.
fn plain_block_end(byte_li: &[u8], start: usize) -> IrResult<usize> {
  let mut i = start + 2;
  while i + 1 < byte_li.len() {
    if byte_li[i] == b'*' && byte_li[i + 1] == b'/' {
      return Ok(i + 2);
    }
    i += 1;
  }
  syntax(start, "unterminated block comment")
}

/// Scans a quoted token and returns the index after its closing quote.
fn scan_quote(byte_li: &[u8], start: usize, quote: u8, backslash: bool) -> IrResult<usize> {
  quoted_end(byte_li, start, quote, backslash)
    .ok_or_else(|| syntax_err(start, "unterminated quoted token"))
}

/// Returns the end of a quoted token, or `None` when it is unterminated.
fn quoted_end(byte_li: &[u8], start: usize, quote: u8, backslash: bool) -> Option<usize> {
  let mut i = start + 1;
  while i < byte_li.len() {
    let byte = byte_li[i];
    if backslash && byte == b'\\' {
      i += 2;
      continue;
    }
    if byte == quote {
      if byte_li.get(i + 1) == Some(&quote) {
        i += 2;
        continue;
      }
      return Some(i + 1);
    }
    i += 1;
  }
  None
}

/// Removes comments while preserving the byte length of the source span.
fn clean(raw: &str, opt: &ParseOpt) -> IrResult<String> {
  let byte_li = raw.as_bytes();
  let len = byte_li.len();
  let mut out = String::with_capacity(len);
  let mut i = 0;
  while i < len {
    match byte_li[i] {
      b'\'' => {
        let end = quote_end(byte_li, i, b'\'', opt.backslash_escape);
        out.push_str(&raw[i..end]);
        i = end;
      }
      b'"' => {
        let backslash = !opt.ansi_quote && opt.backslash_escape;
        let end = quote_end(byte_li, i, b'"', backslash);
        out.push_str(&raw[i..end]);
        i = end;
      }
      b'`' => {
        let end = quote_end(byte_li, i, b'`', false);
        out.push_str(&raw[i..end]);
        i = end;
      }
      b'#' => {
        let (next, _) = skip_line(byte_li, i);
        blank(&mut out, &raw[i..next]);
        i = next;
      }
      b'-' if is_dash_comment(byte_li, i) => {
        let (next, _) = skip_line(byte_li, i);
        blank(&mut out, &raw[i..next]);
        i = next;
      }
      b'/' if byte_li.get(i + 1) == Some(&b'*') => {
        let end = block_end(byte_li, i, opt)?;
        if let Some(inner) = versioned_body_start(byte_li, i) {
          blank(&mut out, &raw[i..inner]);
          let body_end = end.saturating_sub(2);
          out.push_str(&raw[inner..body_end]);
          blank(&mut out, &raw[body_end..end]);
        } else {
          blank(&mut out, &raw[i..end]);
        }
        i = end;
      }
      _ => {
        if let Some(ch) = raw[i..].chars().next() {
          out.push(ch);
          i += ch.len_utf8();
        } else {
          break;
        }
      }
    }
  }
  Ok(out)
}

/// Finds the end of a quoted token for comment removal, clamped to the end.
fn quote_end(byte_li: &[u8], start: usize, quote: u8, backslash: bool) -> usize {
  quoted_end(byte_li, start, quote, backslash).unwrap_or(byte_li.len())
}

/// Replaces comment bytes with spaces, keeping newlines so line offsets stay.
fn blank(out: &mut String, raw: &str) {
  for byte in raw.bytes() {
    if byte == b'\n' {
      out.push('\n');
    } else {
      out.push(' ');
    }
  }
}

/// Returns the first byte of the executable body of a versioned comment.
fn versioned_body_start(byte_li: &[u8], start: usize) -> Option<usize> {
  let tag = version_tag(byte_li, start)?;
  match tag.version {
    Some(version) if version > tag.limit => None,
    _ => Some(tag.body),
  }
}

/// Parses the header of a versioned comment and its version threshold.
fn version_tag(byte_li: &[u8], start: usize) -> Option<VersionTag> {
  let mut i = start + 2;
  let limit = if byte_li.get(i) == Some(&b'M') && byte_li.get(i + 1) == Some(&b'!') {
    i += 2;
    MARIADB_NUM_VERSION
  } else if byte_li.get(i) == Some(&b'!') {
    i += 1;
    MYSQL_COMPAT_NUM_VERSION
  } else {
    return None;
  };
  let digit_start = i;
  let mut version = 0u32;
  while i < byte_li.len() && byte_li[i].is_ascii_digit() {
    version = version
      .saturating_mul(10)
      .saturating_add(u32::from(byte_li[i] - b'0'));
    i += 1;
  }
  let version = if i == digit_start {
    None
  } else {
    Some(version)
  };
  Some(VersionTag {
    body: i,
    version,
    limit,
  })
}

/// Builds a syntax error value at `offset`.
fn syntax_err(offset: usize, message: &str) -> IrError {
  IrError::Syntax {
    offset,
    message: message.to_owned(),
  }
}

/// Builds a syntax error at `offset`.
fn syntax<T>(offset: usize, message: &str) -> IrResult<T> {
  Err(syntax_err(offset, message))
}
