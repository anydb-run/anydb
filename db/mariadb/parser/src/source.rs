//! Statement splitting and comment removal for a MariaDB client script.
//!
//! The scanner honours `DELIMITER` directives, keeps byte offsets stable by
//! replacing removed comments with spaces, and inlines the body of MySQL and
//! MariaDB versioned comments such as `/*!40101 SET NAMES utf8 */`.

use anydb_sql_ir::{Error as IrError, Result as IrResult};

use crate::ParseOpt;

/// One executable statement together with its byte offset in the script.
pub(crate) struct Chunk {
  /// Comment-free statement text; the byte length equals the source span.
  pub(crate) text: String,
  /// Byte offset of the source span.
  pub(crate) offset: usize,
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
  while i < len {
    if line_head && let Some((next, new_delim)) = delimiter_directive(sql, i) {
      if !clean(&sql[chunk_start..i], opt).trim().is_empty() {
        return syntax(i, "DELIMITER must start a new statement");
      }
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
      }
      b'"' => {
        let backslash = !opt.ansi_quote && opt.backslash_escape;
        i = scan_quote(byte_li, i, b'"', backslash)?;
        line_head = false;
      }
      b'`' => {
        i = scan_quote(byte_li, i, b'`', false)?;
        line_head = false;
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
        let end = block_end(byte_li, i)?;
        line_head = line_head || byte_li[i..end].contains(&b'\n');
        i = end;
      }
      _ if byte_li[i..].starts_with(&delim) => {
        push_chunk(&mut chunk_li, sql, chunk_start, i, opt);
        i += delim.len();
        chunk_start = i;
        line_head = false;
      }
      _ => {
        if byte == b'\n' {
          line_head = true;
        } else if !byte.is_ascii_whitespace() {
          line_head = false;
        }
        i += 1;
      }
    }
  }
  push_chunk(&mut chunk_li, sql, chunk_start, len, opt);
  Ok(chunk_li)
}

/// Appends the statement spanning `start..end` when it has executable text.
fn push_chunk(chunk_li: &mut Vec<Chunk>, sql: &str, start: usize, end: usize, opt: &ParseOpt) {
  let raw = &sql[start..end];
  let text = clean(raw, opt);
  if text.trim().is_empty() {
    return;
  }
  chunk_li.push(Chunk {
    text,
    offset: start,
  });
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
fn block_end(byte_li: &[u8], start: usize) -> IrResult<usize> {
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
      return Ok(i + 1);
    }
    i += 1;
  }
  syntax(start, "unterminated quoted token")
}

/// Removes comments while preserving the byte length of the source span.
fn clean(raw: &str, opt: &ParseOpt) -> String {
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
        let end = block_end(byte_li, i).unwrap_or(len);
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
  out
}

/// Finds the end of a quoted token for comment removal, clamped to the end.
fn quote_end(byte_li: &[u8], start: usize, quote: u8, backslash: bool) -> usize {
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
      return i + 1;
    }
    i += 1;
  }
  byte_li.len()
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
  let mut i = start + 2;
  if byte_li.get(i) == Some(&b'M') && byte_li.get(i + 1) == Some(&b'!') {
    i += 2;
  } else if byte_li.get(i) == Some(&b'!') {
    i += 1;
  } else {
    return None;
  }
  while byte_li.get(i).is_some_and(u8::is_ascii_digit) {
    i += 1;
  }
  Some(i)
}

/// Builds a syntax error at `offset`.
fn syntax<T>(offset: usize, message: &str) -> IrResult<T> {
  Err(IrError::Syntax {
    offset,
    message: message.to_owned(),
  })
}
