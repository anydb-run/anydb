//! PostgreSQL SPI status code classification and C symbol shims.

use core::{
  ffi::{c_char, c_int},
  ptr::null,
};

use crate::ffi::ffi_guard;

/// PostgreSQL SPI status codes (`executor/spi.h`).
pub const SPI_OK_CONNECT: c_int = 1;
/// `SPI_finish` success.
pub const SPI_OK_FINISH: c_int = 2;
/// `SPI_execute` utility statement success.
pub const SPI_OK_UTILITY: c_int = 4;
/// `SPI_execute` SELECT success.
pub const SPI_OK_SELECT: c_int = 5;
/// `SPI_execute` INSERT success.
pub const SPI_OK_INSERT: c_int = 7;
/// `SPI_execute` DELETE success.
pub const SPI_OK_DELETE: c_int = 8;
/// `SPI_execute` UPDATE success.
pub const SPI_OK_UPDATE: c_int = 9;
/// `SPI_execute` INSERT ... RETURNING success.
pub const SPI_OK_INSERT_RETURNING: c_int = 11;
/// `SPI_execute` DELETE ... RETURNING success.
pub const SPI_OK_DELETE_RETURNING: c_int = 12;
/// `SPI_execute` UPDATE ... RETURNING success.
pub const SPI_OK_UPDATE_RETURNING: c_int = 13;
/// `SPI_execute` MERGE success.
pub const SPI_OK_MERGE: c_int = 18;
/// `SPI_execute` MERGE ... RETURNING success.
pub const SPI_OK_MERGE_RETURNING: c_int = 19;
/// Generic SPI connection failure.
pub const SPI_ERROR_CONNECT: c_int = -1;
/// SPI failure when no host is attached.
pub const SPI_ERROR_UNCONNECTED: c_int = -4;
/// Invalid SQL argument error.
pub const SPI_ERROR_ARGUMENT: c_int = -6;

/// Whether the statement carries an unquoted `RETURNING` keyword.
///
/// The scanner skips single-quoted literals, double-quoted identifiers, line
/// comments, and nested block comments so their contents never count.
fn sql_has_returning(sql: &str) -> bool {
  const NEEDLE: &[u8] = b"returning";
  let bytes = sql.as_bytes();
  let mut idx = 0;
  while idx < bytes.len() {
    match bytes[idx] {
      b'\'' => idx = skip_single_quoted(bytes, idx + 1),
      b'"' => idx = skip_double_quoted(bytes, idx + 1),
      b'-' if bytes.get(idx + 1) == Some(&b'-') => {
        idx = skip_line_comment(bytes, idx + 2);
      }
      b'/' if bytes.get(idx + 1) == Some(&b'*') => {
        idx = skip_block_comment(bytes, idx + 2);
      }
      byte if byte.eq_ignore_ascii_case(&b'r') => {
        let end = idx + NEEDLE.len();
        if end <= bytes.len()
          && bytes[idx..end].eq_ignore_ascii_case(NEEDLE)
          && sql_word_boundary(bytes, idx, end)
        {
          return true;
        }
        idx += 1;
      }
      _ => idx += 1,
    }
  }
  false
}

/// Skips a `'...'` literal, honoring `''` escapes.
fn skip_single_quoted(bytes: &[u8], mut idx: usize) -> usize {
  while idx < bytes.len() {
    if bytes[idx] == b'\'' {
      if bytes.get(idx + 1) == Some(&b'\'') {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  idx
}

/// Skips a `"..."` identifier, honoring `""` escapes.
fn skip_double_quoted(bytes: &[u8], mut idx: usize) -> usize {
  while idx < bytes.len() {
    if bytes[idx] == b'"' {
      if bytes.get(idx + 1) == Some(&b'"') {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  idx
}

/// Skips a `-- ...` line comment, stopping before the newline.
fn skip_line_comment(bytes: &[u8], mut idx: usize) -> usize {
  while idx < bytes.len() && bytes[idx] != b'\n' {
    idx += 1;
  }
  idx
}

/// Skips a `/* ... */` comment, including nested comments.
fn skip_block_comment(bytes: &[u8], mut idx: usize) -> usize {
  let mut depth = 1usize;
  while idx < bytes.len() {
    if bytes[idx] == b'/' && bytes.get(idx + 1) == Some(&b'*') {
      depth += 1;
      idx += 2;
    } else if bytes[idx] == b'*' && bytes.get(idx + 1) == Some(&b'/') {
      depth -= 1;
      idx += 2;
      if depth == 0 {
        return idx;
      }
    } else {
      idx += 1;
    }
  }
  idx
}

/// Skips leading whitespace, `--` line comments and nested `/* ... */` block comments.
fn skip_leading_trivia(bytes: &[u8], mut idx: usize) -> usize {
  loop {
    while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
      idx += 1;
    }
    if bytes.get(idx) == Some(&b'-') && bytes.get(idx + 1) == Some(&b'-') {
      idx = skip_line_comment(bytes, idx + 2);
      continue;
    }
    if bytes.get(idx) == Some(&b'/') && bytes.get(idx + 1) == Some(&b'*') {
      idx = skip_block_comment(bytes, idx + 2);
      continue;
    }
    return idx;
  }
}

/// Whether `keyword` at `start..end` is not part of a longer identifier.
fn sql_word_boundary(bytes: &[u8], start: usize, end: usize) -> bool {
  let left_ok = start == 0 || !sql_word_byte(bytes[start - 1]);
  let right_ok = end == bytes.len() || !sql_word_byte(bytes[end]);
  left_ok && right_ok
}

/// Whether `byte` may continue an unquoted SQL identifier.
fn sql_word_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_'
}

/// Classifies the statement result following PostgreSQL's `_SPI_execute_plan` return codes.
pub(crate) fn spi_status_code(sql: &str, row_cnt: usize, processed: u64) -> c_int {
  let has_row = row_cnt > 0;
  let has_returning = sql_has_returning(sql);
  // Zero-alloc verb prefix check: leading comments are skipped and only the leading token is
  // lowercased.
  let start = skip_leading_trivia(sql.as_bytes(), 0);
  let verb_src = sql.get(start..).unwrap_or_default();
  let verb_len = verb_src
    .find(|ch: char| ch.is_whitespace() || ch == '(')
    .unwrap_or(verb_src.len());
  let mut verb_buf = [0u8; 8];
  let verb = verb_src.get(..verb_len).unwrap_or_default();
  if verb.len() > verb_buf.len() {
    return SPI_OK_UTILITY;
  }
  let slot = &mut verb_buf[..verb.len()];
  for (dst, src) in slot.iter_mut().zip(verb.bytes()) {
    *dst = src.to_ascii_lowercase();
  }
  match &slot[..] {
    b"insert" if has_returning => SPI_OK_INSERT_RETURNING,
    b"insert" => SPI_OK_INSERT,
    b"update" if has_returning => SPI_OK_UPDATE_RETURNING,
    b"update" => SPI_OK_UPDATE,
    b"delete" if has_returning => SPI_OK_DELETE_RETURNING,
    b"delete" => SPI_OK_DELETE,
    b"merge" if has_returning => SPI_OK_MERGE_RETURNING,
    b"merge" => SPI_OK_MERGE,
    b"with" => {
      if processed > 0 {
        SPI_OK_SELECT
      } else {
        SPI_OK_UTILITY
      }
    }
    b"select" | b"values" | b"table" => SPI_OK_SELECT,
    _ if has_row => SPI_OK_SELECT,
    _ => SPI_OK_UTILITY,
  }
}

/// Exported PostgreSQL `SPI_result_code_string`.
///
/// # Safety
/// Safe read-only static string return.
#[unsafe(export_name = "SPI_result_code_string")]
pub unsafe extern "C" fn spi_result_code_string(res: c_int) -> *const c_char {
  ffi_guard(null(), || match res {
    SPI_OK_CONNECT => c"SPI_OK_CONNECT".as_ptr(),
    SPI_OK_FINISH => c"SPI_OK_FINISH".as_ptr(),
    SPI_OK_SELECT => c"SPI_OK_SELECT".as_ptr(),
    SPI_OK_UTILITY => c"SPI_OK_UTILITY".as_ptr(),
    SPI_OK_INSERT => c"SPI_OK_INSERT".as_ptr(),
    SPI_OK_DELETE => c"SPI_OK_DELETE".as_ptr(),
    SPI_OK_UPDATE => c"SPI_OK_UPDATE".as_ptr(),
    SPI_OK_INSERT_RETURNING => c"SPI_OK_INSERT_RETURNING".as_ptr(),
    SPI_OK_DELETE_RETURNING => c"SPI_OK_DELETE_RETURNING".as_ptr(),
    SPI_OK_UPDATE_RETURNING => c"SPI_OK_UPDATE_RETURNING".as_ptr(),
    SPI_OK_MERGE => c"SPI_OK_MERGE".as_ptr(),
    SPI_OK_MERGE_RETURNING => c"SPI_OK_MERGE_RETURNING".as_ptr(),
    SPI_ERROR_CONNECT => c"SPI_ERROR_CONNECT".as_ptr(),
    SPI_ERROR_UNCONNECTED => c"SPI_ERROR_UNCONNECTED".as_ptr(),
    SPI_ERROR_ARGUMENT => c"SPI_ERROR_ARGUMENT".as_ptr(),
    _ => c"SPI_ERROR".as_ptr(),
  })
}
