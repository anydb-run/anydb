//! PostgreSQL SPI status code classification and C symbol shims.

use core::{
  ffi::{c_char, c_int},
  ptr::null,
};

use pg_sql_lex::{ErrorKind, Lexer, TokenKind, word};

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

/// Leading keyword plus `RETURNING` detection from one lexical pass.
struct SpiSqlScan<'a> {
  /// Leading statement verb text in its original case, without a trailing `(`.
  verb: &'a str,
  /// Whether a `RETURNING` keyword occurs outside literals and comments.
  has_returning: bool,
}

/// Scans `sql` once with the shared PostgreSQL lexer.
///
/// The lexer skips every literal form (`'...'`, `E'...'`, `$tag$...$tag$`,
/// `"..."`) and comment form, so their contents never count. Recoverable syntax
/// errors are stepped over one character to stay tolerant of partial input;
/// unterminated literals and comments end the scan.
fn scan_spi_sql(sql: &str) -> SpiSqlScan<'_> {
  let mut lexer = Lexer::new(sql);
  let mut verb_start = None;
  let mut has_returning = false;
  loop {
    let token = match lexer.next_token() {
      Ok(token) => token,
      Err(err) => {
        let pos = err.pos as usize;
        if err.kind == ErrorKind::Syntax {
          verb_start.get_or_insert(pos);
          if pos < sql.len() {
            let ch_len = sql[pos..].chars().next().map_or(1, char::len_utf8);
            lexer = Lexer::at(sql, pos + ch_len);
            continue;
          }
        }
        break;
      }
    };
    let start = token.span.start() as usize;
    match token.kind {
      TokenKind::Eof => break,
      TokenKind::Keyword { text, .. } => {
        verb_start.get_or_insert(start);
        if text == word::RETURNING {
          has_returning = true;
        }
      }
      _ => {
        verb_start.get_or_insert(start);
      }
    }
  }
  let start = verb_start.unwrap_or(sql.len());
  let verb_src = sql.get(start..).unwrap_or_default();
  let verb_len = verb_src
    .find(|ch: char| ch.is_whitespace() || ch == '(')
    .unwrap_or(verb_src.len());
  SpiSqlScan {
    verb: verb_src.get(..verb_len).unwrap_or_default(),
    has_returning,
  }
}

/// Classifies the statement result following PostgreSQL's `_SPI_execute_plan` return codes.
pub fn spi_status_code(sql: &str, row_cnt: usize, processed: u64) -> c_int {
  let has_row = row_cnt > 0;
  // One lexical pass yields both the leading verb and any real `RETURNING` keyword.
  let SpiSqlScan {
    verb,
    has_returning,
  } = scan_spi_sql(sql);
  let mut verb_buf = [0u8; 8];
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
