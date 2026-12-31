//! Lexer diagnostics with PostgreSQL-style positions and SQLSTATE codes.

use core::result;

use thiserror::Error;

use crate::span::Span;

/// SQLSTATE for invalid escape sequences (`22025`).
pub const SQLSTATE_INVALID_ESCAPE_SEQUENCE: &str = "22025";
/// SQLSTATE for statements exceeding the complexity limit (`54001`).
pub const SQLSTATE_STATEMENT_TOO_COMPLEX: &str = "54001";
/// SQLSTATE for syntax errors (`42601`).
pub const SQLSTATE_SYNTAX_ERROR: &str = "42601";

/// Result alias carrying [`struct@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Broad diagnostic class, used to pick the SQLSTATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
  /// Input does not match the grammar.
  Syntax,
  /// A quote, comment or dollar delimiter is not closed.
  Unterminated,
  /// A numeric or positional-parameter literal is malformed.
  BadNumber,
  /// An escape sequence is malformed.
  BadEscape,
  /// A limit such as nesting depth or input length was exceeded.
  Limit,
}

/// One lexical or syntactic failure anchored at a byte offset.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{message} at line {line}, column {column}")]
pub struct Error {
  /// Diagnostic class.
  pub kind: ErrorKind,
  /// PostgreSQL-style primary message.
  pub message: String,
  /// One-based line number.
  pub line: u32,
  /// One-based character column on that line.
  pub column: u32,
  /// Zero-based byte offset into the source.
  pub pos: u32,
  /// One-based character offset from the start of the source.
  pub char_pos: u32,
}

impl Error {
  /// Builds an error from a byte offset, computing line and column.
  pub fn new(src: &str, pos: usize, kind: ErrorKind, message: String) -> Self {
    let clamped = pos.min(src.len());
    let (line, column, char_pos) = line_col(src, clamped);
    Self {
      kind,
      message,
      line,
      column,
      pos: clamped.min(u32::MAX as usize) as u32,
      char_pos,
    }
  }

  /// `syntax error at or near "..."`.
  pub fn syntax(src: &str, span: Span, near: &str) -> Self {
    let message = if near.is_empty() {
      "syntax error at end of input".to_owned()
    } else {
      format!("syntax error at or near \"{near}\"")
    };
    Self::new(src, span.0 as usize, ErrorKind::Syntax, message)
  }

  /// Rejects input beyond the `u32` span limit.
  pub fn too_large(src: &str) -> Self {
    Self::new(
      src,
      0,
      ErrorKind::Limit,
      "statement exceeds 4 GiB".to_owned(),
    )
  }

  /// Nesting depth guard tripped.
  pub fn depth(src: &str, pos: usize) -> Self {
    Self::new(
      src,
      pos,
      ErrorKind::Limit,
      "stack depth limit exceeded".to_owned(),
    )
  }

  /// The arena node or link budget was exceeded.
  pub fn budget(src: &str, pos: usize) -> Self {
    Self::new(
      src,
      pos,
      ErrorKind::Limit,
      "statement is too complex: parse budget exceeded".to_owned(),
    )
  }

  /// Builds a grammar-level rejection whose SQLSTATE is `42601`.
  pub fn semantic(src: &str, pos: usize, message: impl Into<String>) -> Self {
    Self::new(src, pos, ErrorKind::Syntax, message.into())
  }

  /// PostgreSQL SQLSTATE for this diagnostic.
  pub const fn sqlstate(&self) -> &'static str {
    match self.kind {
      ErrorKind::Limit => SQLSTATE_STATEMENT_TOO_COMPLEX,
      ErrorKind::BadEscape => SQLSTATE_INVALID_ESCAPE_SEQUENCE,
      _ => SQLSTATE_SYNTAX_ERROR,
    }
  }
}

/// One-based line, character column and absolute character offset of a byte
/// offset in a single pass, recognizing `\n`, `\r`, and `\r\n` line endings.
fn line_col(src: &str, pos: usize) -> (u32, u32, u32) {
  let prefix = &src[..pos];
  let mut line = 1_u32;
  let mut column = 1_u32;
  let mut char_pos = 1_u32;
  let mut iter = prefix.chars().peekable();
  while let Some(ch) = iter.next() {
    char_pos += 1;
    match ch {
      '\n' => {
        line += 1;
        column = 1;
      }
      '\r' => {
        line += 1;
        column = 1;
        if iter.peek() == Some(&'\n') {
          iter.next();
          char_pos += 1;
        }
      }
      _ => column += 1,
    }
  }
  (line, column, char_pos)
}
