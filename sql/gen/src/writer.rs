//! Identifier quoting, literal quoting and `format_type`.
//!
//! A single [`SqlWriter`] owns the output buffer so a recursive deparse reuses
//! one allocation across the whole tree. Identifier quoting is a byte DFA: the
//! common all-lower-case path never allocates.

use core::fmt::{self, Write};

use anydb_base::SqlType;
use anydb_parser::{KeywordCategory, lookup};

/// Growable SQL text buffer.
#[derive(Debug, Clone, Default)]
pub struct SqlWriter {
  /// Accumulated SQL text.
  pub out: String,
}

impl SqlWriter {
  /// Creates an empty writer.
  #[inline]
  pub const fn new() -> Self {
    Self { out: String::new() }
  }

  /// Creates a writer with room for `cap` bytes.
  #[inline]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      out: String::with_capacity(cap),
    }
  }

  /// Appends raw SQL text.
  #[inline]
  pub fn push(&mut self, text: &str) {
    self.out.push_str(text);
  }

  /// Appends raw SQL text; alias of [`SqlWriter::push`].
  #[inline]
  pub fn push_str(&mut self, text: &str) {
    self.out.push_str(text);
  }

  /// Appends one ASCII byte.
  #[inline]
  pub fn push_byte(&mut self, byte: u8) {
    self.out.push(char::from(byte));
  }

  /// Appends one character.
  #[inline]
  pub fn push_char(&mut self, ch: char) {
    self.out.push(ch);
  }

  /// Appends a quoted identifier.
  #[inline]
  pub fn ident(&mut self, name: &str) {
    write_ident(&mut self.out, name);
  }

  /// Appends a quoted literal.
  #[inline]
  pub fn literal(&mut self, text: &str) {
    write_literal(&mut self.out, text);
  }

  /// Appends `pg_catalog.` plus a quoted builtin name.
  #[inline]
  pub fn catalog_name(&mut self, name: &str) {
    self.push("pg_catalog.");
    write_ident(&mut self.out, name);
  }

  /// Consumes the writer and returns the SQL text.
  #[inline]
  pub fn finish(self) -> String {
    self.out
  }

  /// Borrows the accumulated SQL text.
  #[inline]
  pub fn as_str(&self) -> &str {
    &self.out
  }
}

impl Write for SqlWriter {
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.out.push_str(text);
    Ok(())
  }
}

/// Whether `name` may be written without double quotes.
fn is_bare_ident(name: &str) -> bool {
  let mut iter = name.bytes();
  let Some(first) = iter.next() else {
    return false;
  };
  if !(first.is_ascii_lowercase() || first == b'_') {
    return false;
  }
  if !iter
    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'$')
  {
    return false;
  }
  !matches_quoted_keyword(name)
}

/// Whether a keyword must be quoted when used as an identifier.
fn matches_quoted_keyword(name: &str) -> bool {
  match lookup(name) {
    Some((_, info)) => !matches!(info.category, KeywordCategory::Unreserved),
    None => false,
  }
}

/// Writes `name` as a PostgreSQL identifier, quoting only when required.
pub fn write_ident(out: &mut String, name: &str) {
  if is_bare_ident(name) {
    out.push_str(name);
    return;
  }
  out.push('"');
  for ch in name.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
}

/// Quotes `name` as a PostgreSQL identifier.
pub fn quote_ident(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 2);
  write_ident(&mut out, name);
  out
}

/// Writes `text` as a PostgreSQL string literal.
///
/// A backslash forces the `E'...'` form so the value survives
/// `standard_conforming_strings = on` unchanged.
pub fn write_literal(out: &mut String, text: &str) {
  if text.contains('\\') {
    out.push('E');
  }
  out.push('\'');
  for ch in text.chars() {
    match ch {
      '\'' => out.push_str("''"),
      '\\' => out.push_str("\\\\"),
      _ => out.push(ch),
    }
  }
  out.push('\'');
}

/// Quotes `text` as a PostgreSQL string literal.
pub fn quote_literal(text: &str) -> String {
  let mut out = String::with_capacity(text.len() + 2);
  write_literal(&mut out, text);
  out
}

/// PostgreSQL `format_type(oid, typmod)` spelling of `sql_type`.
pub fn format_type(sql_type: SqlType, typmod: i32) -> String {
  let mut out = String::new();
  write_format_type(&mut out, sql_type, typmod);
  out
}

/// Writes `format_type(oid, typmod)` into `out`.
pub fn write_format_type(out: &mut String, sql_type: SqlType, typmod: i32) {
  let base = match sql_type {
    SqlType::Bool => "boolean",
    SqlType::Char => "\"char\"",
    SqlType::Int2 => "smallint",
    SqlType::Int4 => "integer",
    SqlType::Int8 => "bigint",
    SqlType::Bpchar => "character",
    SqlType::Varchar => "character varying",
    SqlType::Float4 => "real",
    SqlType::Float8 => "double precision",
    SqlType::Timestamp => "timestamp without time zone",
    SqlType::TimestampTz => "timestamp with time zone",
    SqlType::Time => "time without time zone",
    SqlType::TimeTz => "time with time zone",
    SqlType::VarBit => "bit varying",
    SqlType::Int4Range => "int4range",
    other => other.name(),
  };
  out.push_str(base);
  write_typmod(out, sql_type, typmod);
}

/// Writes a type modifier in PostgreSQL's `format_type` notation.
fn write_typmod(out: &mut String, sql_type: SqlType, typmod: i32) {
  if typmod < 0 {
    return;
  }
  match sql_type {
    SqlType::Varchar | SqlType::Bpchar | SqlType::Bit | SqlType::VarBit => {
      let _ = write!(out, "({})", typmod.saturating_sub(4));
    }
    SqlType::Numeric => {
      let raw = typmod - 4;
      let precision = (raw >> 16) & 0xFFFF;
      let scale = raw & 0xFFFF;
      let _ = write!(out, "({precision},{scale})");
    }
    SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time | SqlType::TimeTz => {
      let _ = write!(out, "({typmod})");
    }
    _ => {}
  }
}
