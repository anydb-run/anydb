//! Dialect-aware identifier quoting, literal quoting and `format_type`.
//!
//! A single [`SqlWriter`] owns the output buffer so a recursive deparse reuses
//! one allocation across the whole tree. Identifier quoting reads
//! [`SqlDialect::QUOTE_STYLE`] and [`SqlDialect::is_reserved_keyword`] at
//! compile time; the common all-bare path never allocates.

use core::{
  fmt::{self, Write},
  marker::PhantomData,
};

use anydb_sql_dialect::{PgDialect, QuoteStyle, SqlDialect};

/// Growable SQL text buffer bound to one dialect.
pub struct SqlWriter<D: SqlDialect = PgDialect> {
  /// Accumulated SQL text.
  pub out: String,
  dialect: PhantomData<D>,
}

impl<D: SqlDialect> Clone for SqlWriter<D> {
  fn clone(&self) -> Self {
    Self {
      out: self.out.clone(),
      dialect: PhantomData,
    }
  }
}

impl<D: SqlDialect> Default for SqlWriter<D> {
  fn default() -> Self {
    Self::new()
  }
}

impl<D: SqlDialect> fmt::Debug for SqlWriter<D> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("SqlWriter")
      .field("out", &self.out)
      .finish()
  }
}

impl<D: SqlDialect> SqlWriter<D> {
  /// Creates an empty writer.
  #[inline]
  pub const fn new() -> Self {
    Self {
      out: String::new(),
      dialect: PhantomData,
    }
  }

  /// Creates a writer with room for `cap` bytes.
  #[inline]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      out: String::with_capacity(cap),
      dialect: PhantomData,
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

  /// Appends a dialect-quoted identifier.
  #[inline]
  pub fn ident(&mut self, name: &str) {
    write_ident::<D>(&mut self.out, name);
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
    self.ident(name);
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

impl<D: SqlDialect> Write for SqlWriter<D> {
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.out.push_str(text);
    Ok(())
  }
}

/// Quote character of `D`.
#[inline]
const fn quote_char<D: SqlDialect>() -> char {
  match D::QUOTE_STYLE {
    QuoteStyle::DoubleQuote => '"',
    QuoteStyle::Backtick => '`',
  }
}

/// Whether `name` may be written without quoting in dialect `D`.
fn is_bare_ident<D: SqlDialect>(name: &str) -> bool {
  let bare = match D::QUOTE_STYLE {
    QuoteStyle::DoubleQuote => {
      let mut iter = name.bytes();
      let Some(first) = iter.next() else {
        return false;
      };
      (first.is_ascii_lowercase() || first == b'_')
        && iter.all(|byte| {
          byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'$'
        })
    }
    QuoteStyle::Backtick => {
      !name.is_empty()
        && !name.bytes().all(|byte| byte.is_ascii_digit())
        && name
          .bytes()
          .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$')
    }
  };
  bare && !D::is_reserved_keyword(name)
}

/// Writes `name` as a dialect-quoted identifier, quoting only when required.
pub fn write_ident<D: SqlDialect>(out: &mut String, name: &str) {
  if is_bare_ident::<D>(name) {
    out.push_str(name);
    return;
  }
  let quote = quote_char::<D>();
  out.push(quote);
  for ch in name.chars() {
    if ch == quote {
      out.push(quote);
    }
    out.push(ch);
  }
  out.push(quote);
}

/// Quotes `name` as a dialect identifier.
pub fn quote_ident<D: SqlDialect>(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 2);
  write_ident::<D>(&mut out, name);
  out
}

/// Writes `text` as a standard SQL string literal.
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

/// Quotes `text` as a standard SQL string literal.
pub fn quote_literal(text: &str) -> String {
  let mut out = String::with_capacity(text.len() + 2);
  write_literal(&mut out, text);
  out
}
