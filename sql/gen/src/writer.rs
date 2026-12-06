//! Dialect-aware identifier quoting, literal quoting and `format_type`.
//!
//! A single [`SqlWriter`] owns the output buffer so a recursive deparse reuses
//! one allocation across the whole tree. Identifier quoting reads
//! [`SqlDialect::QUOTE_STYLE`], [`SqlDialect::UNQUOTED_FOLD`] and
//! [`SqlDialect::is_reserved_keyword`] at compile time; the common all-bare
//! path never allocates.

use core::{
  fmt::{self, Write},
  marker::PhantomData,
};

use anydb_sql_dialect::{CaseFold, LiteralEscape, QuoteStyle, SqlDialect};
use itoa::Buffer as ItoaBuffer;
use zmij::Buffer as ZmijBuffer;

/// Stack-formatted integer backed by `itoa`.
pub(crate) struct IntText<T: itoa::Integer>(pub T);

impl<T: itoa::Integer> fmt::Display for IntText<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let mut buffer = ItoaBuffer::new();
    formatter.write_str(buffer.format(self.0))
  }
}

/// Stack-formatted finite float backed by `zmij`.
///
/// An explicit precision keeps the fixed decimals of PostgreSQL's text
/// output; without one `zmij` writes the shortest round-trip form.
pub(crate) struct FloatText(pub f64);

impl fmt::Display for FloatText {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let value = finite(self.0);
    match formatter.precision() {
      Some(precision) => write!(formatter, "{value:.precision$}"),
      None => {
        let mut buffer = ZmijBuffer::new();
        formatter.write_str(buffer.format_finite(value))
      }
    }
  }
}

fn finite(value: f64) -> f64 {
  if value.is_finite() { value } else { 0.0 }
}

/// Growable SQL text buffer bound to one dialect.
pub struct SqlWriter<D: SqlDialect> {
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
  pub fn push_str(&mut self, text: &str) {
    self.out.push_str(text);
  }

  /// Appends one character.
  #[inline]
  pub fn push_char(&mut self, ch: char) {
    self.out.push(ch);
  }

  /// Appends an integer through `itoa`.
  #[inline]
  pub fn int<T: itoa::Integer>(&mut self, value: T) {
    let mut buffer = ItoaBuffer::new();
    self.out.push_str(buffer.format(value));
  }

  /// Appends a finite float through `zmij`.
  #[inline]
  pub fn float(&mut self, value: f64) {
    let mut buffer = ZmijBuffer::new();
    self.out.push_str(buffer.format_finite(finite(value)));
  }

  /// Appends a dialect-quoted identifier.
  #[inline]
  pub fn ident(&mut self, name: &str) {
    write_ident::<D>(&mut self.out, name);
  }

  /// Appends a quoted literal.
  #[inline]
  pub fn literal(&mut self, text: &str) {
    write_literal::<D>(&mut self.out, text);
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
  if name.is_empty() {
    return false;
  }
  let bare = match (D::QUOTE_STYLE, D::UNQUOTED_FOLD) {
    // PostgreSQL folds to lower case and accepts `_` as a leading character.
    (QuoteStyle::DoubleQuote, CaseFold::Lower) => {
      let raw = name.as_bytes();
      let first = raw[0];
      (first.is_ascii_lowercase() || first == b'_')
        && raw[1..].iter().all(|byte| is_lower_ident_byte(*byte))
    }
    // Oracle folds to upper case; a lower-case spelling would change identity,
    // and an unquoted identifier must start with a letter.
    (QuoteStyle::DoubleQuote, CaseFold::Upper) => {
      let raw = name.as_bytes();
      let first = raw[0];
      first.is_ascii_uppercase() && raw[1..].iter().all(|byte| is_upper_ident_byte(*byte))
    }
    (QuoteStyle::DoubleQuote, CaseFold::Preserve) => {
      let raw = name.as_bytes();
      let first = raw[0];
      (first.is_ascii_alphabetic() || first == b'_')
        && raw[1..].iter().all(|byte| is_mixed_ident_byte(*byte))
    }
    // MariaDB accepts mixed case, but a leading digit can be lexed as a
    // numeric, hex or bit literal.
    (QuoteStyle::Backtick, _) => {
      let raw = name.as_bytes();
      let first = raw[0];
      (first.is_ascii_alphabetic() || first == b'_')
        && raw[1..].iter().all(|byte| is_mixed_ident_byte(*byte))
    }
  };
  bare && !D::is_reserved_keyword(name)
}

const fn is_lower_ident_byte(byte: u8) -> bool {
  byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'$'
}

const fn is_upper_ident_byte(byte: u8) -> bool {
  byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'$'
}

const fn is_mixed_ident_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$'
}

/// Writes `name` as a dialect-quoted identifier, quoting only when required.
pub fn write_ident<D: SqlDialect>(out: &mut String, name: &str) {
  if is_bare_ident::<D>(name) {
    out.push_str(name);
    return;
  }
  let quote = quote_char::<D>();
  let quote_byte = quote as u8;
  out.push(quote);
  let raw = name.as_bytes();
  let mut start = 0usize;
  for (index, byte) in raw.iter().enumerate() {
    if *byte == quote_byte {
      out.push_str(&name[start..index]);
      out.push(quote);
      out.push(quote);
      start = index + 1;
    }
  }
  out.push_str(&name[start..]);
  out.push(quote);
}

/// Quotes `name` as a dialect identifier.
pub fn quote_ident<D: SqlDialect>(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 2);
  write_ident::<D>(&mut out, name);
  out
}

/// Writes `text` as a string literal using the dialect's escaping rules.
pub fn write_literal<D: SqlDialect>(out: &mut String, text: &str) {
  let escape_backslash = matches!(
    D::LITERAL_ESCAPE,
    LiteralEscape::Backslash | LiteralEscape::BackslashPrefixed
  );
  if D::LITERAL_ESCAPE == LiteralEscape::BackslashPrefixed && text.contains('\\') {
    out.push('E');
  }
  out.push('\'');
  let raw = text.as_bytes();
  let mut start = 0usize;
  for (index, byte) in raw.iter().enumerate() {
    match *byte {
      b'\'' => {
        out.push_str(&text[start..index]);
        out.push_str("''");
        start = index + 1;
      }
      b'\\' if escape_backslash => {
        out.push_str(&text[start..index]);
        out.push_str("\\\\");
        start = index + 1;
      }
      _ => {}
    }
  }
  out.push_str(&text[start..]);
  out.push('\'');
}

/// Quotes `text` as a string literal.
pub fn quote_literal<D: SqlDialect>(text: &str) -> String {
  let mut out = String::with_capacity(text.len() + 2);
  write_literal::<D>(&mut out, text);
  out
}
