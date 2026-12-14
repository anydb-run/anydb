//! Shared zero-copy SQL lexical scanning.
//!
//! The Oracle SQL front end and the Oracle PL/SQL front end differ only in
//! their symbol sets, bind-parameter handling and dialect-specific literal
//! heads. This module owns the one scanning state machine both consume, so a
//! quote, comment or numeric-boundary fix lands in exactly one place. Dialects
//! keep their own keyword tables and map [`RawKind`] onto their token type.

use crate::{Error, Result};

/// Maximum accepted source length in bytes for one compilation unit.
pub const DEFAULT_MAX_INPUT_BYTES: usize = 1 << 20;

/// Maximum token count accepted for one compilation unit.
pub const DEFAULT_MAX_TOKEN_CNT: usize = 1 << 16;

/// Lexical class of one raw token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RawKind {
  /// Bare word: keyword or unquoted identifier.
  Word,
  /// Double-quoted identifier whose body still carries doubled quotes.
  Quoted,
  /// Single-quoted literal whose body still carries doubled quotes.
  Str,
  /// Alternative-quoted literal whose body is already literal text.
  AltStr,
  /// Numeric literal.
  Number,
  /// Punctuation or operator.
  Symbol,
  /// `:name` or `:1` host bind parameter; text excludes the colon.
  Param,
  /// End of the compilation unit.
  Eof,
}

/// One scanned token with its absolute byte span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawToken<'a> {
  /// Lexical class.
  pub kind: RawKind,
  /// Token text: source slice for words and numbers, delimited body of
  /// strings and quoted identifiers still carrying doubled quotes, symbol
  /// spelling for punctuation.
  pub text: &'a str,
  /// Byte offset of the first token byte.
  pub pos: usize,
  /// Byte offset one past the last token byte.
  pub end: usize,
}

/// Dialect knobs of the shared scanner.
#[derive(Debug, Clone, Copy)]
pub struct LexConfig {
  /// Maximum accepted input length.
  pub max_input_bytes: usize,
  /// Maximum accepted token count, excluding the final [`RawKind::Eof`].
  pub max_token_cnt: usize,
  /// Whether `:name` scans as one bind parameter.
  pub params: bool,
  /// Whether `q'...'` and `nq'...'` scan as alternative quotes.
  pub alternative_quotes: bool,
  /// Whether `n'...'` scans as one national string literal.
  pub national_strings: bool,
  /// Whether a `.` followed by another `.` stays out of a numeric literal.
  pub dot_dot_number_guard: bool,
  /// Multi-byte operators, matched longest first.
  pub multi_symbols: &'static [&'static str],
  /// Accepted single-byte punctuation.
  pub single_symbols: &'static [u8],
}

/// Oracle SQL symbols.
pub const ORACLE_SQL: LexConfig = LexConfig {
  max_input_bytes: DEFAULT_MAX_INPUT_BYTES,
  max_token_cnt: DEFAULT_MAX_TOKEN_CNT,
  params: true,
  alternative_quotes: true,
  national_strings: true,
  dot_dot_number_guard: false,
  multi_symbols: &["(+)", "||", "<=", ">=", "<>", "!=", ":"],
  single_symbols: b"(),.;+-*/%=<>&|^~!",
};

/// Oracle PL/SQL symbols.
pub const ORACLE_PLSQL: LexConfig = LexConfig {
  max_input_bytes: DEFAULT_MAX_INPUT_BYTES,
  max_token_cnt: DEFAULT_MAX_TOKEN_CNT,
  params: false,
  alternative_quotes: true,
  national_strings: false,
  dot_dot_number_guard: true,
  multi_symbols: &[":=", "..", "=>", "||", "<<", ">>", "<=", ">=", "<>", "!="],
  single_symbols: b"(),.;+-*/%=<>:",
};

/// Scans `src` into tokens terminated by [`RawKind::Eof`].
///
/// # Errors
///
/// Returns a syntax error for an oversized source or token stream, an
/// unterminated literal or comment, or an unexpected character.
pub fn tokenize<'a>(src: &'a str, config: &LexConfig) -> Result<Vec<RawToken<'a>>> {
  if src.len() > config.max_input_bytes {
    return syntax(0, "source exceeds the lexical input limit");
  }
  let byte_li = src.as_bytes();
  let len = byte_li.len();
  let number_scan = NumberScan {
    dot_dot_guard: config.dot_dot_number_guard,
    radix_prefix: false,
    type_suffix: true,
  };
  let mut token_li = Vec::new();
  let mut i = 0;
  while i < len {
    let byte = byte_li[i];
    if byte.is_ascii_whitespace() {
      i += 1;
      continue;
    }
    if byte == b'-' && byte_li.get(i + 1) == Some(&b'-') {
      i = line_end(byte_li, i);
      continue;
    }
    if byte == b'/' && byte_li.get(i + 1) == Some(&b'*') {
      i = block_end(byte_li, i)?;
      continue;
    }
    if config.alternative_quotes
      && let Some((kind, text, end)) = scan_prefixed_quote(src, i, config)?
    {
      push(
        &mut token_li,
        RawToken {
          kind,
          text,
          pos: i,
          end,
        },
        config,
      )?;
      i = end;
      continue;
    }
    if byte == b'\'' {
      let (text, end) = scan_delimited(src, i, b'\'', "unterminated string literal")?;
      push(
        &mut token_li,
        RawToken {
          kind: RawKind::Str,
          text,
          pos: i,
          end,
        },
        config,
      )?;
      i = end;
      continue;
    }
    if byte == b'"' {
      let (text, end) = scan_delimited(src, i, b'"', "unterminated quoted identifier")?;
      push(
        &mut token_li,
        RawToken {
          kind: RawKind::Quoted,
          text,
          pos: i,
          end,
        },
        config,
      )?;
      i = end;
      continue;
    }
    if config.params
      && byte == b':'
      && let Some(end) = param_end(src, i)
    {
      push(
        &mut token_li,
        RawToken {
          kind: RawKind::Param,
          text: &src[i + 1..end],
          pos: i,
          end,
        },
        config,
      )?;
      i = end;
      continue;
    }
    if byte.is_ascii_digit() || (byte == b'.' && starts_number(src, i)) {
      let end = number_end(src, i, number_scan);
      push(
        &mut token_li,
        RawToken {
          kind: RawKind::Number,
          text: &src[i..end],
          pos: i,
          end,
        },
        config,
      )?;
      i = end;
      continue;
    }
    if let Some(ch) = src[i..].chars().next()
      && is_word_start(ch)
    {
      let end = word_end(src, i);
      push(
        &mut token_li,
        RawToken {
          kind: RawKind::Word,
          text: &src[i..end],
          pos: i,
          end,
        },
        config,
      )?;
      i = end;
      continue;
    }
    let (symbol, size) = scan_symbol(src, i, config)?;
    push(
      &mut token_li,
      RawToken {
        kind: RawKind::Symbol,
        text: symbol,
        pos: i,
        end: i + size,
      },
      config,
    )?;
    i += size;
  }
  token_li.push(RawToken {
    kind: RawKind::Eof,
    text: "",
    pos: len,
    end: len,
  });
  Ok(token_li)
}

/// Appends one token, keeping room for the final end-of-input marker.
fn push<'a>(
  token_li: &mut Vec<RawToken<'a>>,
  token: RawToken<'a>,
  config: &LexConfig,
) -> Result<()> {
  if token_li.len().saturating_add(1) >= config.max_token_cnt {
    return syntax(token.pos, "token stream exceeds the parser limit");
  }
  token_li.push(token);
  Ok(())
}

/// Scans `n'...'`, `q'...'` and `nq'...'` literal heads.
type PrefixScan<'a> = (RawKind, &'a str, usize);

fn scan_prefixed_quote<'a>(
  src: &'a str,
  start: usize,
  config: &LexConfig,
) -> Result<Option<PrefixScan<'a>>> {
  let byte_li = src.as_bytes();
  let Some(&first) = byte_li.get(start) else {
    return Ok(None);
  };
  if first.eq_ignore_ascii_case(&b'n') {
    if config.national_strings && byte_li.get(start + 1) == Some(&b'\'') {
      let (text, end) = scan_delimited(src, start + 1, b'\'', "unterminated string literal")?;
      return Ok(Some((RawKind::Str, text, end)));
    }
    if (byte_li.get(start + 1) == Some(&b'q') || byte_li.get(start + 1) == Some(&b'Q'))
      && byte_li.get(start + 2) == Some(&b'\'')
    {
      let (text, end) = scan_alternative(src, start + 2)?;
      return Ok(Some((RawKind::AltStr, text, end)));
    }
    return Ok(None);
  }
  if (first.eq_ignore_ascii_case(&b'q')) && byte_li.get(start + 1) == Some(&b'\'') {
    let (text, end) = scan_alternative(src, start + 1)?;
    return Ok(Some((RawKind::AltStr, text, end)));
  }
  Ok(None)
}

/// Scans a delimited token whose delimiter doubles as its escape.
fn scan_delimited<'a>(
  src: &'a str,
  quote: usize,
  delimiter: u8,
  message: &'static str,
) -> Result<(&'a str, usize)> {
  let byte_li = src.as_bytes();
  let mut i = quote + 1;
  while i < byte_li.len() {
    if byte_li[i] == delimiter {
      if byte_li.get(i + 1) == Some(&delimiter) {
        i += 2;
        continue;
      }
      return Ok((&src[quote + 1..i], i + 1));
    }
    i += 1;
  }
  syntax(quote, message)
}

/// Scans a `q'...'` alternative-quoted literal.
fn scan_alternative(src: &str, quote: usize) -> Result<(&str, usize)> {
  let after_quote = &src[quote + 1..];
  let Some(open) = after_quote.chars().next() else {
    return syntax(quote, "unterminated alternative-quoted string");
  };
  let close = matching_delimiter(open);
  let content_start = quote + 1 + open.len_utf8();
  let body = &src[content_start..];
  let mut offset = 0;
  while offset < body.len() {
    let Some(ch) = body[offset..].chars().next() else {
      break;
    };
    let next = offset + ch.len_utf8();
    if ch == close && body.as_bytes().get(next) == Some(&b'\'') {
      return Ok((&body[..offset], content_start + next + 1));
    }
    offset = next;
  }
  syntax(quote, "unterminated alternative-quoted string")
}

/// Returns the delimiter that closes an alternative quote opener.
fn matching_delimiter(open: char) -> char {
  match open {
    '[' => ']',
    '(' => ')',
    '{' => '}',
    '<' => '>',
    other => other,
  }
}

/// Returns the end offset of a bind parameter, or `None` for a bare colon.
fn param_end(src: &str, start: usize) -> Option<usize> {
  let mut i = start + 1;
  let ch = src.get(i..)?.chars().next()?;
  if !is_word_part(ch) {
    return None;
  }
  while i < src.len() {
    let ch = src[i..].chars().next()?;
    if is_word_part(ch) {
      i += ch.len_utf8();
    } else {
      break;
    }
  }
  Some(i)
}

/// Dialect knobs for numeric literal scanning.
#[derive(Debug, Clone, Copy)]
pub struct NumberScan {
  /// Whether a `..` range operator ends the numeric literal early.
  pub dot_dot_guard: bool,
  /// Whether `0x` and `0b` prefixes introduce hexadecimal or binary integers.
  pub radix_prefix: bool,
  /// Whether a trailing `f`/`F`/`d`/`D` float suffix belongs to the literal.
  pub type_suffix: bool,
}

impl NumberScan {
  /// Oracle SQL numeric literals.
  pub const ORACLE: Self = Self {
    dot_dot_guard: false,
    radix_prefix: false,
    type_suffix: true,
  };

  /// Oracle PL/SQL numeric literals, which keep `..` out of a range bound.
  pub const ORACLE_PLSQL: Self = Self {
    dot_dot_guard: true,
    radix_prefix: false,
    type_suffix: true,
  };

  /// MariaDB numeric literals, which accept radix prefixes but no suffix.
  pub const MARIADB: Self = Self {
    dot_dot_guard: false,
    radix_prefix: true,
    type_suffix: false,
  };
}

/// Returns `true` when a numeric literal starts at `start`.
pub fn starts_number(src: &str, start: usize) -> bool {
  src
    .as_bytes()
    .get(start + 1)
    .is_some_and(u8::is_ascii_digit)
}

/// Returns the end offset of a numeric literal.
pub fn number_end(src: &str, start: usize, scan: NumberScan) -> usize {
  let byte_li = src.as_bytes();
  let mut i = start;
  if scan.radix_prefix && byte_li.get(i) == Some(&b'0') {
    match byte_li.get(i + 1) {
      Some(&b'x') | Some(&b'X') => {
        i += 2;
        while byte_li.get(i).is_some_and(u8::is_ascii_hexdigit) {
          i += 1;
        }
        return i;
      }
      Some(&b'b') | Some(&b'B') => {
        i += 2;
        while matches!(byte_li.get(i), Some(&b'0') | Some(&b'1')) {
          i += 1;
        }
        return i;
      }
      _ => {}
    }
  }
  while byte_li.get(i).is_some_and(u8::is_ascii_digit) {
    i += 1;
  }
  if byte_li.get(i) == Some(&b'.') && !(scan.dot_dot_guard && byte_li.get(i + 1) == Some(&b'.')) {
    i += 1;
    while byte_li.get(i).is_some_and(u8::is_ascii_digit) {
      i += 1;
    }
  }
  if matches!(byte_li.get(i), Some(&b'e') | Some(&b'E')) {
    let mut j = i + 1;
    if matches!(byte_li.get(j), Some(&b'+') | Some(&b'-')) {
      j += 1;
    }
    if byte_li.get(j).is_some_and(u8::is_ascii_digit) {
      while byte_li.get(j).is_some_and(u8::is_ascii_digit) {
        j += 1;
      }
      i = j;
    }
  }
  if scan.type_suffix
    && matches!(
      byte_li.get(i),
      Some(&b'f') | Some(&b'F') | Some(&b'd') | Some(&b'D')
    )
  {
    i += 1;
  }
  i
}

/// Returns the end offset of a bare word.
fn word_end(src: &str, start: usize) -> usize {
  let mut i = start;
  while i < src.len() {
    let Some(ch) = src[i..].chars().next() else {
      break;
    };
    if is_word_part(ch) {
      i += ch.len_utf8();
    } else {
      break;
    }
  }
  i
}

/// Identifier character classes of one SQL dialect.
#[derive(Debug, Clone, Copy)]
pub struct WordChars {
  /// Whether `#` may appear in an unquoted identifier.
  pub hash: bool,
}

impl WordChars {
  /// Oracle rules: `_`, `$` and `#` may start and continue a word.
  pub const ORACLE: Self = Self { hash: true };

  /// MariaDB rules where `#` starts a line comment instead of a word byte.
  pub const MARIADB: Self = Self { hash: false };

  /// Whether `ch` may start an unquoted identifier.
  #[inline]
  pub fn is_first(self, ch: char) -> bool {
    ch.is_alphabetic() || ch == '_' || ch == '$' || (self.hash && ch == '#')
  }

  /// Whether `ch` may continue an unquoted identifier.
  #[inline]
  pub fn is_part(self, ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_' || ch == '$' || (self.hash && ch == '#')
  }
}

/// Whether `ch` may start an unquoted identifier under Oracle rules.
#[inline]
pub fn is_word_start(ch: char) -> bool {
  WordChars::ORACLE.is_first(ch)
}

/// Whether `ch` may continue an unquoted identifier under Oracle rules.
#[inline]
pub fn is_word_part(ch: char) -> bool {
  WordChars::ORACLE.is_part(ch)
}

/// Returns the index after the next newline.
fn line_end(byte_li: &[u8], start: usize) -> usize {
  let mut i = start;
  while i < byte_li.len() {
    if byte_li[i] == b'\n' {
      return i + 1;
    }
    i += 1;
  }
  i
}

/// Returns the index after the `*/` that closes a block comment.
fn block_end(byte_li: &[u8], start: usize) -> Result<usize> {
  let mut i = start + 2;
  while i + 1 < byte_li.len() {
    if byte_li[i] == b'*' && byte_li[i + 1] == b'/' {
      return Ok(i + 2);
    }
    i += 1;
  }
  syntax(start, "unterminated block comment")
}

/// Returns one punctuation or operator symbol and its byte length.
fn scan_symbol<'a>(src: &'a str, start: usize, config: &LexConfig) -> Result<(&'a str, usize)> {
  let rest = &src[start..];
  let mut best = "";
  for symbol in config.multi_symbols {
    if symbol.len() > best.len() && rest.starts_with(symbol) {
      best = symbol;
    }
  }
  if !best.is_empty() {
    return Ok((best, best.len()));
  }
  let Some(byte) = rest.as_bytes().first().copied() else {
    return syntax(start, "unexpected end of input");
  };
  if !config.single_symbols.contains(&byte) {
    return syntax(start, "unexpected character");
  }
  Ok((&rest[..1], 1))
}

/// Backslash rule applied while decoding a quoted body.
#[derive(Debug, Clone, Copy)]
enum Escape {
  /// Keep the escaped character verbatim.
  Verbatim,
  /// Translate MariaDB C escapes and keep `\%`/`\_` intact.
  CString,
}

/// Decodes a quoted body whose delimiter doubles as its escape.
pub fn decode_doubled(raw: &str, quote: char, backslash: bool) -> String {
  decode_body(raw, quote, backslash, Escape::Verbatim)
}

/// Decodes a character string literal body delimited by `quote`.
///
/// A doubled delimiter decodes to one delimiter character. When `backslash`
/// is set, `\0`, `\b`, `\n`, `\r`, `\t`, `\Z` and other escaped characters
/// follow MariaDB rules; `\%` and `\_` keep their backslash for `LIKE`
/// patterns.
pub fn decode_string(raw: &str, quote: char, backslash: bool) -> String {
  decode_body(raw, quote, backslash, Escape::CString)
}

/// Decodes one quoted body with the selected backslash rule.
fn decode_body(raw: &str, quote: char, backslash: bool, escape: Escape) -> String {
  let mut out = String::with_capacity(raw.len());
  let mut char_li = raw.chars();
  while let Some(ch) = char_li.next() {
    if backslash
      && ch == '\\'
      && let Some(escaped) = char_li.next()
    {
      push_escape(&mut out, escaped, escape);
      continue;
    }
    if ch == quote && char_li.as_str().starts_with(quote) {
      out.push(quote);
      char_li.next();
    } else {
      out.push(ch);
    }
  }
  out
}

/// Appends one backslash-escaped character to `out`.
fn push_escape(out: &mut String, escaped: char, escape: Escape) {
  match escape {
    Escape::Verbatim => out.push(escaped),
    Escape::CString => match escaped {
      '0' => out.push('\0'),
      'b' => out.push('\u{8}'),
      'n' => out.push('\n'),
      'r' => out.push('\r'),
      't' => out.push('\t'),
      'Z' => out.push('\u{1a}'),
      '%' | '_' => {
        out.push('\\');
        out.push(escaped);
      }
      other => out.push(other),
    },
  }
}

/// Builds a syntax error at `offset`.
fn syntax<T>(offset: usize, message: &'static str) -> Result<T> {
  Err(Error::Syntax {
    offset,
    message: message.to_owned(),
  })
}

#[cfg(test)]
mod tests {
  use super::{
    NumberScan, WordChars, decode_doubled, decode_string, is_word_part, is_word_start, number_end,
    starts_number,
  };

  #[test]
  fn decode_string_applies_mariadb_escapes() {
    assert_eq!(decode_string(r"a\nb\tc", '\'', true), "a\nb\tc");
    assert_eq!(decode_string(r"\0\b\r\Z", '\'', true), "\0\u{8}\r\u{1a}");
    assert_eq!(decode_string(r"a\%b\_c", '\'', true), "a\\%b\\_c");
    assert_eq!(decode_string("it''s", '\'', true), "it's");
    assert_eq!(decode_string(r"a\nb", '\'', false), "a\\nb");
  }

  #[test]
  fn decode_doubled_keeps_the_oracle_backslash_rule() {
    assert_eq!(decode_doubled(r"a\'b", '\'', true), "a'b");
    assert_eq!(decode_doubled(r"a\nb", '\'', true), "anb");
    assert_eq!(decode_doubled("a\"\"b", '"', false), "a\"b");
  }

  #[test]
  fn number_scan_honours_dialect_knobs() {
    assert!(starts_number(".5", 0));
    assert!(!starts_number(".x", 0));
    assert_eq!(number_end("0x1F+1", 0, NumberScan::MARIADB), 4);
    assert_eq!(number_end("0b1010;", 0, NumberScan::MARIADB), 6);
    assert_eq!(number_end("1.5e2,", 0, NumberScan::MARIADB), 5);
    assert_eq!(number_end("1f", 0, NumberScan::ORACLE), 2);
    assert_eq!(number_end("1f", 0, NumberScan::MARIADB), 1);
    assert_eq!(number_end("1..2", 0, NumberScan::ORACLE_PLSQL), 1);
    assert_eq!(number_end("1..2", 0, NumberScan::ORACLE), 2);
  }

  #[test]
  fn mariadb_word_chars_exclude_hash() {
    assert!(WordChars::ORACLE.is_first('#'));
    assert!(WordChars::ORACLE.is_part('#'));
    assert!(!WordChars::MARIADB.is_first('#'));
    assert!(!WordChars::MARIADB.is_part('#'));
    assert!(WordChars::MARIADB.is_first('_'));
    assert!(WordChars::MARIADB.is_part('é'));
    assert!(is_word_start('$'));
    assert!(is_word_part('7'));
  }
}
