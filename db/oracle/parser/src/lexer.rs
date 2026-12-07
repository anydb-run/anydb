//! Oracle token scanner.
//!
//! The scanner reproduces the Oracle lexical forms the front end lowers:
//! uppercase-folded bare identifiers, `"quoted"` identifiers, single-quoted
//! literals, `q'[...]'`/`q'(...)'`/`q'{...}'`/`q'<...>'` and generic
//! `q'<delim>...<delim>'` alternative quotes, national `n'...'`/`nq'...'`
//! literals, `:bind` and `:1` parameters, numeric literals with binary
//! float/double suffixes, `--` line comments and `/* ... */` block comments
//! (optimizer hints included). Every failure carries the byte offset of the
//! offending token.

use anydb_sql_ir::{Error as IrError, Result as IrResult};

/// Maximum accepted script length in bytes.
pub(crate) const MAX_INPUT_BYTES: usize = 1 << 20;

/// Maximum token count accepted in one script.
pub(crate) const MAX_TOKEN_CNT: usize = 1 << 16;

/// Lexical class of one token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TokenKind {
  /// Bare word: keyword or unquoted identifier.
  Word,
  /// Double-quoted identifier whose case is preserved.
  Quoted,
  /// Single-quoted literal whose body still carries doubled quotes.
  Str,
  /// Alternative-quoted literal whose body is already literal.
  AltStr,
  /// Numeric literal, optionally suffixed with `f`/`d`.
  Number,
  /// Punctuation or operator.
  Symbol,
  /// `:name` or `:1` host bind parameter.
  Param,
  /// End of the script.
  Eof,
}

/// One scanned token with its absolute byte offset in the script.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Token<'a> {
  /// Lexical class.
  pub(crate) kind: TokenKind,
  /// Token text or decoded body.
  pub(crate) text: &'a str,
  /// Byte offset of the first token byte.
  pub(crate) pos: usize,
}

/// Form of a character string literal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QuoteForm {
  /// Ordinary `'...'` body that still carries doubled quotes.
  Plain,
  /// `q'...'` body already stripped of its delimiters.
  Alternative,
}

/// Scans `src` into tokens terminated by [`TokenKind::Eof`].
///
/// # Errors
///
/// Returns a syntax error for an oversized script, an oversized token stream,
/// an unterminated quoted form, an unterminated block comment or an unexpected
/// character.
pub(crate) fn tokenize(src: &str) -> IrResult<Vec<Token<'_>>> {
  if src.len() > MAX_INPUT_BYTES {
    return syntax(0, "script exceeds the parser input limit");
  }
  let byte_li = src.as_bytes();
  let len = byte_li.len();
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
    if let Some((form, prefix)) = string_form(src, i) {
      let quote = i + prefix;
      let (kind, text, end) = match form {
        QuoteForm::Plain => {
          let (text, end) = scan_plain(src, quote)?;
          (TokenKind::Str, text, end)
        }
        QuoteForm::Alternative => {
          let (text, end) = scan_alternative(src, quote)?;
          (TokenKind::AltStr, text, end)
        }
      };
      token_li.push(Token { kind, text, pos: i });
      i = end;
      continue;
    }
    if byte == b'\'' {
      let (text, end) = scan_plain(src, i)?;
      token_li.push(Token {
        kind: TokenKind::Str,
        text,
        pos: i,
      });
      i = end;
      continue;
    }
    if byte == b'"' {
      let (text, end) = scan_quoted(src, i)?;
      token_li.push(Token {
        kind: TokenKind::Quoted,
        text,
        pos: i,
      });
      i = end;
      continue;
    }
    if byte == b':'
      && let Some(end) = param_end(src, i)
    {
      token_li.push(Token {
        kind: TokenKind::Param,
        text: &src[i + 1..end],
        pos: i,
      });
      i = end;
      continue;
    }
    if byte.is_ascii_digit() || (byte == b'.' && starts_number(src, i)) {
      let end = number_end(src, i);
      token_li.push(Token {
        kind: TokenKind::Number,
        text: &src[i..end],
        pos: i,
      });
      i = end;
      continue;
    }
    if let Some(ch) = src[i..].chars().next()
      && is_word_start(ch)
    {
      let end = word_end(src, i);
      token_li.push(Token {
        kind: TokenKind::Word,
        text: &src[i..end],
        pos: i,
      });
      i = end;
      continue;
    }
    let (symbol, size) = scan_symbol(src, i)?;
    token_li.push(Token {
      kind: TokenKind::Symbol,
      text: symbol,
      pos: i,
    });
    i += size;
  }
  if token_li.len() > MAX_TOKEN_CNT {
    return syntax(len, "token stream exceeds the parser limit");
  }
  token_li.push(Token {
    kind: TokenKind::Eof,
    text: "",
    pos: len,
  });
  Ok(token_li)
}

/// Decodes a quoted identifier body, collapsing doubled quotes.
pub(crate) fn decode_quoted(raw: &str) -> String {
  decode_doubled(raw, '"')
}

/// Decodes an ordinary string literal body, collapsing doubled quotes.
pub(crate) fn decode_string(raw: &str) -> String {
  decode_doubled(raw, '\'')
}

/// Collapses a doubled delimiter into one character.
fn decode_doubled(raw: &str, quote: char) -> String {
  let mut out = String::with_capacity(raw.len());
  let mut char_li = raw.chars();
  while let Some(ch) = char_li.next() {
    if ch == quote && char_li.as_str().starts_with(quote) {
      out.push(quote);
      char_li.next();
    } else {
      out.push(ch);
    }
  }
  out
}

/// Recognises the `q'`, `n'` and `nq'` literal heads at `start`.
fn string_form(src: &str, start: usize) -> Option<(QuoteForm, usize)> {
  let byte_li = src.as_bytes();
  let first = *byte_li.get(start)?;
  let second = *byte_li.get(start + 1)?;
  if first.eq_ignore_ascii_case(&b'n') {
    if second.eq_ignore_ascii_case(&b'q') && byte_li.get(start + 2).copied() == Some(b'\'') {
      return Some((QuoteForm::Alternative, 2));
    }
    if second == b'\'' {
      return Some((QuoteForm::Plain, 1));
    }
    return None;
  }
  if first.eq_ignore_ascii_case(&b'q') && second == b'\'' {
    return Some((QuoteForm::Alternative, 1));
  }
  None
}

/// Scans an ordinary single-quoted literal and returns its raw body and end.
fn scan_plain(src: &str, quote: usize) -> IrResult<(&str, usize)> {
  scan_delimited(src, quote, b'\'', "unterminated string literal")
}

/// Scans a double-quoted identifier and returns its raw body and end.
fn scan_quoted(src: &str, quote: usize) -> IrResult<(&str, usize)> {
  scan_delimited(src, quote, b'"', "unterminated quoted identifier")
}

/// Scans a delimited token whose delimiter doubles as its escape.
fn scan_delimited<'a>(
  src: &'a str,
  quote: usize,
  delimiter: u8,
  message: &str,
) -> IrResult<(&'a str, usize)> {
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
///
/// The delimiter is one character, so the scan steps by UTF-8 character to
/// keep every returned slice on a character boundary.
fn scan_alternative(src: &str, quote: usize) -> IrResult<(&str, usize)> {
  let after_quote = &src[quote + 1..];
  let Some(open) = after_quote.chars().next() else {
    return syntax(quote, "unterminated alternative-quoted string");
  };
  let close = match open {
    '[' => ']',
    '(' => ')',
    '{' => '}',
    '<' => '>',
    other => other,
  };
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

/// Returns `true` when a numeric literal starts at `start`.
fn starts_number(src: &str, start: usize) -> bool {
  src
    .as_bytes()
    .get(start + 1)
    .is_some_and(u8::is_ascii_digit)
}

/// Returns the end offset of a numeric literal, including an `f`/`d` suffix.
fn number_end(src: &str, start: usize) -> usize {
  let byte_li = src.as_bytes();
  let mut i = start;
  while byte_li.get(i).is_some_and(u8::is_ascii_digit) {
    i += 1;
  }
  if byte_li.get(i) == Some(&b'.') {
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
  if matches!(
    byte_li.get(i),
    Some(&b'f') | Some(&b'F') | Some(&b'd') | Some(&b'D')
  ) {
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

/// Whether `ch` may start an unquoted identifier.
fn is_word_start(ch: char) -> bool {
  ch.is_alphabetic() || ch == '_' || ch == '$' || ch == '#'
}

/// Whether `ch` may continue an unquoted identifier.
fn is_word_part(ch: char) -> bool {
  ch.is_alphanumeric() || ch == '_' || ch == '$' || ch == '#'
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

/// Returns one punctuation or operator symbol and its byte length.
fn scan_symbol(src: &str, start: usize) -> IrResult<(&str, usize)> {
  let rest = &src[start..];
  let unit = if rest.starts_with("(+)") {
    "(+)"
  } else if rest.starts_with("||") {
    "||"
  } else if rest.starts_with("<=") {
    "<="
  } else if rest.starts_with(">=") {
    ">="
  } else if rest.starts_with("<>") {
    "<>"
  } else if rest.starts_with("!=") {
    "!="
  } else if rest.starts_with(':') {
    ":"
  } else {
    let byte = rest.as_bytes().first().copied().unwrap_or(b'\0');
    match byte {
      b'(' => "(",
      b')' => ")",
      b',' => ",",
      b'.' => ".",
      b';' => ";",
      b'+' => "+",
      b'-' => "-",
      b'*' => "*",
      b'/' => "/",
      b'%' => "%",
      b'=' => "=",
      b'<' => "<",
      b'>' => ">",
      b'&' => "&",
      b'|' => "|",
      b'^' => "^",
      b'~' => "~",
      b'!' => "!",
      _ => return syntax(start, "unexpected character"),
    }
  };
  Ok((unit, unit.len()))
}

/// Builds a syntax error at `offset`.
fn syntax<T>(offset: usize, message: &str) -> IrResult<T> {
  Err(IrError::Syntax {
    offset,
    message: message.to_owned(),
  })
}
