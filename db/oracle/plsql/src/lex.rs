//! Oracle PL/SQL token scanner.
//!
//! The scanner is a single byte-driven state machine over valid UTF-8 input.
//! It never slices inside a multi-byte character: identifiers and numbers step
//! by `char`, while ASCII delimiters are matched byte for byte. Input length
//! and token count are capped so malformed or hostile scripts cannot exhaust
//! memory.

use crate::{Result, error::Error};

/// Maximum accepted PL/SQL source length in bytes.
pub const MAX_INPUT_BYTES: usize = 1 << 20;

/// Maximum token count accepted for one compilation unit.
pub const MAX_TOKEN_CNT: usize = 1 << 16;

/// Lexical class of one token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TokenKind {
  /// Bare word: keyword or unquoted identifier.
  Word,
  /// Double-quoted identifier whose case is preserved.
  Quoted,
  /// Single-quoted literal whose body still carries doubled quotes.
  Str,
  /// Numeric literal.
  Number,
  /// Punctuation or operator.
  Symbol,
  /// End of the compilation unit.
  Eof,
}

/// One scanned token with its absolute byte span.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Token<'a> {
  /// Lexical class.
  pub(crate) kind: TokenKind,
  /// Token text: source slice for words and numbers, decoded body for strings
  /// and quoted identifiers, symbol spelling for punctuation.
  pub(crate) text: &'a str,
  /// Byte offset of the first token byte.
  pub(crate) pos: usize,
  /// Byte offset one past the last token byte.
  pub(crate) end: usize,
}

/// Scans `src` into tokens terminated by [`TokenKind::Eof`].
pub(crate) fn tokenize(src: &str) -> Result<Vec<Token<'_>>> {
  if src.len() > MAX_INPUT_BYTES {
    return Err(Error::Limit {
      kind: "source byte",
    });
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
    if byte == b'\'' {
      let (text, end) = scan_quoted(src, i, b'\'', "unterminated string literal")?;
      token_li.push(Token {
        kind: TokenKind::Str,
        text,
        pos: i,
        end,
      });
      i = end;
      continue;
    }
    if byte == b'"' {
      let (text, end) = scan_quoted(src, i, b'"', "unterminated quoted identifier")?;
      token_li.push(Token {
        kind: TokenKind::Quoted,
        text,
        pos: i,
        end,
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
        end,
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
        end,
      });
      i = end;
      continue;
    }
    let (symbol, size) = scan_symbol(src, i)?;
    token_li.push(Token {
      kind: TokenKind::Symbol,
      text: symbol,
      pos: i,
      end: i + size,
    });
    i += size;
  }
  if token_li.len() >= MAX_TOKEN_CNT {
    return Err(Error::Limit { kind: "token" });
  }
  token_li.push(Token {
    kind: TokenKind::Eof,
    text: "",
    pos: len,
    end: len,
  });
  Ok(token_li)
}

/// Collapses a doubled quote inside a quoted body.
pub(crate) fn decode_quoted(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  let mut char_li = raw.chars();
  while let Some(ch) = char_li.next() {
    if ch == '"' && char_li.as_str().starts_with('"') {
      out.push('"');
      char_li.next();
    } else {
      out.push(ch);
    }
  }
  out
}

/// Collapses a doubled quote inside a string literal body.
pub(crate) fn decode_string(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  let mut char_li = raw.chars();
  while let Some(ch) = char_li.next() {
    if ch == '\'' && char_li.as_str().starts_with('\'') {
      out.push('\'');
      char_li.next();
    } else {
      out.push(ch);
    }
  }
  out
}

fn scan_quoted<'a>(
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
  Err(Error::Parse {
    offset: quote,
    message: message.to_owned(),
  })
}

fn starts_number(src: &str, start: usize) -> bool {
  src
    .as_bytes()
    .get(start + 1)
    .is_some_and(u8::is_ascii_digit)
}

fn number_end(src: &str, start: usize) -> usize {
  let byte_li = src.as_bytes();
  let mut i = start;
  while byte_li.get(i).is_some_and(u8::is_ascii_digit) {
    i += 1;
  }
  if byte_li.get(i) == Some(&b'.') && byte_li.get(i + 1) != Some(&b'.') {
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

fn is_word_start(ch: char) -> bool {
  ch.is_alphabetic() || ch == '_' || ch == '$' || ch == '#'
}

fn is_word_part(ch: char) -> bool {
  ch.is_alphanumeric() || ch == '_' || ch == '$' || ch == '#'
}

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

fn block_end(byte_li: &[u8], start: usize) -> Result<usize> {
  let mut i = start + 2;
  while i + 1 < byte_li.len() {
    if byte_li[i] == b'*' && byte_li[i + 1] == b'/' {
      return Ok(i + 2);
    }
    i += 1;
  }
  Err(Error::Parse {
    offset: start,
    message: String::from("unterminated block comment"),
  })
}

fn scan_symbol(src: &str, start: usize) -> Result<(&str, usize)> {
  let rest = &src[start..];
  let unit = if rest.starts_with(":=") {
    ":="
  } else if rest.starts_with("..") {
    ".."
  } else if rest.starts_with("=>") {
    "=>"
  } else if rest.starts_with("||") {
    "||"
  } else if rest.starts_with("<<") {
    "<<"
  } else if rest.starts_with(">>") {
    ">>"
  } else if rest.starts_with("<=") {
    "<="
  } else if rest.starts_with(">=") {
    ">="
  } else if rest.starts_with("<>") {
    "<>"
  } else if rest.starts_with("!=") {
    "!="
  } else {
    let Some(byte) = rest.as_bytes().first().copied() else {
      return Err(Error::Parse {
        offset: start,
        message: String::from("unexpected end of input"),
      });
    };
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
      b':' => ":",
      _ => {
        return Err(Error::Parse {
          offset: start,
          message: String::from("unexpected input character"),
        });
      }
    }
  };
  Ok((unit, unit.len()))
}
