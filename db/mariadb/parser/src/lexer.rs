//! MariaDB token scanner.
//!
//! The scanner is stateless across statements and reports byte offsets so a
//! syntax error can point back into the client script.

use anydb_sql_ir::{Error as IrError, Result as IrResult, lex_util};

use crate::ParseOpt;

/// Lexical class of one token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TokenKind {
  /// Bare word: keyword or unquoted identifier.
  Word,
  /// Quoted identifier from a backtick or `ANSI_QUOTES` double quote.
  Quoted,
  /// Character string literal from a single quote or ordinary double quote.
  Str,
  /// Numeric literal.
  Number,
  /// Punctuation or operator.
  Symbol,
  /// `?` positional bind parameter.
  Param,
  /// Session or user variable starting with `@`.
  Variable,
  /// End of the statement.
  Eof,
}

/// One scanned token with its byte offset in the statement.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Token<'a> {
  /// Lexical class.
  pub(crate) kind: TokenKind,
  /// Token text; quoted tokens carry their still-escaped inner text.
  pub(crate) text: &'a str,
  /// Byte offset of the first token byte.
  pub(crate) pos: usize,
}

/// Scans `src` into tokens terminated by [`TokenKind::Eof`].
pub(crate) fn tokenize<'a>(src: &'a str, opt: &ParseOpt) -> IrResult<Vec<Token<'a>>> {
  let byte_li = src.as_bytes();
  let len = byte_li.len();
  let mut token_li = Vec::new();
  let mut i = 0;
  while i < len {
    let byte = byte_li[i];
    if byte == b' ' || byte == b'\t' || byte == b'\r' || byte == b'\n' {
      i += 1;
      continue;
    }
    if byte == b'#' || is_dash_comment(byte_li, i) {
      i = line_end(byte_li, i);
      continue;
    }
    if byte == b'/' && byte_li.get(i + 1) == Some(&b'*') {
      i = block_end(byte_li, i)?;
      continue;
    }
    if byte == b'\'' {
      let (text, end) = scan_quote(src, i, b'\'', opt.backslash_escape)?;
      token_li.push(Token {
        kind: TokenKind::Str,
        text,
        pos: i,
      });
      i = end;
      continue;
    }
    if byte == b'"' {
      let (text, end) = if opt.ansi_quote {
        scan_quote(src, i, b'"', false)?
      } else {
        scan_quote(src, i, b'"', opt.backslash_escape)?
      };
      let kind = if opt.ansi_quote {
        TokenKind::Quoted
      } else {
        TokenKind::Str
      };
      token_li.push(Token { kind, text, pos: i });
      i = end;
      continue;
    }
    if byte == b'`' {
      let (text, end) = scan_quote(src, i, b'`', false)?;
      token_li.push(Token {
        kind: TokenKind::Quoted,
        text,
        pos: i,
      });
      i = end;
      continue;
    }
    if byte == b'?' {
      token_li.push(Token {
        kind: TokenKind::Param,
        text: "?",
        pos: i,
      });
      i += 1;
      continue;
    }
    if byte == b'@' {
      let end = variable_end(src, i);
      token_li.push(Token {
        kind: TokenKind::Variable,
        text: &src[i..end],
        pos: i,
      });
      i = end;
      continue;
    }
    if byte.is_ascii_digit() || (byte == b'.' && lex_util::starts_number(src, i)) {
      let end = lex_util::number_end(src, i, lex_util::NumberScan::MARIADB);
      token_li.push(Token {
        kind: TokenKind::Number,
        text: &src[i..end],
        pos: i,
      });
      i = end;
      continue;
    }
    if let Some(ch) = src[i..].chars().next()
      && lex_util::WordChars::MARIADB.is_first(ch)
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
    let symbol = match &src[i..] {
      text if text.starts_with("<=>") => "<=>",
      text if text.starts_with("->>") => "->>",
      text if text.starts_with("<=") => "<=",
      text if text.starts_with(">=") => ">=",
      text if text.starts_with("<>") => "<>",
      text if text.starts_with("!=") => "!=",
      text if text.starts_with(":=") => ":=",
      text if text.starts_with(':') => ":",
      text if text.starts_with("||") => "||",
      text if text.starts_with("&&") => "&&",
      text if text.starts_with("<<") => "<<",
      text if text.starts_with(">>") => ">>",
      text if text.starts_with("->") => "->",
      text if text.starts_with('(') => "(",
      text if text.starts_with(')') => ")",
      text if text.starts_with(',') => ",",
      text if text.starts_with('.') => ".",
      text if text.starts_with(';') => ";",
      text if text.starts_with('+') => "+",
      text if text.starts_with('-') => "-",
      text if text.starts_with('*') => "*",
      text if text.starts_with('/') => "/",
      text if text.starts_with('%') => "%",
      text if text.starts_with('=') => "=",
      text if text.starts_with('<') => "<",
      text if text.starts_with('>') => ">",
      text if text.starts_with('&') => "&",
      text if text.starts_with('|') => "|",
      text if text.starts_with('^') => "^",
      text if text.starts_with('~') => "~",
      text if text.starts_with('!') => "!",
      _ => return syntax(i, "unexpected character"),
    };
    let end = i + symbol.len();
    token_li.push(Token {
      kind: TokenKind::Symbol,
      text: symbol,
      pos: i,
    });
    i = end;
  }
  token_li.push(Token {
    kind: TokenKind::Eof,
    text: "",
    pos: len,
  });
  Ok(token_li)
}

/// Decodes the body of a quoted identifier.
pub(crate) fn decode_ident(raw: &str, quote: char) -> String {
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

/// Scans one quoted token and returns its inner text plus the end offset.
///
/// # Errors
///
/// Returns a syntax error when the closing delimiter is missing.
fn scan_quote(src: &str, start: usize, quote: u8, backslash: bool) -> IrResult<(&str, usize)> {
  let byte_li = src.as_bytes();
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
      return Ok((&src[start + 1..i], i + 1));
    }
    i += 1;
  }
  syntax(start, "unterminated quoted token")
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

/// Returns the end offset of a variable token.
fn variable_end(src: &str, start: usize) -> usize {
  let byte_li = src.as_bytes();
  let mut i = start + 1;
  if byte_li.get(i) == Some(&b'@') {
    i += 1;
  }
  while i < byte_li.len() {
    let Some(ch) = src[i..].chars().next() else {
      break;
    };
    if lex_util::WordChars::MARIADB.is_part(ch) {
      i += ch.len_utf8();
    } else {
      break;
    }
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
    if lex_util::WordChars::MARIADB.is_part(ch) {
      i += ch.len_utf8();
    } else {
      break;
    }
  }
  i
}

/// Builds a syntax error at `offset`.
fn syntax<T>(offset: usize, message: &str) -> IrResult<T> {
  Err(IrError::Syntax {
    offset,
    message: message.to_owned(),
  })
}

#[cfg(test)]
mod tests {
  use super::{TokenKind, tokenize};
  use crate::ParseOpt;

  #[test]
  fn numbers_words_and_hash_comments_follow_mariadb_rules() {
    let tok_li =
      tokenize("0x1F 0b10 .5 a#b\nc$d", &ParseOpt::default()).expect("source should tokenize");
    let pair_li: Vec<(TokenKind, &str)> = tok_li
      .into_iter()
      .map(|token| (token.kind, token.text))
      .collect();
    assert_eq!(
      pair_li,
      vec![
        (TokenKind::Number, "0x1F"),
        (TokenKind::Number, "0b10"),
        (TokenKind::Number, ".5"),
        (TokenKind::Word, "a"),
        (TokenKind::Word, "c$d"),
        (TokenKind::Eof, ""),
      ]
    );
  }
}
