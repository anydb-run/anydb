//! Single-pass PostgreSQL 19 lexical scanner.
//!
//! The scanner never backtracks: every byte is consumed exactly once. Keyword
//! recognition folds into a stack buffer and probes a compile-time `phf` map,
//! and string literals borrow the source unless escapes or continuation force
//! decoding.

use core::str;

use hipstr::LocalHipStr;
use memchr::memchr2;

use crate::{
  error::{Error, ErrorKind, Result},
  keyword::{self, NCHAR_INFO, word},
  span::Span,
  token::{StrKind, Token, TokenKind},
};

mod number;
mod string;

/// Maximum identifier raw including the terminating NUL, as in PostgreSQL.
const NAMEDATALEN: usize = 64;
/// Longest accepted identifier or operator body in raw.
const MAX_IDENT_LEN: usize = NAMEDATALEN - 1;

/// Characters that may form a multi-character user operator.
#[inline]
const fn is_op_char(b: u8) -> bool {
  matches!(
    b,
    b'~'
      | b'!'
      | b'@'
      | b'#'
      | b'^'
      | b'&'
      | b'|'
      | b'`'
      | b'?'
      | b'+'
      | b'-'
      | b'*'
      | b'/'
      | b'%'
      | b'<'
      | b'>'
      | b'='
  )
}

/// Whether `b` opens an unquoted identifier or dollar-quote tag.
#[inline]
pub(crate) const fn is_ident_start(b: u8) -> bool {
  b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

/// Whether `b` continues an unquoted identifier.
#[inline]
pub(crate) const fn is_ident_cont(b: u8) -> bool {
  is_ident_start(b) || b.is_ascii_digit() || b == b'$'
}

/// Byte length of a `$tag$` delimiter at the start of `raw`, or `None` if
/// `raw` does not begin with a valid PostgreSQL dollar-quote opening tag.
pub(crate) fn dollar_tag_len(raw: &[u8]) -> Option<usize> {
  if raw.first() != Some(&b'$') {
    return None;
  }
  let mut end = 1;
  if raw.get(end).is_some_and(|&b| is_ident_start(b)) {
    end += 1;
    while raw
      .get(end)
      .is_some_and(|&b| is_ident_start(b) || b.is_ascii_digit())
    {
      end += 1;
    }
  }
  (raw.get(end) == Some(&b'$')).then_some(end + 1)
}

/// PostgreSQL scanner over one SQL string.
pub struct Lexer<'a> {
  src: &'a str,
  raw: &'a [u8],
  pos: usize,
  /// Whether `:` may introduce `:name`; false directly after an operand.
  named_param_ok: bool,
  /// Inside `[...]`, `:` is an array-slice separator.
  bracket_depth: u32,
}

impl<'a> Lexer<'a> {
  /// Token-context state that a parser rewind must restore.
  #[inline]
  pub const fn state(&self) -> (bool, u32) {
    (self.named_param_ok, self.bracket_depth)
  }

  /// Restores the token-context state captured by [`Lexer::state`].
  #[inline]
  pub fn restore_state(&mut self, named_param_ok: bool, bracket_depth: u32) {
    self.named_param_ok = named_param_ok;
    self.bracket_depth = bracket_depth;
  }

  /// Creates a scanner over `src`.
  ///
  /// Inputs longer than `u32::MAX` bytes are rejected on the first call to
  /// [`Lexer::next_token`] via [`Error::too_large`]; use [`Lexer::checked_new`]
  /// to validate upfront.
  #[inline]
  pub const fn new(src: &'a str) -> Self {
    Self {
      src,
      raw: src.as_bytes(),
      pos: 0,
      named_param_ok: true,
      bracket_depth: 0,
    }
  }

  /// Creates a scanner over `src`, rejecting inputs exceeding `u32::MAX` bytes.
  #[inline]
  pub fn checked_new(src: &'a str) -> Result<Self> {
    if src.len() > u32::MAX as usize {
      return Err(Error::too_large(src));
    }
    Ok(Self::new(src))
  }

  /// Creates a scanner positioned at byte offset `pos`.
  ///
  /// `pos` is clamped to `src.len()` and must fall on a UTF-8 character
  /// boundary; use [`Lexer::checked_at`] when `pos` comes from untrusted input.
  #[inline]
  pub const fn at(src: &'a str, pos: usize) -> Self {
    let clamped = if pos <= src.len() { pos } else { src.len() };
    Self {
      src,
      raw: src.as_bytes(),
      pos: clamped,
      named_param_ok: true,
      bracket_depth: 0,
    }
  }

  /// Creates a scanner at `pos`, rejecting oversized inputs and invalid byte
  /// offsets.
  #[inline]
  pub fn checked_at(src: &'a str, pos: usize) -> Result<Self> {
    if src.len() > u32::MAX as usize {
      return Err(Error::too_large(src));
    }
    if pos > src.len() || !src.is_char_boundary(pos) {
      return Err(Error::new(
        src,
        0,
        ErrorKind::Syntax,
        "invalid scanner offset".to_owned(),
      ));
    }
    Ok(Self::at(src, pos))
  }

  /// Byte offset of the next unscanned token.
  #[inline]
  pub const fn position(&self) -> usize {
    self.pos
  }

  /// Scans the next token, including the final [`TokenKind::Eof`].
  pub fn next_token(&mut self) -> Result<Token<'a>> {
    if self.raw.len() > u32::MAX as usize {
      return Err(Error::too_large(self.src));
    }
    self.skip_trivia()?;
    let start = self.pos;
    let Some(b) = self.byte(0) else {
      return Ok(self.emit(TokenKind::Eof, start, start));
    };
    let kind = match b {
      b'\'' => self.scan_standard_string(start)?,
      b'"' => self.scan_quoted_ident(start)?,
      b'$' => self.scan_dollar(start)?,
      b':' => self.scan_colon()?,
      b'.' => {
        if self.byte(1) == Some(b'.') {
          self.pos += 2;
          TokenKind::DotDot
        } else if self.byte(1).is_some_and(|n| n.is_ascii_digit()) {
          self.scan_number(start)?
        } else {
          self.pos += 1;
          TokenKind::Dot
        }
      }
      b',' => self.single(TokenKind::Comma),
      b'(' => self.single(TokenKind::LParen),
      b')' => self.single(TokenKind::RParen),
      b'[' => self.single(TokenKind::LBracket),
      b']' => self.single(TokenKind::RBracket),
      b';' => self.single(TokenKind::Semicolon),
      b'+' | b'-' | b'*' | b'/' | b'%' | b'^' | b'<' | b'>' | b'=' => self.scan_operator(start)?,
      b'E' | b'e' if self.byte(1) == Some(b'\'') => self.scan_escape_string(start)?,
      b'U' | b'u' if self.byte(1) == Some(b'&') && self.byte(2) == Some(b'\'') => {
        self.scan_unicode_string(start)?
      }
      b'U' | b'u' if self.byte(1) == Some(b'&') && self.byte(2) == Some(b'"') => {
        self.scan_unicode_ident(start)?
      }
      b'B' | b'b' if self.byte(1) == Some(b'\'') => {
        self.scan_bit_string(start, StrKind::Bit, "unterminated bit string literal")?
      }
      b'X' | b'x' if self.byte(1) == Some(b'\'') => self.scan_bit_string(
        start,
        StrKind::Hex,
        "unterminated hexadecimal string literal",
      )?,
      b'N' | b'n' if self.byte(1) == Some(b'\'') => {
        self.pos += 1;
        TokenKind::Keyword {
          text: word::NCHAR,
          info: NCHAR_INFO,
        }
      }
      b'0'..=b'9' => self.scan_number(start)?,
      _ if is_ident_start(b) => self.scan_ident(start),
      _ if is_op_char(b) => self.scan_operator(start)?,
      _ => {
        let message = match self.src[start..].chars().next() {
          Some(ch) => format!("unexpected character \"{ch}\""),
          None => "unexpected end of input".to_owned(),
        };
        return Err(Error::new(self.src, start, ErrorKind::Syntax, message));
      }
    };
    Ok(self.emit(kind, start, self.pos))
  }

  /// Borrows the byte at `offset` from the current position.
  #[inline]
  fn byte(&self, offset: usize) -> Option<u8> {
    self.raw.get(self.pos + offset).copied()
  }

  /// Advances past one single-character token.
  #[inline]
  fn single(&mut self, kind: TokenKind<'a>) -> TokenKind<'a> {
    self.pos += 1;
    kind
  }

  /// Updates the context used to disambiguate `:name` from `:`.
  fn emit(&mut self, kind: TokenKind<'a>, start: usize, end: usize) -> Token<'a> {
    if matches!(kind, TokenKind::LBracket) {
      self.bracket_depth += 1;
    } else if matches!(kind, TokenKind::RBracket) {
      self.bracket_depth = self.bracket_depth.saturating_sub(1);
    }
    self.named_param_ok = match &kind {
      TokenKind::Ident { name, quoted } => !*quoted && name.as_str() == word::QUALIFY,
      TokenKind::Number { .. }
      | TokenKind::String { .. }
      | TokenKind::Param(_)
      | TokenKind::NamedParam(_)
      | TokenKind::RParen
      | TokenKind::RBracket => false,
      TokenKind::Keyword { text, .. } => {
        !matches!(*text, word::TRUE | word::FALSE | word::NULL | word::END)
      }
      _ => true,
    };
    Token {
      kind,
      span: Span(start as u32, end as u32),
    }
  }

  /// Skips whitespace, `--` comments and nested `/* ... */` comments.
  fn skip_trivia(&mut self) -> Result<()> {
    loop {
      let Some(b) = self.byte(0) else {
        return Ok(());
      };
      match b {
        b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => self.pos += 1,
        b'-' if self.byte(1) == Some(b'-') => {
          self.pos += 2;
          match memchr2(b'\n', b'\r', &self.raw[self.pos..]) {
            Some(at) => self.pos += at,
            None => self.pos = self.raw.len(),
          }
        }
        b'/' if self.byte(1) == Some(b'*') => self.skip_block_comment()?,
        _ => return Ok(()),
      }
    }
  }

  /// Skips a block comment, honouring PostgreSQL's nesting rule.
  fn skip_block_comment(&mut self) -> Result<()> {
    let start = self.pos;
    self.pos += 2;
    let mut depth = 1u32;
    while depth > 0 {
      let Some(at) = memchr2(b'*', b'/', &self.raw[self.pos..]) else {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::Unterminated,
          "unterminated /* comment".to_owned(),
        ));
      };
      let at = self.pos + at;
      match (self.raw[at], self.raw.get(at + 1).copied()) {
        (b'*', Some(b'/')) => {
          depth -= 1;
          self.pos = at + 2;
        }
        (b'/', Some(b'*')) => {
          let Some(next) = depth.checked_add(1) else {
            return Err(Error::depth(self.src, start));
          };
          depth = next;
          self.pos = at + 2;
        }
        _ => self.pos = at + 1,
      }
    }
    Ok(())
  }

  /// Scans an unquoted identifier or keyword.
  fn scan_ident(&mut self, start: usize) -> TokenKind<'a> {
    self.pos += 1;
    while self.byte(0).is_some_and(is_ident_cont) {
      self.pos += 1;
    }
    let prefix = truncate_str(&self.src[start..self.pos]);
    if prefix.as_bytes().iter().any(|b| b.is_ascii_uppercase()) {
      let mut buf = [0_u8; MAX_IDENT_LEN];
      for (dst, &src_byte) in buf.iter_mut().zip(prefix.as_bytes()) {
        *dst = src_byte.to_ascii_lowercase();
      }
      let folded_owned;
      let folded = match str::from_utf8(&buf[..prefix.len()]) {
        Ok(s) => s,
        Err(_) => {
          folded_owned = prefix.to_ascii_lowercase();
          folded_owned.as_str()
        }
      };
      if let Some((text, info)) = keyword::lookup(folded) {
        return TokenKind::Keyword { text, info };
      }
      TokenKind::Ident {
        name: LocalHipStr::from(folded),
        quoted: false,
      }
    } else {
      if let Some((text, info)) = keyword::lookup(prefix) {
        return TokenKind::Keyword { text, info };
      }
      TokenKind::Ident {
        name: LocalHipStr::borrowed(prefix),
        quoted: false,
      }
    }
  }
}

impl<'a> Lexer<'a> {
  /// Scans `:`, `::`, `:=` or a `:name` named parameter.
  fn scan_colon(&mut self) -> Result<TokenKind<'a>> {
    match self.byte(1) {
      Some(b':') => {
        self.pos += 2;
        Ok(TokenKind::Typecast)
      }
      Some(b'=') => {
        self.pos += 2;
        Ok(TokenKind::ColonEquals)
      }
      Some(next) if self.named_param_ok && self.bracket_depth == 0 && is_ident_start(next) => {
        self.pos += 1;
        let name_start = self.pos;
        while self.byte(0).is_some_and(is_ident_cont) {
          self.pos += 1;
        }
        Ok(TokenKind::NamedParam(LocalHipStr::borrowed(
          &self.src[name_start..self.pos],
        )))
      }
      Some(quote @ (b'\'' | b'"')) if self.bracket_depth == 0 => {
        let colon_pos = self.pos;
        self.pos += 1;
        let name = self.scan_delimited_name(colon_pos, quote)?;
        Ok(TokenKind::NamedParam(name))
      }
      _ => {
        self.pos += 1;
        Ok(TokenKind::Colon)
      }
    }
  }

  /// Scans an operator run, stopping before an embedded comment start.
  fn scan_operator(&mut self, start: usize) -> Result<TokenKind<'a>> {
    let mut run_end = start;
    while self.raw.get(run_end).is_some_and(|&b| is_op_char(b)) {
      run_end += 1;
    }
    let mut end = run_end;
    let mut at = start;
    while at + 1 < run_end {
      if (self.raw[at] == b'/' && self.raw[at + 1] == b'*')
        || (self.raw[at] == b'-' && self.raw[at + 1] == b'-')
      {
        end = at;
        break;
      }
      at += 1;
    }
    let mut width = end - start;
    if width > 1 && matches!(self.raw[end - 1], b'+' | b'-') {
      let qualified = self.raw[start..end - 1].iter().any(|&b| {
        matches!(
          b,
          b'~' | b'!' | b'@' | b'#' | b'^' | b'&' | b'|' | b'`' | b'?' | b'%'
        )
      });
      if !qualified {
        while width > 1 && matches!(self.raw[start + width - 1], b'+' | b'-') {
          width -= 1;
        }
        end = start + width;
      }
    }
    self.pos = end;
    if width == 1
      && let Some(kind) = self_char_token(self.raw[start])
    {
      return Ok(kind);
    }
    if width == 2 {
      match (self.raw[start], self.raw[start + 1]) {
        (b'=', b'>') => return Ok(TokenKind::EqualsGreater),
        (b'>', b'=') => return Ok(TokenKind::GreaterEquals),
        (b'<', b'=') => return Ok(TokenKind::LessEquals),
        (b'<', b'>') => return Ok(TokenKind::NotEquals),
        (b'!', b'=') => return Ok(TokenKind::NotEquals),
        _ => {}
      }
    }
    if width >= NAMEDATALEN {
      return Err(Error::new(
        self.src,
        start,
        ErrorKind::Syntax,
        "operator too long".to_owned(),
      ));
    }
    Ok(TokenKind::Operator(&self.src[start..end]))
  }
}

/// Builds a `zero-length delimited identifier` error.
fn zero_ident(src: &str, pos: usize) -> Error {
  Error::new(
    src,
    pos,
    ErrorKind::Syntax,
    "zero-length delimited identifier".to_owned(),
  )
}

/// Builds an unterminated-string error for the requested quote style.
fn unterminated_string(src: &str, pos: usize, quote: u8) -> Error {
  let message = if quote == b'"' {
    "unterminated quoted identifier"
  } else {
    "unterminated quoted string"
  };
  Error::new(src, pos, ErrorKind::Unterminated, message.to_owned())
}

/// Builds an `invalid Unicode surrogate pair` error.
fn invalid_surrogate(src: &str, pos: usize) -> Error {
  Error::new(
    src,
    pos,
    ErrorKind::BadEscape,
    "invalid Unicode surrogate pair".to_owned(),
  )
}

/// Builds an `invalid Unicode escape` error.
fn invalid_unicode(src: &str, pos: usize) -> Error {
  Error::new(
    src,
    pos,
    ErrorKind::BadEscape,
    "invalid Unicode escape".to_owned(),
  )
}

/// Builds a `trailing junk after numeric literal` error.
fn trailing_junk(src: &str, pos: usize) -> Error {
  Error::new(
    src,
    pos,
    ErrorKind::BadNumber,
    "trailing junk after numeric literal".to_owned(),
  )
}

/// Truncates a valid UTF-8 slice at a character boundary no longer than
/// [`MAX_IDENT_LEN`].
fn truncate_str(value: &str) -> &str {
  if value.len() <= MAX_IDENT_LEN {
    return value;
  }
  let mut end = MAX_IDENT_LEN;
  while end > 0 && !value.is_char_boundary(end) {
    end -= 1;
  }
  &value[..end]
}

/// Truncates an owned string on a UTF-8 boundary.
fn truncate_owned(mut value: String) -> String {
  if value.len() > MAX_IDENT_LEN {
    let mut end = MAX_IDENT_LEN;
    while end > 0 && !value.is_char_boundary(end) {
      end -= 1;
    }
    value.truncate(end);
  }
  value
}

/// Maps a one-byte self character to its token kind.
#[inline]
fn self_char_token(b: u8) -> Option<TokenKind<'static>> {
  Some(match b {
    b',' => TokenKind::Comma,
    b'(' => TokenKind::LParen,
    b')' => TokenKind::RParen,
    b'[' => TokenKind::LBracket,
    b']' => TokenKind::RBracket,
    b'.' => TokenKind::Dot,
    b';' => TokenKind::Semicolon,
    b':' => TokenKind::Colon,
    b'+' => TokenKind::Plus,
    b'-' => TokenKind::Minus,
    b'*' => TokenKind::Star,
    b'/' => TokenKind::Slash,
    b'%' => TokenKind::Percent,
    b'^' => TokenKind::Caret,
    b'<' => TokenKind::Lt,
    b'>' => TokenKind::Gt,
    b'=' => TokenKind::Eq,
    _ => return None,
  })
}
