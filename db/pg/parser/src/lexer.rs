//! Single-pass PostgreSQL 19 lexical scanner.
//!
//! The scanner never backtracks: every byte is consumed exactly once. Keyword
//! recognition folds into a stack buffer and probes a compile-time `phf` map,
//! and string literals borrow the source unless escapes or continuation force
//! decoding.

use core::str;

use hipstr::LocalHipStr;
use memchr::{memchr, memchr2};
use smallvec::SmallVec;

use crate::{
  error::{Error, ErrorKind, Result},
  keyword::{self, word},
  span::Span,
  token::{NumKind, StrKind, Token, TokenKind},
};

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

/// Whether `b` opens an unquoted identifier.
#[inline]
const fn is_ident_start(b: u8) -> bool {
  b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

/// Whether `b` continues an unquoted identifier.
#[inline]
const fn is_ident_cont(b: u8) -> bool {
  is_ident_start(b) || b.is_ascii_digit() || b == b'$'
}

/// ASCII hex value.
#[inline]
const fn hex_val(b: u8) -> Option<u32> {
  match b {
    b'0'..=b'9' => Some((b - b'0') as u32),
    b'a'..=b'f' => Some((b - b'a' + 10) as u32),
    b'A'..=b'F' => Some((b - b'A' + 10) as u32),
    _ => None,
  }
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
  pub(crate) fn state(&self) -> (bool, u32) {
    (self.named_param_ok, self.bracket_depth)
  }

  /// Restores the token-context state captured by [`Lexer::state`].
  #[inline]
  pub(crate) fn restore_state(&mut self, named_param_ok: bool, bracket_depth: u32) {
    self.named_param_ok = named_param_ok;
    self.bracket_depth = bracket_depth;
  }

  /// Creates a scanner over `src`.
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

  /// Creates a scanner positioned at byte offset `pos`.
  #[inline]
  pub(crate) const fn at(src: &'a str, pos: usize) -> Self {
    Self {
      src,
      raw: src.as_bytes(),
      pos,
      named_param_ok: true,
      bracket_depth: 0,
    }
  }

  /// Byte offset of the next unscanned token.
  #[inline]
  pub const fn position(&self) -> usize {
    self.pos
  }

  /// Scans the next token, including the final [`TokenKind::Eof`].
  pub fn next_token(&mut self) -> Result<Token<'a>> {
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
        let info = keyword::lookup(word::NCHAR)
          .map(|(_, info)| info)
          .unwrap_or_else(|| keyword::KeywordInfo::new(keyword::KeywordCategory::ColName, true));
        TokenKind::Keyword {
          text: word::NCHAR,
          info,
        }
      }
      b'0'..=b'9' => self.scan_number(start)?,
      _ if is_ident_start(b) => self.scan_ident(start),
      _ if is_op_char(b) => self.scan_operator(start)?,
      _ => {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::Syntax,
          format!(
            "unexpected character \"{}\"",
            self.src[start..].chars().next().unwrap_or('\0')
          ),
        ));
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
          depth += 1;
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
    let raw = &self.src[start..self.pos];
    let upper = raw.as_bytes().iter().any(|b| b.is_ascii_uppercase());
    if upper {
      let mut buf: SmallVec<[u8; NAMEDATALEN]> =
        SmallVec::with_capacity(raw.len().min(NAMEDATALEN));
      buf.extend(raw.as_bytes().iter().map(|b| b.to_ascii_lowercase()));
      let folded = truncate_byte(&buf);
      if let Some((text, info)) = keyword::lookup(folded) {
        return TokenKind::Keyword { text, info };
      }
      TokenKind::Ident {
        name: LocalHipStr::from(folded.to_owned()),
        quoted: false,
      }
    } else {
      let name = truncate_byte(raw.as_bytes());
      if let Some((text, info)) = keyword::lookup(name) {
        return TokenKind::Keyword { text, info };
      }
      TokenKind::Ident {
        name: LocalHipStr::borrowed(name),
        quoted: false,
      }
    }
  }

  /// Scans a `"..."` quoted identifier, including `""` escapes.
  fn scan_quoted_ident(&mut self, start: usize) -> Result<TokenKind<'a>> {
    let content_start = self.pos + 1;
    self.pos = content_start;
    let mut decoded: Option<String> = None;
    let mut chunk = content_start;
    loop {
      let Some(at) = memchr(b'"', &self.raw[self.pos..]).map(|at| self.pos + at) else {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::Unterminated,
          "unterminated quoted identifier".to_owned(),
        ));
      };
      if self.raw.get(at + 1) == Some(&b'"') {
        let out = decoded.get_or_insert_with(String::new);
        out.push_str(&self.src[chunk..at]);
        out.push('"');
        self.pos = at + 2;
        chunk = self.pos;
      } else {
        if let Some(mut out) = decoded {
          out.push_str(&self.src[chunk..at]);
          let name = truncate_owned(out);
          self.pos = at + 1;
          if name.is_empty() {
            return Err(zero_ident(self.src, start));
          }
          return Ok(TokenKind::Ident {
            name: LocalHipStr::from(name),
            quoted: true,
          });
        }
        let name = truncate_byte(&self.raw[content_start..at]);
        self.pos = at + 1;
        if name.is_empty() {
          return Err(zero_ident(self.src, start));
        }
        return Ok(TokenKind::Ident {
          name: LocalHipStr::borrowed(name),
          quoted: true,
        });
      }
    }
  }

  /// Scans `U&"..."` with `\XXXX` and `\+XXXXXX` escapes.
  fn scan_unicode_ident(&mut self, start: usize) -> Result<TokenKind<'a>> {
    self.pos = start + 3;
    let content_start = self.pos;
    let mut name = String::new();
    loop {
      match self.next_unicode_char(content_start, b'"')? {
        Some(ch) => name.push(ch),
        None => {
          if name.is_empty() {
            return Err(zero_ident(self.src, start));
          }
          return Ok(TokenKind::Ident {
            name: LocalHipStr::from(truncate_owned(name)),
            quoted: true,
          });
        }
      }
    }
  }

  /// Scans `U&'...'` with Unicode escapes.
  fn scan_unicode_string(&mut self, start: usize) -> Result<TokenKind<'a>> {
    self.pos = start + 3;
    let content_start = self.pos;
    let mut value = String::new();
    loop {
      match self.next_unicode_char(content_start, b'\'')? {
        Some(ch) => value.push(ch),
        None => {
          if let Some((at, true)) = self.try_string_continue(self.pos)
            && self.raw.get(at) == Some(&b'\'')
          {
            self.pos = at + 1;
            continue;
          }
          return Ok(TokenKind::String {
            value: LocalHipStr::from(value),
            kind: StrKind::Unicode,
          });
        }
      }
    }
  }

  /// Reads one character of a Unicode string/identifier.
  ///
  /// Returns `None` at the closing `quote`, with `self.pos` just past it.
  fn next_unicode_char(&mut self, token_start: usize, quote: u8) -> Result<Option<char>> {
    let Some(b) = self.byte(0) else {
      return Err(unterminated_string(self.src, token_start, quote));
    };
    if b == quote {
      if self.byte(1) == Some(quote) {
        self.pos += 2;
        return Ok(Some(quote as char));
      }
      self.pos += 1;
      return Ok(None);
    }
    if b != b'\\' {
      let ch = self.src[self.pos..].chars().next().unwrap_or('\0');
      self.pos += ch.len_utf8();
      return Ok(Some(ch));
    }
    if self.byte(1) == Some(b'\\') {
      self.pos += 2;
      return Ok(Some('\\'));
    }
    self.pos += 1;
    if self.byte(0) != Some(b'+') && self.byte(0).and_then(hex_val).is_none() {
      return Ok(Some('\\'));
    }
    let mut digit = 4;
    if self.byte(0) == Some(b'+') {
      digit = 6;
      self.pos += 1;
    }
    let mut value = 0u32;
    for _ in 0..digit {
      let Some(b) = self.byte(0) else {
        return Err(invalid_unicode(self.src, token_start));
      };
      let Some(digit) = hex_val(b) else {
        return Err(invalid_unicode(self.src, token_start));
      };
      value = value * 16 + digit;
      self.pos += 1;
    }
    match char::from_u32(value) {
      Some(ch) => Ok(Some(ch)),
      None => Err(Error::new(
        self.src,
        token_start,
        ErrorKind::BadEscape,
        "invalid Unicode escape".to_owned(),
      )),
    }
  }

  /// Scans a standard `'...'` string, honouring `''` and newline continuation.
  fn scan_standard_string(&mut self, start: usize) -> Result<TokenKind<'a>> {
    let content_start = self.pos + 1;
    self.pos = content_start;
    let mut decoded: Option<String> = None;
    let mut chunk = content_start;
    loop {
      let Some(at) = memchr(b'\'', &self.raw[self.pos..]).map(|at| self.pos + at) else {
        return Err(unterminated_string(self.src, start, b'\''));
      };
      if self.raw.get(at + 1) == Some(&b'\'') {
        let out = decoded.get_or_insert_with(String::new);
        out.push_str(&self.src[chunk..at]);
        out.push('\'');
        self.pos = at + 2;
        chunk = self.pos;
        continue;
      }
      if self.continues_after(at)? {
        let out = decoded.get_or_insert_with(String::new);
        out.push_str(&self.src[chunk..at]);
        chunk = self.pos;
        continue;
      }
      if let Some(mut out) = decoded {
        out.push_str(&self.src[chunk..at]);
        self.pos = at + 1;
        return Ok(TokenKind::String {
          value: LocalHipStr::from(out),
          kind: StrKind::Standard,
        });
      }
      self.pos = at + 1;
      return Ok(TokenKind::String {
        value: LocalHipStr::borrowed(&self.src[content_start..at]),
        kind: StrKind::Standard,
      });
    }
  }

  /// Scans `E'...'`, decoding backslash escapes.
  fn scan_escape_string(&mut self, start: usize) -> Result<TokenKind<'a>> {
    let content_start = start + 2;
    if memchr(b'\\', &self.raw[content_start..]).is_none() {
      self.pos = start + 1;
      let kind = self.scan_standard_string(start)?;
      let TokenKind::String { value, .. } = kind else {
        unreachable!("standard string scanner always returns a string");
      };
      return Ok(TokenKind::String {
        value,
        kind: StrKind::Escape,
      });
    }
    self.pos = content_start;
    let mut value = String::new();
    let mut pending = Vec::new();
    let mut chunk = self.pos;
    loop {
      let Some(at) = memchr2(b'\'', b'\\', &self.raw[self.pos..]).map(|at| self.pos + at) else {
        return Err(unterminated_string(self.src, start, b'\''));
      };
      match self.raw[at] {
        b'\'' => {
          if self.raw.get(at + 1) == Some(&b'\'') {
            self.flush_escape_bytes(&mut pending, &mut value, start)?;
            value.push_str(&self.src[chunk..at]);
            value.push('\'');
            self.pos = at + 2;
            chunk = self.pos;
          } else {
            self.flush_escape_bytes(&mut pending, &mut value, start)?;
            value.push_str(&self.src[chunk..at]);
            if self.continues_after(at)? {
              chunk = self.pos;
            } else {
              self.pos = at + 1;
              return Ok(TokenKind::String {
                value: LocalHipStr::from(value),
                kind: StrKind::Escape,
              });
            }
          }
        }
        _ => {
          // Only flush buffered bytes before literal text; adjacent byte
          // escapes must stay in one UTF-8 sequence.
          if chunk < at {
            self.flush_escape_bytes(&mut pending, &mut value, start)?;
            value.push_str(&self.src[chunk..at]);
          }
          self.pos = at;
          self.decode_escape(&mut value, &mut pending, start)?;
          chunk = self.pos;
        }
      }
    }
  }

  /// Decodes one backslash escape, leaving `self.pos` after it.
  ///
  /// Octal and `\x` escapes produce bytes: PostgreSQL concatenates adjacent
  /// byte escapes into one UTF-8 sequence, so they buffer until text or a
  /// codepoint escape flushes them.
  fn decode_escape(
    &mut self,
    out: &mut String,
    pending: &mut Vec<u8>,
    token_start: usize,
  ) -> Result<()> {
    self.pos += 1;
    let Some(b) = self.byte(0) else {
      return Err(unterminated_string(self.src, token_start, b'\''));
    };
    match b {
      b'b' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push('\u{0008}');
        self.pos += 1;
      }
      b'f' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push('\u{000c}');
        self.pos += 1;
      }
      b'n' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push('\n');
        self.pos += 1;
      }
      b'r' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push('\r');
        self.pos += 1;
      }
      b't' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push('\t');
        self.pos += 1;
      }
      b'\\' | b'\'' | b'"' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push(b as char);
        self.pos += 1;
      }
      b'0'..=b'7' => {
        let mut value = 0u32;
        for _ in 0..3 {
          let Some(digit @ b'0'..=b'7') = self.byte(0) else {
            break;
          };
          value = value * 8 + (digit - b'0') as u32;
          self.pos += 1;
        }
        pending.push(value as u8);
      }
      b'x' => {
        // Only lower-case `\x` starts a hexadecimal byte escape.
        self.pos += 1;
        let mut value = 0u32;
        let mut count = 0;
        for _ in 0..2 {
          let Some(digit) = self.byte(0).and_then(hex_val) else {
            break;
          };
          value = value * 16 + digit;
          self.pos += 1;
          count += 1;
        }
        if count == 0 {
          self.flush_escape_bytes(pending, out, token_start)?;
          out.push('x');
        } else {
          pending.push(value as u8);
        }
      }
      b'u' | b'U' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        let digit = if b == b'u' { 4 } else { 8 };
        self.pos += 1;
        let value = self.read_escape_hex(digit, token_start)?;
        let codepoint = if (0xd800..=0xdbff).contains(&value) {
          if self.byte(0) != Some(b'\\') || !matches!(self.byte(1), Some(b'u' | b'U')) {
            return Err(invalid_surrogate(self.src, token_start));
          }
          let low_digit = if self.byte(1) == Some(b'u') { 4 } else { 8 };
          self.pos += 2;
          let low = self.read_escape_hex(low_digit, token_start)?;
          if !(0xdc00..=0xdfff).contains(&low) {
            return Err(invalid_surrogate(self.src, token_start));
          }
          0x1_0000 + ((value - 0xd800) << 10) + (low - 0xdc00)
        } else if (0xdc00..=0xdfff).contains(&value) {
          return Err(invalid_surrogate(self.src, token_start));
        } else {
          value
        };
        if codepoint == 0 {
          return Err(invalid_unicode(self.src, token_start));
        }
        match char::from_u32(codepoint) {
          Some(ch) => out.push(ch),
          None => return Err(invalid_unicode(self.src, token_start)),
        }
      }
      _ => {
        self.flush_escape_bytes(pending, out, token_start)?;
        let ch = self.src[self.pos..].chars().next().unwrap_or('\0');
        if ch == '\0' {
          return Err(invalid_unicode(self.src, token_start));
        }
        out.push(ch);
        self.pos += ch.len_utf8();
      }
    }
    Ok(())
  }

  /// Decodes buffered octal/hex bytes as UTF-8, rejecting NUL and invalid
  /// sequences.
  fn flush_escape_bytes(
    &self,
    pending: &mut Vec<u8>,
    out: &mut String,
    token_start: usize,
  ) -> Result<()> {
    if pending.is_empty() {
      return Ok(());
    }
    if pending.contains(&0) {
      pending.clear();
      return Err(invalid_unicode(self.src, token_start));
    }
    match str::from_utf8(pending) {
      Ok(text) => {
        out.push_str(text);
        pending.clear();
        Ok(())
      }
      Err(_) => {
        pending.clear();
        Err(invalid_unicode(self.src, token_start))
      }
    }
  }

  /// Reads exactly `digit` hexadecimal digits of an escape sequence.
  fn read_escape_hex(&mut self, digit: usize, token_start: usize) -> Result<u32> {
    let mut value = 0u32;
    for _ in 0..digit {
      let Some(digit) = self.byte(0).and_then(hex_val) else {
        return Err(invalid_unicode(self.src, token_start));
      };
      value = value * 16 + digit;
      self.pos += 1;
    }
    Ok(value)
  }

  /// Scans a `B'...'` or `X'...'` bit-string literal.
  fn scan_bit_string(
    &mut self,
    start: usize,
    kind: StrKind,
    message: &'static str,
  ) -> Result<TokenKind<'a>> {
    let content_start = start + 2;
    let Some(at) = memchr(b'\'', &self.raw[content_start..]).map(|at| content_start + at) else {
      return Err(Error::new(
        self.src,
        start,
        ErrorKind::Unterminated,
        message.to_owned(),
      ));
    };
    self.pos = at + 1;
    Ok(TokenKind::String {
      value: LocalHipStr::borrowed(&self.src[content_start..at]),
      kind,
    })
  }

  /// Scans `$n` parameters and `$tag$...$tag$` dollar-quoted strings.
  fn scan_dollar(&mut self, start: usize) -> Result<TokenKind<'a>> {
    if self.byte(1).is_some_and(|b| b.is_ascii_digit()) {
      self.pos += 1;
      let digit_start = self.pos;
      while self.byte(0).is_some_and(|b| b.is_ascii_digit()) {
        self.pos += 1;
      }
      if self.byte(0).is_some_and(is_ident_start) {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::BadNumber,
          "trailing junk after parameter".to_owned(),
        ));
      }
      let mut value = 0u64;
      for &digit in &self.raw[digit_start..self.pos] {
        value = value * 10 + u64::from(digit - b'0');
        if value > i32::MAX as u64 {
          return Err(Error::new(
            self.src,
            start,
            ErrorKind::BadNumber,
            "parameter number too large".to_owned(),
          ));
        }
      }
      return Ok(TokenKind::Param(value as u32));
    }

    let mut tag = start + 1;
    if self.raw.get(tag).is_some_and(|&b| is_ident_start(b)) {
      tag += 1;
      while self
        .raw
        .get(tag)
        .is_some_and(|&b| is_ident_start(b) || b.is_ascii_digit())
      {
        tag += 1;
      }
    }
    if self.raw.get(tag) != Some(&b'$') {
      return Err(Error::new(
        self.src,
        start,
        ErrorKind::Syntax,
        "syntax error at or near \"$\"".to_owned(),
      ));
    }
    let delim_end = tag + 1;
    let delim = &self.src[start..delim_end];
    let content_start = delim_end;
    let mut scan = content_start;
    loop {
      let Some(at) = memchr(b'$', &self.raw[scan..]).map(|at| scan + at) else {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::Unterminated,
          "unterminated dollar-quoted string".to_owned(),
        ));
      };
      if self.src[at..].starts_with(delim) {
        self.pos = at + delim.len();
        return Ok(TokenKind::String {
          value: LocalHipStr::borrowed(&self.src[content_start..at]),
          kind: StrKind::Standard,
        });
      }
      scan = at + 1;
    }
  }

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
        self.pos += 1;
        let name_start = self.pos + 1;
        let Some(at) = memchr(quote, &self.raw[name_start..]).map(|at| name_start + at) else {
          return Err(unterminated_string(self.src, self.pos - 1, quote));
        };
        self.pos = at + 1;
        Ok(TokenKind::NamedParam(LocalHipStr::borrowed(
          &self.src[name_start..at],
        )))
      }
      _ => {
        self.pos += 1;
        Ok(TokenKind::Colon)
      }
    }
  }

  /// Scans a numeric literal, rejecting the junk suffixes PostgreSQL rejects.
  fn scan_number(&mut self, start: usize) -> Result<TokenKind<'a>> {
    let mut float = self.raw[start] == b'.';
    if let Some(base) = match (self.raw[start], self.byte(1)) {
      (b'0', Some(b'x' | b'X')) => Some((16, NumKind::Hex, "invalid hexadecimal integer")),
      (b'0', Some(b'o' | b'O')) => Some((8, NumKind::Oct, "invalid octal integer")),
      (b'0', Some(b'b' | b'B')) => Some((2, NumKind::Bin, "invalid binary integer")),
      _ => None,
    } {
      return self.scan_radix(start, base.0, base.1, base.2);
    }

    self.pos = start;
    if self.raw[start] == b'.' {
      self.pos += 1;
    }
    self.scan_dec_digit();
    if self.byte(0) == Some(b'.') && self.byte(1) != Some(b'.') {
      float = true;
      self.pos += 1;
      self.scan_dec_digit();
    }
    if matches!(self.byte(0), Some(b'e' | b'E')) {
      float = true;
      self.pos += 1;
      if matches!(self.byte(0), Some(b'+' | b'-')) {
        self.pos += 1;
      }
      if !self.byte(0).is_some_and(|b| b.is_ascii_digit()) {
        return Err(trailing_junk(self.src, start));
      }
      self.scan_dec_digit();
    }
    self.check_number_junk(start)?;
    Ok(TokenKind::Number {
      text: &self.src[start..self.pos],
      kind: if float { NumKind::Float } else { NumKind::Int },
    })
  }

  /// Scans a base-prefixed integer such as `0xFF_FF`.
  fn scan_radix(
    &mut self,
    start: usize,
    base: u32,
    kind: NumKind,
    message: &'static str,
  ) -> Result<TokenKind<'a>> {
    self.pos = start + 2;
    let valid = |b: u8| match base {
      16 => b.is_ascii_hexdigit(),
      8 => (b'0'..=b'7').contains(&b),
      _ => matches!(b, b'0' | b'1'),
    };
    let mut digit_count = 0usize;
    loop {
      match self.byte(0) {
        Some(b) if valid(b) => {
          digit_count += 1;
          self.pos += 1;
        }
        Some(b'_') if self.byte(1).is_some_and(valid) => self.pos += 1,
        _ => break,
      }
    }
    if digit_count == 0 {
      return Err(Error::new(
        self.src,
        start,
        ErrorKind::BadNumber,
        message.to_owned(),
      ));
    }
    self.check_number_junk(start)?;
    Ok(TokenKind::Number {
      text: &self.src[start..self.pos],
      kind,
    })
  }

  /// Consumes `(_?digit)*` starting with an optional dot.
  fn scan_dec_digit(&mut self) {
    loop {
      match self.byte(0) {
        Some(b) if b.is_ascii_digit() => self.pos += 1,
        Some(b'_') if self.byte(1).is_some_and(|n| n.is_ascii_digit()) => self.pos += 1,
        _ => break,
      }
    }
  }

  /// Rejects an identifier glued to a numeric literal.
  fn check_number_junk(&self, start: usize) -> Result<()> {
    // A digit right after a radix or float literal is trailing junk too:
    // `0b102`, `0o78` and `1.2e3.4` must not split into two tokens.
    if self
      .byte(0)
      .is_some_and(|b| is_ident_start(b) || b.is_ascii_digit())
    {
      return Err(trailing_junk(self.src, start));
    }
    Ok(())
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

  /// Skips whitespace after a closing quote and reports newline continuation.
  ///
  /// Leaves `self.pos` after the skipped trivia when a continuation applies,
  /// otherwise leaves it untouched.
  fn continues_after(&mut self, quote_at: usize) -> Result<bool> {
    let Some((at, newline)) = self.try_string_continue(quote_at + 1) else {
      return Ok(false);
    };
    if !newline || self.raw.get(at) != Some(&b'\'') {
      return Ok(false);
    }
    self.pos = at + 1;
    Ok(true)
  }

  /// Looks ahead for `whitespace-with-newline` after a quote.
  fn try_string_continue(&self, mut at: usize) -> Option<(usize, bool)> {
    let mut newline = false;
    loop {
      match self.raw.get(at).copied() {
        Some(b' ' | b'\t' | 0x0b | 0x0c) => at += 1,
        Some(b'\n' | b'\r') => {
          newline = true;
          at += 1;
        }
        Some(b'-') if self.raw.get(at + 1) == Some(&b'-') => {
          at += 2;
          match memchr2(b'\n', b'\r', &self.raw[at..]) {
            Some(skip) => at += skip,
            None => return Some((self.raw.len(), newline)),
          }
        }
        Some(b'/') if self.raw.get(at + 1) == Some(&b'*') => {
          let mut depth = 1u32;
          at += 2;
          while depth > 0 {
            let skip = memchr2(b'*', b'/', &self.raw[at..])?;
            at += skip;
            match (self.raw[at], self.raw.get(at + 1).copied()) {
              (b'*', Some(b'/')) => {
                depth -= 1;
                at += 2;
              }
              (b'/', Some(b'*')) => {
                depth += 1;
                at += 2;
              }
              _ => at += 1,
            }
          }
        }
        _ => return Some((at, newline)),
      }
    }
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

/// Truncates at a UTF-8 boundary no longer than [`MAX_IDENT_LEN`].
fn truncate_byte(raw: &[u8]) -> &str {
  let mut end = raw.len().min(MAX_IDENT_LEN);
  while end > 0 && !is_char_boundary(raw, end) {
    end -= 1;
  }
  // SAFETY: the input is a valid UTF-8 slice and `end` was moved back onto a
  // character boundary, so the prefix is valid UTF-8.
  unsafe { str::from_utf8_unchecked(&raw[..end]) }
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

/// Whether `at` is a UTF-8 boundary in `raw`.
#[inline]
fn is_char_boundary(raw: &[u8], at: usize) -> bool {
  at == raw.len() || (raw[at] & 0b1100_0000) != 0b1000_0000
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
