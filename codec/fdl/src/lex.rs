//! Single-pass hand-written lexer for the Apache Fory IDL grammar.

use crate::{
  ast::Span,
  error::{Error, ErrorKind, Result},
};

/// Token produced by [`Lexer`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct Token<'a> {
  pub kind: TokenKind<'a>,
  pub span: Span,
}

/// Lexical token kind.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum TokenKind<'a> {
  Ident(&'a str),
  Int(i64),
  Str(&'a str),
  Punct(Punct),
  Eof,
}

impl TokenKind<'_> {
  pub(crate) fn describe(self) -> String {
    match self {
      Self::Ident(name) => format!("identifier `{name}`"),
      Self::Int(value) => format!("integer `{value}`"),
      Self::Str(value) => format!("string \"{value}\""),
      Self::Punct(punct) => format!("`{}`", punct.as_char()),
      Self::Eof => "end of file".to_string(),
    }
  }
}

/// Punctuation characters used by the grammar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Punct {
  LBrace,
  RBrace,
  LParen,
  RParen,
  LAngle,
  RAngle,
  LBracket,
  RBracket,
  Comma,
  Semi,
  Eq,
  Dot,
  Minus,
}

impl Punct {
  pub(crate) const fn as_char(self) -> char {
    match self {
      Self::LBrace => '{',
      Self::RBrace => '}',
      Self::LParen => '(',
      Self::RParen => ')',
      Self::LAngle => '<',
      Self::RAngle => '>',
      Self::LBracket => '[',
      Self::RBracket => ']',
      Self::Comma => ',',
      Self::Semi => ';',
      Self::Eq => '=',
      Self::Dot => '.',
      Self::Minus => '-',
    }
  }
}

/// Streaming lexer over one source string.
pub(crate) struct Lexer<'a> {
  src: &'a str,
  pos: usize,
  line: u32,
  col: u32,
}

impl<'a> Lexer<'a> {
  pub(crate) fn new(src: &'a str) -> Self {
    // A UTF-8 BOM is invisible and must not shift the first token's column.
    let pos = if src.starts_with('\u{feff}') {
      '\u{feff}'.len_utf8()
    } else {
      0
    };
    Self {
      src,
      pos,
      line: 1,
      col: 1,
    }
  }

  fn rest(&self) -> &'a str {
    &self.src[self.pos..]
  }

  fn peek(&self) -> Option<char> {
    self.rest().chars().next()
  }

  fn peek_second(&self) -> Option<char> {
    self.rest().chars().nth(1)
  }

  fn bump(&mut self) -> Option<char> {
    let ch = self.peek()?;
    self.pos += ch.len_utf8();
    if ch == '\n' {
      self.line += 1;
      self.col = 1;
    } else {
      self.col += 1;
    }
    Some(ch)
  }

  pub(crate) fn span(&self) -> Span {
    Span {
      line: self.line,
      col: self.col,
    }
  }

  pub(crate) fn error(&self, kind: ErrorKind, span: Span) -> Error {
    Error::new(kind, span, self.src)
  }

  /// Skips whitespace and comments, then produces the next token.
  pub(crate) fn next_token(&mut self) -> Result<Token<'a>> {
    loop {
      let Some(ch) = self.peek() else {
        return Ok(Token {
          kind: TokenKind::Eof,
          span: self.span(),
        });
      };
      if ch.is_whitespace() {
        self.bump();
        continue;
      }
      if ch != '/' {
        break;
      }
      match self.peek_second() {
        Some('/') => {
          self.bump();
          self.bump();
          while let Some(next) = self.peek() {
            if next == '\n' {
              break;
            }
            self.bump();
          }
        }
        Some('*') => {
          let start = self.span();
          self.bump();
          self.bump();
          self.skip_block_comment(start)?;
        }
        _ => break,
      }
    }

    let start = self.span();
    let ch = self.peek().unwrap_or('\0');
    match ch {
      '{' => self.punct(start, Punct::LBrace),
      '}' => self.punct(start, Punct::RBrace),
      '(' => self.punct(start, Punct::LParen),
      ')' => self.punct(start, Punct::RParen),
      '<' => self.punct(start, Punct::LAngle),
      '>' => self.punct(start, Punct::RAngle),
      '[' => self.punct(start, Punct::LBracket),
      ']' => self.punct(start, Punct::RBracket),
      ',' => self.punct(start, Punct::Comma),
      ';' => self.punct(start, Punct::Semi),
      '=' => self.punct(start, Punct::Eq),
      '.' => self.punct(start, Punct::Dot),
      '-' => self.punct(start, Punct::Minus),
      '"' | '\'' => self.string(start, ch),
      ch if ch.is_ascii_digit() => self.int(start),
      ch if ch.is_ascii_alphabetic() || ch == '_' => Ok(self.ident(start)),
      ch => {
        self.bump();
        Err(self.error(ErrorKind::UnexpectedChar(ch), start))
      }
    }
  }

  fn token(&self, kind: TokenKind<'a>, span: Span) -> Token<'a> {
    Token { kind, span }
  }

  fn punct(&mut self, span: Span, punct: Punct) -> Result<Token<'a>> {
    self.bump();
    Ok(self.token(TokenKind::Punct(punct), span))
  }

  fn skip_block_comment(&mut self, start: Span) -> Result<()> {
    let mut prev = '\0';
    while let Some(ch) = self.bump() {
      if prev == '*' && ch == '/' {
        return Ok(());
      }
      prev = ch;
    }
    Err(self.error(ErrorKind::UnterminatedComment, start))
  }

  fn string(&mut self, span: Span, quote: char) -> Result<Token<'a>> {
    self.bump();
    let inner_lo = self.pos;
    loop {
      match self.bump() {
        None => return Err(self.error(ErrorKind::UnterminatedString, span)),
        Some('\\') => {
          if self.bump().is_none() {
            return Err(self.error(ErrorKind::UnterminatedString, span));
          }
        }
        Some(ch) if ch == quote => break,
        Some(_) => {}
      }
    }
    let inner_hi = self.pos - quote.len_utf8();
    Ok(Token {
      kind: TokenKind::Str(&self.src[inner_lo..inner_hi]),
      span,
    })
  }

  fn int(&mut self, span: Span) -> Result<Token<'a>> {
    let lo = self.pos;
    while matches!(self.peek(), Some(ch) if ch.is_ascii_digit()) {
      self.bump();
    }
    let text = &self.src[lo..self.pos];
    let value = text
      .parse::<i64>()
      .map_err(|_| self.error(ErrorKind::IntOutOfRange, span))?;
    Ok(self.token(TokenKind::Int(value), span))
  }

  fn ident(&mut self, span: Span) -> Token<'a> {
    let lo = self.pos;
    while matches!(self.peek(), Some(ch) if ch.is_ascii_alphanumeric() || ch == '_') {
      self.bump();
    }
    Token {
      kind: TokenKind::Ident(&self.src[lo..self.pos]),
      span,
    }
  }
}
