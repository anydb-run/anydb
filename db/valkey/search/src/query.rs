//! Bounded lexer and recursive-descent parser for the `FT.SEARCH` grammar.

use core::mem::take;

use crate::error::{Error, Result};

/// Maximum query nesting depth.
pub const MAX_QUERY_DEPTH: usize = 64;
/// Maximum query token count.
pub const MAX_QUERY_TOKEN: usize = 1_024;
/// Maximum AST node count.
pub const MAX_QUERY_NODE: usize = 2_048;
/// Maximum raw query length in bytes.
pub const MAX_QUERY_LEN: usize = 16_384;
/// Maximum KNN result count.
pub const MAX_KNN_K: usize = 10_000;

/// Lower and upper bounds of one numeric range.
type RangeBound = (Option<Bound>, Option<Bound>);

/// Text match flavour under one optional field scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextKind {
  /// Exact normalized term.
  Term(Box<str>),
  /// Term prefix ending in `*`.
  Prefix(Box<str>),
  /// Exact phrase with preserved positions.
  Phrase(Box<str>),
}

/// One inclusive or exclusive numeric range bound.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bound {
  /// Bound value.
  pub value: f64,
  /// Whether the value itself matches.
  pub inclusive: bool,
}

/// Boolean query tree evaluated against one index.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryExpr {
  /// `*`: every indexed document.
  All,
  /// Text term, prefix or phrase, optionally field-scoped.
  Text {
    /// Field name, or `None` for every text field.
    field: Option<Box<str>>,
    /// Text match flavour.
    kind: TextKind,
  },
  /// Numeric range such as `@year:[2000 +inf]`.
  NumericRange {
    /// Numeric field.
    field: Box<str>,
    /// Lower bound.
    min: Option<Bound>,
    /// Upper bound.
    max: Option<Bound>,
  },
  /// Tag union such as `@color:{red|blue}`.
  TagAny {
    /// Tag field.
    field: Box<str>,
    /// Accepted tag values.
    tag_li: Vec<Box<str>>,
  },
  /// Every operand must match.
  And(Vec<Self>),
  /// At least one operand must match.
  Or(Vec<Self>),
  /// Operand must not match.
  Not(Box<Self>),
}

/// Hybrid KNN clause attached after `=>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnnClause {
  /// Maximum hits.
  pub k: usize,
  /// Vector field.
  pub field: Box<str>,
  /// Bound parameter name without the leading `$`.
  pub param: Box<str>,
  /// Optional score alias.
  pub alias: Option<Box<str>>,
  /// Optional HNSW search width.
  pub ef_runtime: Option<usize>,
}

/// Parsed query with its optional KNN stage.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedQuery {
  /// Boolean filter.
  pub filter: QueryExpr,
  /// Hybrid vector stage.
  pub knn: Option<KnnClause>,
}

impl ParsedQuery {
  /// Parses one query under the bounded grammar.
  pub fn parse(raw: &str) -> Result<Self> {
    if raw.len() > MAX_QUERY_LEN {
      return Err(Error::QuerySyntax(Box::from("query is too long")));
    }
    let token_li = lex(raw)?;
    if token_li.is_empty() {
      return Err(Error::QuerySyntax(Box::from("empty query")));
    }
    let mut parser = Parser {
      token_li,
      pos: 0,
      depth: 0,
      node_cnt: 0,
    };
    let filter = parser.parse_or()?;
    let knn = if parser.peek_is_arrow() {
      parser.bump();
      Some(parser.parse_knn()?)
    } else {
      None
    };
    if parser.pos != parser.token_li.len() {
      return Err(Error::QuerySyntax(Box::from("trailing query input")));
    }
    Ok(Self { filter, knn })
  }
}

/// Applies a field scope to every unscoped text leaf of a parenthesized group.
fn scope_expr(expr: QueryExpr, field: &str) -> QueryExpr {
  match expr {
    QueryExpr::Text { field: None, kind } => QueryExpr::Text {
      field: Some(Box::from(field)),
      kind,
    },
    QueryExpr::And(item_li) => QueryExpr::And(
      item_li
        .into_iter()
        .map(|item| scope_expr(item, field))
        .collect(),
    ),
    QueryExpr::Or(item_li) => QueryExpr::Or(
      item_li
        .into_iter()
        .map(|item| scope_expr(item, field))
        .collect(),
    ),
    QueryExpr::Not(inner) => QueryExpr::Not(Box::new(scope_expr(*inner, field))),
    other => other,
  }
}

/// One lexical token.
#[derive(Debug, Clone, PartialEq)]
enum Token {
  LParen,
  RParen,
  LBracket,
  RBracket,
  LBrace,
  RBrace,
  Colon,
  Pipe,
  Star,
  Minus,
  Plus,
  Arrow,
  Word(Box<str>),
  Prefix(Box<str>),
  Quoted(Box<str>),
}

/// Appends one tag word, separated from a preceding word by a space.
fn push_tag_part(current: &mut String, text: &str, glue: bool) {
  if !glue && !current.is_empty() {
    current.push(' ');
  }
  current.push_str(text);
}

/// Appends one literal tag punctuation char and glues the next word to it.
fn push_tag_punct(current: &mut String, ch: char, glue: &mut bool) {
  current.push(ch);
  *glue = true;
}

fn lex(raw: &str) -> Result<Vec<Token>> {
  let char_li: Vec<char> = raw.chars().collect();
  let mut token_li = Vec::new();
  let mut pos = 0_usize;
  while pos < char_li.len() {
    let ch = char_li[pos];
    if ch.is_whitespace() {
      pos += 1;
      continue;
    }
    if token_li.len() >= MAX_QUERY_TOKEN {
      return Err(Error::QueryTokenLimit);
    }
    let token = match ch {
      '(' => {
        pos += 1;
        Token::LParen
      }
      ')' => {
        pos += 1;
        Token::RParen
      }
      '[' => {
        pos += 1;
        Token::LBracket
      }
      ']' => {
        pos += 1;
        Token::RBracket
      }
      '{' => {
        pos += 1;
        Token::LBrace
      }
      '}' => {
        pos += 1;
        Token::RBrace
      }
      ':' => {
        pos += 1;
        Token::Colon
      }
      '|' => {
        pos += 1;
        Token::Pipe
      }
      '*' => {
        pos += 1;
        Token::Star
      }
      '-' => {
        pos += 1;
        Token::Minus
      }
      '+' => {
        pos += 1;
        Token::Plus
      }
      '=' if char_li.get(pos + 1) == Some(&'>') => {
        pos += 2;
        Token::Arrow
      }
      '"' => {
        pos += 1;
        let mut out = String::new();
        let mut closed = false;
        while pos < char_li.len() {
          let current = char_li[pos];
          pos += 1;
          if current == '"' {
            closed = true;
            break;
          }
          if current == '\\' {
            if let Some(escaped) = char_li.get(pos) {
              out.push(*escaped);
              pos += 1;
            }
          } else {
            out.push(current);
          }
        }
        if !closed {
          return Err(Error::QuerySyntax(Box::from("unterminated phrase")));
        }
        Token::Quoted(Box::from(out))
      }
      _ => {
        let mut out = String::new();
        let mut prefix = false;
        while pos < char_li.len() {
          let current = char_li[pos];
          // A backslash escapes the next character outside quotes too, so a
          // tag label can carry `|`, `}`, or other separators literally.
          if current == '\\' {
            pos += 1;
            match char_li.get(pos) {
              Some(escaped) => {
                out.push(*escaped);
                pos += 1;
              }
              None => out.push('\\'),
            }
            continue;
          }
          if current.is_whitespace()
            || matches!(current, '(' | ')' | '[' | ']' | '{' | '}' | ':' | '|' | '"')
            || (current == '=' && char_li.get(pos + 1) == Some(&'>'))
          {
            break;
          }
          if current == '*' {
            let next = char_li.get(pos + 1);
            let ends_here = next.is_none_or(|next| {
              next.is_whitespace()
                || matches!(next, '(' | ')' | '[' | ']' | '{' | '}' | ':' | '|' | '"')
            });
            if !ends_here {
              return Err(Error::QuerySyntax(Box::from(
                "wildcard is only allowed at the end of a term",
              )));
            }
            pos += 1;
            prefix = true;
            break;
          }
          out.push(current);
          pos += 1;
        }
        if out.is_empty() && !prefix {
          return Err(Error::QuerySyntax(Box::from("unexpected character")));
        }
        if prefix {
          if out.is_empty() {
            return Err(Error::QuerySyntax(Box::from("empty prefix")));
          }
          Token::Prefix(Box::from(out))
        } else {
          Token::Word(Box::from(out))
        }
      }
    };
    token_li.push(token);
  }
  Ok(token_li)
}

struct Parser {
  token_li: Vec<Token>,
  pos: usize,
  depth: usize,
  node_cnt: usize,
}

impl Parser {
  fn peek(&self) -> Option<&Token> {
    self.token_li.get(self.pos)
  }

  fn bump(&mut self) -> Option<Token> {
    let token = self.token_li.get(self.pos).cloned();
    if token.is_some() {
      self.pos += 1;
    }
    token
  }

  fn peek_is_arrow(&self) -> bool {
    matches!(self.peek(), Some(Token::Arrow))
  }

  fn word_is(&self, expected: &str) -> bool {
    matches!(self.peek(), Some(Token::Word(word)) if word.as_ref() == expected)
  }

  fn node(&mut self) -> Result<()> {
    self.node_cnt += 1;
    if self.node_cnt > MAX_QUERY_NODE {
      return Err(Error::QueryTokenLimit);
    }
    Ok(())
  }

  fn enter(&mut self) -> Result<()> {
    self.depth += 1;
    if self.depth > MAX_QUERY_DEPTH {
      return Err(Error::QueryDepth);
    }
    Ok(())
  }

  fn leave(&mut self) {
    self.depth = self.depth.saturating_sub(1);
  }

  fn parse_or(&mut self) -> Result<QueryExpr> {
    self.enter()?;
    let first = self.parse_and()?;
    let mut item_li = vec![first];
    loop {
      if matches!(self.peek(), Some(Token::Pipe)) || self.word_is("OR") {
        self.bump();
        item_li.push(self.parse_and()?);
      } else {
        break;
      }
    }
    self.leave();
    if item_li.len() == 1 {
      item_li
        .pop()
        .ok_or_else(|| Error::QuerySyntax(Box::from("empty OR")))
    } else {
      self.node()?;
      Ok(QueryExpr::Or(item_li))
    }
  }

  fn parse_and(&mut self) -> Result<QueryExpr> {
    let first = self.parse_unary()?;
    let mut item_li = vec![first];
    loop {
      if self.word_is("AND") {
        self.bump();
        item_li.push(self.parse_unary()?);
      } else if self.starts_primary() {
        item_li.push(self.parse_unary()?);
      } else {
        break;
      }
    }
    if item_li.len() == 1 {
      item_li
        .pop()
        .ok_or_else(|| Error::QuerySyntax(Box::from("empty AND")))
    } else {
      self.node()?;
      Ok(QueryExpr::And(item_li))
    }
  }

  fn starts_primary(&self) -> bool {
    match self.peek() {
      Some(Token::LParen | Token::Star | Token::Quoted(_) | Token::Minus | Token::Prefix(_)) => {
        true
      }
      Some(Token::Word(word)) => word.as_ref() != "AND" && word.as_ref() != "OR",
      _ => false,
    }
  }

  fn parse_unary(&mut self) -> Result<QueryExpr> {
    if self.word_is("NOT") || matches!(self.peek(), Some(Token::Minus)) {
      self.bump();
      self.enter()?;
      let inner = self.parse_unary()?;
      self.leave();
      self.node()?;
      Ok(QueryExpr::Not(Box::new(inner)))
    } else {
      self.parse_primary()
    }
  }

  fn parse_primary(&mut self) -> Result<QueryExpr> {
    match self.bump() {
      Some(Token::LParen) => {
        self.enter()?;
        let inner = self.parse_or()?;
        self.leave();
        match self.bump() {
          Some(Token::RParen) => Ok(inner),
          _ => Err(Error::QuerySyntax(Box::from("missing closing parenthesis"))),
        }
      }
      Some(Token::Star) => {
        self.node()?;
        Ok(QueryExpr::All)
      }
      Some(Token::Quoted(text)) => {
        self.node()?;
        Ok(QueryExpr::Text {
          field: None,
          kind: TextKind::Phrase(text),
        })
      }
      Some(Token::Prefix(prefix)) => {
        self.node()?;
        Ok(QueryExpr::Text {
          field: None,
          kind: TextKind::Prefix(prefix),
        })
      }
      Some(Token::Word(word)) => self.parse_word(word),
      _ => Err(Error::QuerySyntax(Box::from("unexpected token"))),
    }
  }

  fn parse_word(&mut self, word: Box<str>) -> Result<QueryExpr> {
    if let Some(field) = word.strip_prefix('@') {
      if field.is_empty() {
        return Err(Error::QuerySyntax(Box::from("empty field name")));
      }
      match self.bump() {
        Some(Token::Colon) => self.parse_scoped(Box::from(field)),
        _ => Err(Error::QuerySyntax(Box::from("field name requires `:`"))),
      }
    } else if word.as_ref() == "AND" || word.as_ref() == "OR" || word.as_ref() == "NOT" {
      Err(Error::QuerySyntax(Box::from("dangling boolean operator")))
    } else {
      self.node()?;
      Ok(QueryExpr::Text {
        field: None,
        kind: TextKind::Term(word),
      })
    }
  }

  fn parse_scoped(&mut self, field: Box<str>) -> Result<QueryExpr> {
    match self.peek() {
      Some(Token::LBracket) => {
        let (min, max) = self.parse_range()?;
        self.node()?;
        Ok(QueryExpr::NumericRange { field, min, max })
      }
      Some(Token::LParen) => {
        self.bump();
        self.enter()?;
        let inner = self.parse_or()?;
        self.leave();
        match self.bump() {
          Some(Token::RParen) => Ok(scope_expr(inner, &field)),
          _ => Err(Error::QuerySyntax(Box::from(
            "missing closing field parenthesis",
          ))),
        }
      }
      Some(Token::LBrace) => {
        self.bump();
        let tag_li = self.parse_tag_li()?;
        self.node()?;
        Ok(QueryExpr::TagAny { field, tag_li })
      }
      Some(Token::Quoted(_)) => match self.bump() {
        Some(Token::Quoted(text)) => {
          self.node()?;
          Ok(QueryExpr::Text {
            field: Some(field),
            kind: TextKind::Phrase(text),
          })
        }
        _ => Err(Error::QuerySyntax(Box::from("invalid phrase field"))),
      },
      Some(Token::Prefix(_)) => match self.bump() {
        Some(Token::Prefix(prefix)) => {
          self.node()?;
          Ok(QueryExpr::Text {
            field: Some(field),
            kind: TextKind::Prefix(prefix),
          })
        }
        _ => Err(Error::QuerySyntax(Box::from("invalid field prefix"))),
      },
      Some(Token::Word(_)) => match self.bump() {
        Some(Token::Word(word)) => {
          self.node()?;
          Ok(QueryExpr::Text {
            field: Some(field),
            kind: TextKind::Term(word),
          })
        }
        _ => Err(Error::QuerySyntax(Box::from("invalid field value"))),
      },
      Some(Token::Star) => Err(Error::QuerySyntax(Box::from("empty field prefix"))),
      _ => Err(Error::QuerySyntax(Box::from("missing field value"))),
    }
  }

  fn parse_range(&mut self) -> Result<RangeBound> {
    match self.bump() {
      Some(Token::LBracket) => {}
      _ => return Err(Error::QuerySyntax(Box::from("numeric range requires `[`"))),
    }
    let min = self.parse_bound()?;
    let max = self.parse_bound()?;
    let close_exclusive = match self.bump() {
      Some(Token::RBracket) => false,
      Some(Token::RParen) => true,
      _ => return Err(Error::QuerySyntax(Box::from("unterminated numeric range"))),
    };
    let mut max = max;
    if let Some(max) = max.as_mut()
      && close_exclusive
    {
      max.inclusive = false;
    }
    Ok((min, max))
  }

  fn parse_bound(&mut self) -> Result<Option<Bound>> {
    let explicit_exclusive = matches!(self.peek(), Some(Token::LParen));
    if explicit_exclusive {
      self.bump();
    }
    let sign = match self.peek() {
      Some(Token::Minus) => {
        self.bump();
        -1.0
      }
      Some(Token::Plus) => {
        self.bump();
        1.0
      }
      _ => 1.0,
    };
    let word = match self.bump() {
      Some(Token::Word(word)) => word,
      _ => return Err(Error::QuerySyntax(Box::from("missing numeric bound"))),
    };
    let value = if word.eq_ignore_ascii_case("inf") {
      sign * f64::INFINITY
    } else {
      let value = word
        .parse::<f64>()
        .map_err(|_| Error::QuerySyntax(Box::from("invalid numeric bound")))?;
      if !value.is_finite() {
        return Err(Error::QuerySyntax(Box::from("non-finite numeric bound")));
      }
      sign * value
    };
    Ok(Some(Bound {
      value,
      inclusive: !explicit_exclusive,
    }))
  }

  fn parse_tag_li(&mut self) -> Result<Vec<Box<str>>> {
    let mut tag_li = Vec::new();
    let mut current = String::new();
    // Punctuation glues the next tag word to the current label.
    let mut glue = false;
    loop {
      match self.bump() {
        Some(Token::RBrace) => {
          if !current.is_empty() {
            tag_li.push(Box::from(take(&mut current)));
          }
          break;
        }
        Some(Token::Pipe) => {
          if !current.is_empty() {
            tag_li.push(Box::from(take(&mut current)));
          }
          glue = false;
        }
        Some(Token::Word(word)) => {
          push_tag_part(&mut current, &word, glue);
          glue = false;
        }
        Some(Token::Prefix(word)) => {
          push_tag_part(&mut current, &word, glue);
          current.push('*');
          glue = false;
        }
        Some(Token::Quoted(word)) => {
          push_tag_part(&mut current, &word, glue);
          glue = false;
        }
        Some(Token::Minus) => push_tag_punct(&mut current, '-', &mut glue),
        Some(Token::Plus) => push_tag_punct(&mut current, '+', &mut glue),
        Some(Token::Colon) => push_tag_punct(&mut current, ':', &mut glue),
        Some(Token::Star) => push_tag_punct(&mut current, '*', &mut glue),
        Some(Token::LParen) => push_tag_punct(&mut current, '(', &mut glue),
        Some(Token::RParen) => push_tag_punct(&mut current, ')', &mut glue),
        Some(Token::LBracket) => push_tag_punct(&mut current, '[', &mut glue),
        Some(Token::RBracket) => push_tag_punct(&mut current, ']', &mut glue),
        _ => return Err(Error::QuerySyntax(Box::from("unterminated tag union"))),
      }
    }
    if tag_li.is_empty() {
      return Err(Error::QuerySyntax(Box::from("empty tag union")));
    }
    Ok(tag_li)
  }

  fn parse_knn(&mut self) -> Result<KnnClause> {
    match self.bump() {
      Some(Token::LBracket) => {}
      _ => return Err(Error::QuerySyntax(Box::from("KNN requires `[`"))),
    }
    match self.bump() {
      Some(Token::Word(word)) if word.eq_ignore_ascii_case("KNN") => {}
      _ => return Err(Error::QuerySyntax(Box::from("expected KNN"))),
    }
    let k = match self.bump() {
      Some(Token::Word(word)) => word
        .parse::<usize>()
        .map_err(|_| Error::QuerySyntax(Box::from("invalid KNN k")))?,
      _ => return Err(Error::QuerySyntax(Box::from("missing KNN k"))),
    };
    if k == 0 || k > MAX_KNN_K {
      return Err(Error::QuerySyntax(Box::from("KNN k out of range")));
    }
    let field = match self.bump() {
      Some(Token::Word(word)) => match word.strip_prefix('@') {
        Some(field) if !field.is_empty() => Box::from(field),
        _ => return Err(Error::QuerySyntax(Box::from("KNN requires a vector field"))),
      },
      _ => return Err(Error::QuerySyntax(Box::from("missing KNN vector field"))),
    };
    let param = match self.bump() {
      Some(Token::Word(word)) => match word.strip_prefix('$') {
        Some(param) if !param.is_empty() => Box::from(param),
        _ => {
          return Err(Error::QuerySyntax(Box::from(
            "KNN requires a `$` parameter",
          )));
        }
      },
      _ => return Err(Error::QuerySyntax(Box::from("missing KNN parameter"))),
    };
    let mut alias = None;
    let mut ef_runtime = None;
    loop {
      match self.peek() {
        Some(Token::RBracket) => {
          self.bump();
          break;
        }
        Some(Token::Word(word)) if word.eq_ignore_ascii_case("AS") => {
          self.bump();
          match self.bump() {
            Some(Token::Word(name)) if !name.is_empty() => alias = Some(name),
            _ => return Err(Error::QuerySyntax(Box::from("AS requires an alias"))),
          }
        }
        Some(Token::Word(word)) if word.eq_ignore_ascii_case("EF_RUNTIME") => {
          self.bump();
          match self.bump() {
            Some(Token::Word(value)) => {
              ef_runtime = Some(
                value
                  .parse::<usize>()
                  .map_err(|_| Error::QuerySyntax(Box::from("invalid EF_RUNTIME")))?,
              );
            }
            _ => return Err(Error::QuerySyntax(Box::from("EF_RUNTIME requires a value"))),
          }
        }
        _ => return Err(Error::QuerySyntax(Box::from("invalid KNN attribute"))),
      }
    }
    Ok(KnnClause {
      k,
      field,
      param,
      alias,
      ef_runtime,
    })
  }
}
