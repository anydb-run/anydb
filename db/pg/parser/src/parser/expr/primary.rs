//! Prefix expression forms: CASE, CAST, EXISTS, ARRAY, ROW and parentheses.

use smallvec::SmallVec;

use super::Parser;
use crate::{
  Expr, ExprAstId, Node, NodeId, NodeList, WhenClause,
  error::{ErrorKind, Result},
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses `CASE [...] WHEN ... THEN ... END`.
  pub(super) fn parse_case(&mut self, start: u32) -> Result<ExprAstId> {
    self.expect_kw(word::CASE)?;
    let operand = if self.is_kw(word::WHEN) {
      None
    } else {
      Some(self.parse_expr()?)
    };
    let mut when_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    while self.is_kw(word::WHEN) {
      let when_start = self.cur.span.start();
      self.bump()?;
      let when = self.parse_expr()?;
      self.expect_kw(word::THEN)?;
      let then = self.parse_expr()?;
      let span = self.span_from(when_start);
      when_li.push(self.arena.push(Node::When(WhenClause { when, then, span })));
    }
    let else_expr = if self.eat_kw(word::ELSE)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.expect_kw(word::END)?;
    let when_li = self.arena.push_list(when_li);
    Ok(self.arena.push_expr(Expr::Case {
      operand,
      when_li,
      else_expr,
      span: self.span_from(start),
    }))
  }

  /// Parses `CAST(expr AS type)`.
  pub(super) fn parse_cast(&mut self, start: u32) -> Result<ExprAstId> {
    self.expect_kw(word::CAST)?;
    self.expect_tag(Tag::LParen)?;
    let expr = self.parse_expr()?;
    self.expect_kw(word::AS)?;
    let type_name = self.parse_type_name()?;
    self.expect_tag(Tag::RParen)?;
    Ok(self.arena.push_expr(Expr::Cast {
      expr,
      type_name,
      span: self.span_from(start),
    }))
  }

  /// Parses `EXISTS (subquery)`.
  pub(super) fn parse_exists(&mut self, start: u32) -> Result<ExprAstId> {
    self.expect_kw(word::EXISTS)?;
    self.expect_tag(Tag::LParen)?;
    let query = self.parse_select_stmt_id()?;
    self.expect_tag(Tag::RParen)?;
    Ok(self.arena.push_expr(Expr::Exists {
      query,
      negated: false,
      span: self.span_from(start),
    }))
  }

  /// Parses a bracket array constructor such as `[[1, 2], [3, 4]]`.
  pub(super) fn parse_array_literal(&mut self, start: u32) -> Result<ExprAstId> {
    self.expect_tag(Tag::LBracket)?;
    let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    if !self.eat_tag(Tag::RBracket)? {
      loop {
        element_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RBracket)?;
    }
    let element_li = self.arena.push_list(element_li);
    Ok(self.arena.push_expr(Expr::Array {
      element_li,
      query: None,
      span: self.span_from(start),
    }))
  }

  /// Whether the current keyword is a value-like keyword usable as an
  /// expression without parentheses.
  pub(super) fn is_value_keyword(&self) -> bool {
    matches!(
      self.current_keyword_text(),
      Some(
        "current_date"
          | "current_time"
          | "current_timestamp"
          | "localtime"
          | "localtimestamp"
          | "current_role"
          | "current_user"
          | "session_user"
          | "system_user"
          | "user"
          | "current_catalog"
          | "current_schema"
      )
    )
  }

  /// Current keyword spelling when the current token is a keyword.
  fn current_keyword_text(&self) -> Option<&'static str> {
    match self.cur.kind {
      TokenKind::Keyword { text, .. } => Some(text),
      _ => None,
    }
  }

  /// Whether the parsed name can introduce a `type(modifier) 'literal'` form.
  pub(super) fn is_type_literal_name(&self, part_li: &[NodeId]) -> bool {
    let Some(&id) = part_li.first() else {
      return false;
    };
    let Node::Ident(ident) = self.arena.node(id) else {
      return false;
    };
    let name = ident.as_str();
    matches!(
      name,
      "interval"
        | "time"
        | "timestamp"
        | "timetz"
        | "timestamptz"
        | "bit"
        | "varbit"
        | "char"
        | "character"
        | "varchar"
        | "numeric"
        | "decimal"
        | "float"
        | "real"
        | "double"
    ) || super::super::resolve_type(name).is_some()
  }

  /// Whether the current token continues a multi-word type name.
  pub(super) fn is_type_continuation(&self) -> bool {
    match &self.cur.kind {
      TokenKind::Keyword { text, .. } => matches!(
        *text,
        "with" | "without" | "time" | "zone" | "precision" | "varying" | "national" | "character"
      ),
      TokenKind::Ident {
        name,
        quoted: false,
      } => matches!(
        name.as_str(),
        "with" | "without" | "time" | "zone" | "precision" | "varying" | "national" | "character"
      ),
      _ => false,
    }
  }

  /// Attempts to parse `( typmod )` followed by a string literal as a typed literal.
  /// Token-level lookahead: whether `name(...)` is followed by a string
  /// literal, i.e. whether it is a typed literal rather than a function call.
  ///
  /// This skips the speculative AST parse that would otherwise reparse every
  /// nested argument and degrade to exponential time.
  pub(super) fn type_literal_follows_string(&mut self) -> Result<bool> {
    let save = self.snapshot();
    let mut depth = 0i32;
    let follows = loop {
      match self.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => {
          depth -= 1;
          if depth == 0 {
            self.bump()?;
            while self.is_type_continuation() {
              self.bump()?;
            }
            break self.tag() == Tag::String;
          }
        }
        Tag::Eof | Tag::Semicolon => break false,
        _ => {}
      }
      self.bump()?;
    };
    self.restore(save)?;
    Ok(follows)
  }

  pub(super) fn try_type_literal(
    &mut self,
    part_li: SmallVec<[NodeId; 4]>,
    start: u32,
  ) -> Result<Option<NodeId>> {
    self.expect_tag(Tag::LParen)?;
    let mut typmod_li: SmallVec<[NodeId; 2]> = SmallVec::new();
    if !self.eat_tag(Tag::RParen)? {
      loop {
        typmod_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    let mut part_li = part_li;
    while self.is_type_continuation() {
      let part = self.parse_ident_any()?;
      part_li.push(self.arena.push_ident(part));
    }
    if self.tag() != Tag::String {
      return Ok(None);
    }
    let name = self.arena.push_list(part_li);
    let typmod_li = self.arena.push_list(typmod_li);
    Ok(Some(self.push_type(
      name,
      typmod_li,
      0,
      self.span_from(start),
    )))
  }

  /// Consumes interval field qualifiers after a typed literal.
  ///
  /// Returns the first unit so `INTERVAL '5' DAY` can keep its meaning when the
  /// literal is later parsed.
  pub(super) fn skip_interval_unit_li(&mut self) -> Result<Option<&'static str>> {
    let mut first = None;
    loop {
      let text = match &self.cur.kind {
        TokenKind::Keyword { text, .. } => *text,
        TokenKind::Ident {
          name,
          quoted: false,
        } => name.as_str(),
        _ => return Ok(first),
      };
      let unit = match text {
        "year" | "years" => Some("years"),
        "month" | "months" => Some("months"),
        "day" | "days" => Some("days"),
        "hour" | "hours" => Some("hours"),
        "minute" | "minutes" => Some("minutes"),
        "second" | "seconds" => Some("seconds"),
        "to" => None,
        _ => return Ok(first),
      };
      if first.is_none() {
        first = unit;
      }
      self.bump()?;
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
    }
  }

  /// Whether the current keyword is `ANY`, `ALL` or `SOME`.
  pub(super) fn is_quantifier(&self) -> bool {
    self.is_kw(word::ANY) || self.is_kw(word::ALL) || self.is_kw(word::SOME)
  }

  /// Parses `ANY (expr)`, `ALL (array)` and `SOME (subquery)`.
  pub(super) fn parse_quantified(&mut self, start: u32) -> Result<ExprAstId> {
    let name_text = match self.cur.kind {
      TokenKind::Keyword { text, .. } => text,
      _ => return Err(self.unexpected()),
    };
    let name = self.push_word_ident(name_text);
    self.bump()?;
    self.expect_tag(Tag::LParen)?;
    let arg = if self.starts_query() {
      let arg_start = self.cur.span.start();
      let query = self.parse_select_stmt_id()?;
      self.arena.push_expr(Expr::Subquery {
        query,
        span: self.span_from(arg_start),
      })
    } else {
      self.parse_expr()?
    };
    self.expect_tag(Tag::RParen)?;
    let name_li = self.arena.push_list([name]);
    let arg_li = self.arena.push_list([arg.node()]);
    Ok(self.arena.push_expr(Expr::Func {
      name: name_li,
      arg_li,
      distinct: false,
      variadic: false,
      order_li: NodeList::EMPTY,
      filter: None,
      over: None,
      span: self.span_from(start),
    }))
  }

  /// Parses `ARRAY[...]` and `ARRAY(subquery)`.
  pub(super) fn parse_array(&mut self, start: u32) -> Result<ExprAstId> {
    self.expect_kw(word::ARRAY)?;
    if self.eat_tag(Tag::LBracket)? {
      let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
      if !self.eat_tag(Tag::RBracket)? {
        loop {
          element_li.push(self.parse_expr()?.node());
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RBracket)?;
      }
      let element_li = self.arena.push_list(element_li);
      return Ok(self.arena.push_expr(Expr::Array {
        element_li,
        query: None,
        span: self.span_from(start),
      }));
    }
    self.expect_tag(Tag::LParen)?;
    let query = self.parse_select_stmt_id()?;
    self.expect_tag(Tag::RParen)?;
    Ok(self.arena.push_expr(Expr::Array {
      element_li: NodeList::EMPTY,
      query: Some(query),
      span: self.span_from(start),
    }))
  }

  /// Parses `ROW(...)`.
  pub(super) fn parse_row(&mut self, start: u32) -> Result<ExprAstId> {
    self.expect_kw(word::ROW)?;
    self.expect_tag(Tag::LParen)?;
    let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    if !self.eat_tag(Tag::RParen)? {
      loop {
        element_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    let element_li = self.arena.push_list(element_li);
    Ok(self.arena.push_expr(Expr::Row {
      element_li,
      span: self.span_from(start),
    }))
  }

  /// Parses a parenthesized expression, row constructor or subquery.
  pub(super) fn parse_parenthesized(&mut self, start: u32) -> Result<ExprAstId> {
    self.bump()?;
    if self.tag() == Tag::LParen {
      let save = self.snapshot();
      let attempt = self.parse_select_stmt_id().and_then(|query| {
        self.expect_tag(Tag::RParen)?;
        Ok(query)
      });
      match attempt {
        Ok(query) => {
          return Ok(self.arena.push_expr(Expr::Subquery {
            query,
            span: self.span_from(start),
          }));
        }
        Err(error) if matches!(error.kind, ErrorKind::Limit) => return Err(error),
        Err(_) => self.restore(save)?,
      }
    }
    if self.starts_query() {
      let query = self.parse_select_stmt_id()?;
      self.expect_tag(Tag::RParen)?;
      return Ok(self.arena.push_expr(Expr::Subquery {
        query,
        span: self.span_from(start),
      }));
    }
    let first = self.parse_expr()?;
    if !self.eat_tag(Tag::Comma)? {
      self.expect_tag(Tag::RParen)?;
      // Keep the parentheses in the span so callers that rebuild the source
      // text (check constraints, index expressions) see a balanced fragment.
      let span = self.span_from(start);
      self.arena.set_expr_span(first, span);
      return Ok(first);
    }
    let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    element_li.push(first.node());
    loop {
      element_li.push(self.parse_expr()?.node());
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_tag(Tag::RParen)?;
    let element_li = self.arena.push_list(element_li);
    Ok(self.arena.push_expr(Expr::Row {
      element_li,
      span: self.span_from(start),
    }))
  }
}
