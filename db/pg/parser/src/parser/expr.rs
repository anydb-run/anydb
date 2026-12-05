//! Pratt expression parser aligned with PostgreSQL 19 precedence.

use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::{
  BP_ADD, BP_AND, BP_AT, BP_BETWEEN, BP_CAST, BP_COLLATE, BP_COMPARE, BP_ESCAPE, BP_FIELD, BP_IS,
  BP_MUL, BP_NOT, BP_OP, BP_OR, BP_POW, BP_SUBSCRIPT, BP_UNARY, Parser,
};
use crate::{
  ast::{Expr, ExprAstId, Ident, Literal, Node, NodeId, NodeList, UnaryOp, WhenClause},
  error::{ErrorKind, Result},
  keyword::{KeywordInfo, word},
  token::{NumKind, StrKind, Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses a full expression.
  pub(crate) fn parse_expr(&mut self) -> Result<ExprAstId> {
    self.parse_expr_bp(0)
  }

  /// Parses an expression binding operators at least as tight as `min_bp`.
  pub(crate) fn parse_expr_bp(&mut self, min_bp: u8) -> Result<ExprAstId> {
    self.guard(|parser| parser.parse_expr_inner(min_bp))
  }

  /// Pratt loop: prefix, then postfix and infix operators.
  fn parse_expr_inner(&mut self, min_bp: u8) -> Result<ExprAstId> {
    let mut lhs = self.parse_prefix()?;
    loop {
      if let Some(next) = self.parse_postfix(lhs, min_bp)? {
        lhs = next;
        continue;
      }
      let Some(next) = self.parse_infix(lhs, min_bp)? else {
        break;
      };
      lhs = next;
    }
    Ok(lhs)
  }

  /// Parses a prefix expression.
  fn parse_prefix(&mut self) -> Result<ExprAstId> {
    let start = self.cur.span.start();
    let span = self.cur.span;
    if self.is_kw(word::ROW) && self.peek_is(Tag::LParen)? {
      return self.parse_row(start);
    }
    if self.is_kw(word::CURRENT) && self.peek_is_kw(word::OF)? {
      self.bump()?;
      self.bump()?;
      let field_li = self.parse_name()?;
      return Ok(self.arena.push_expr(Expr::ColumnRef {
        field_li,
        span: self.span_from(start),
      }));
    }
    match self.tag() {
      Tag::Plus => {
        self.bump()?;
        let expr = self.parse_expr_bp(BP_UNARY)?;
        Ok(self.arena.push_expr(Expr::Unary {
          op: UnaryOp::Plus,
          expr,
          span: self.span_from(start),
        }))
      }
      Tag::Minus => {
        self.bump()?;
        let expr = self.parse_expr_bp(BP_UNARY)?;
        Ok(self.arena.push_expr(Expr::Unary {
          op: UnaryOp::Minus,
          expr,
          span: self.span_from(start),
        }))
      }
      Tag::Operator => {
        let op = match self.operator_text() {
          Some("~") => UnaryOp::BitNot,
          Some(text) => UnaryOp::Other(LocalHipStr::borrowed(text)),
          None => return Err(self.unexpected()),
        };
        self.bump()?;
        // User prefix operators bind at PostgreSQL's `Op` precedence, below
        // `+ - * / ^`, so `~1 + 2` is `(~1) + 2`.
        let expr = self.parse_expr_bp(BP_OP)?;
        Ok(self.arena.push_expr(Expr::Unary {
          op,
          expr,
          span: self.span_from(start),
        }))
      }
      Tag::Keyword if self.is_kw(word::DEFAULT) => {
        self.bump()?;
        Ok(self.arena.push_expr(Expr::Default { span }))
      }
      Tag::Keyword if self.is_kw(word::COLLATION) && self.peek_is_kw(word::FOR)? => {
        self.bump()?;
        self.bump()?;
        self.expect_tag(Tag::LParen)?;
        let expr = self.parse_expr()?;
        self.expect_tag(Tag::RParen)?;
        Ok(expr)
      }
      Tag::Keyword if self.is_value_keyword() => {
        let ident = self.parse_ident_any()?;
        let id = self.arena.push_ident(ident);
        if self.tag() == Tag::LParen {
          let name = self.arena.push_list([id]);
          return self.parse_func_call(name, start);
        }
        let field_li = self.arena.push_list([id]);
        Ok(self.arena.push_expr(Expr::ColumnRef {
          field_li,
          span: self.span_from(start),
        }))
      }
      Tag::Keyword if self.is_kw(word::NOT) => {
        self.bump()?;
        let expr = self.parse_expr_bp(BP_NOT)?;
        Ok(self.arena.push_expr(Expr::Unary {
          op: UnaryOp::Not,
          expr,
          span: self.span_from(start),
        }))
      }
      Tag::Number | Tag::String => self.parse_literal(),
      Tag::Keyword
        if self.is_kw(word::TRUE) || self.is_kw(word::FALSE) || self.is_kw(word::NULL) =>
      {
        self.parse_literal()
      }
      Tag::Param => {
        let TokenKind::Param(id) = self.cur.kind else {
          unreachable!();
        };
        self.bump()?;
        Ok(self.arena.push_expr(Expr::Param { id, span }))
      }
      Tag::NamedParam => {
        let TokenKind::NamedParam(name) = &self.cur.kind else {
          unreachable!();
        };
        let name = name.clone();
        self.bump()?;
        Ok(self.arena.push_expr(Expr::NamedParam { name, span }))
      }
      Tag::Keyword if self.is_kw(word::CASE) => self.parse_case(start),
      Tag::Keyword if self.is_kw(word::CAST) => self.parse_cast(start),
      Tag::Keyword if self.is_kw(word::EXISTS) => self.parse_exists(start),
      Tag::Keyword if self.is_kw(word::ARRAY) => self.parse_array(start),
      Tag::LParen => self.parse_parenthesized(start),
      Tag::LBracket => self.parse_array_literal(start),
      Tag::Keyword if self.is_quantifier() => self.parse_quantified(start),
      Tag::Ident | Tag::Keyword => self.parse_name_expr(start),
      _ => Err(self.unexpected()),
    }
  }

  /// Parses postfix operators: `::`, `[`, `.`, `COLLATE` and `AT TIME ZONE`.
  fn parse_postfix(&mut self, lhs: ExprAstId, min_bp: u8) -> Result<Option<ExprAstId>> {
    let start = self.arena.expr(lhs).span().start();
    match self.tag() {
      Tag::Typecast if BP_CAST >= min_bp => {
        self.bump()?;
        let type_name = self.parse_type_name()?;
        Ok(Some(self.arena.push_expr(Expr::Cast {
          expr: lhs,
          type_name,
          span: self.span_from(start),
        })))
      }
      Tag::LBracket if BP_SUBSCRIPT >= min_bp => {
        self.bump()?;
        let lower = if matches!(self.tag(), Tag::Colon | Tag::RBracket) {
          None
        } else {
          Some(self.parse_expr()?)
        };
        let is_slice = self.eat_tag(Tag::Colon)?;
        let upper = if is_slice && self.tag() != Tag::RBracket {
          Some(self.parse_expr()?)
        } else {
          None
        };
        if lower.is_none() && !is_slice {
          return Err(self.unexpected());
        }
        self.expect_tag(Tag::RBracket)?;
        Ok(Some(self.arena.push_expr(Expr::Subscript {
          expr: lhs,
          lower,
          upper,
          is_slice,
          span: self.span_from(start),
        })))
      }
      Tag::Dot if BP_FIELD >= min_bp => {
        self.bump()?;
        let (field, star) = if self.eat_tag(Tag::Star)? {
          (LocalHipStr::borrowed(""), true)
        } else {
          (self.parse_ident()?.name, false)
        };
        Ok(Some(self.arena.push_expr(Expr::Field {
          expr: lhs,
          field,
          star,
          span: self.span_from(start),
        })))
      }
      Tag::Keyword if self.is_kw(word::COLLATE) && BP_COLLATE >= min_bp => {
        self.bump()?;
        let collation = self.parse_name()?;
        Ok(Some(self.arena.push_expr(Expr::Collate {
          expr: lhs,
          collation,
          span: self.span_from(start),
        })))
      }
      Tag::Keyword if self.is_kw(word::AT) && BP_AT >= min_bp => {
        self.bump()?;
        if self.eat_kw(word::TIME)? {
          self.expect_kw(word::ZONE)?;
          let zone = self.parse_expr_bp(BP_AT + 1)?;
          Ok(Some(self.arena.push_expr(Expr::AtTimeZone {
            expr: lhs,
            zone: Some(zone),
            span: self.span_from(start),
          })))
        } else if self.eat_kw(word::LOCAL)? {
          Ok(Some(self.arena.push_expr(Expr::AtTimeZone {
            expr: lhs,
            zone: None,
            span: self.span_from(start),
          })))
        } else {
          Err(self.unexpected())
        }
      }
      _ => Ok(None),
    }
  }

  /// Parses infix operators and the keyword predicates.
  fn parse_infix(&mut self, lhs: ExprAstId, min_bp: u8) -> Result<Option<ExprAstId>> {
    let start = self.arena.expr(lhs).span().start();
    if self.tag() == Tag::Keyword {
      if self.is_kw(word::OR) {
        if BP_OR < min_bp {
          return Ok(None);
        }
        return self
          .push_binary_keyword(lhs, word::OR, BP_OR + 1, start)
          .map(Some);
      }
      if self.is_kw(word::AND) {
        if BP_AND < min_bp {
          return Ok(None);
        }
        return self
          .push_binary_keyword(lhs, word::AND, BP_AND + 1, start)
          .map(Some);
      }
      if self.is_kw(word::OVERLAPS) {
        if BP_COMPARE < min_bp {
          return Ok(None);
        }
        return self
          .push_binary_keyword(lhs, word::OVERLAPS, BP_COMPARE + 1, start)
          .map(Some);
      }
      if self.is_kw(word::IS) {
        if BP_IS < min_bp {
          return Ok(None);
        }
        return self.parse_is(lhs, start).map(Some);
      }
      if self.is_kw(word::ISNULL) {
        if BP_IS < min_bp {
          return Ok(None);
        }
        self.bump()?;
        return Ok(Some(self.arena.push_expr(Expr::IsNull {
          expr: lhs,
          negated: false,
          span: self.span_from(start),
        })));
      }
      if self.is_kw(word::NOTNULL) {
        if BP_IS < min_bp {
          return Ok(None);
        }
        self.bump()?;
        return Ok(Some(self.arena.push_expr(Expr::IsNull {
          expr: lhs,
          negated: true,
          span: self.span_from(start),
        })));
      }
      if self.is_kw(word::NOT) {
        let negatable = self.peek_is_kw(word::BETWEEN)?
          || self.peek_is_kw(word::IN)?
          || self.peek_is_kw(word::LIKE)?
          || self.peek_is_kw(word::ILIKE)?
          || self.peek_is_kw(word::SIMILAR)?;
        if !negatable {
          return Ok(None);
        }
        if BP_BETWEEN < min_bp {
          return Ok(None);
        }
        self.bump()?;
        return self.parse_negatable(lhs, start, true).map(Some);
      }
      if self.is_kw(word::BETWEEN)
        || self.is_kw(word::IN)
        || self.is_kw(word::LIKE)
        || self.is_kw(word::ILIKE)
        || self.is_kw(word::SIMILAR)
      {
        if BP_BETWEEN < min_bp {
          return Ok(None);
        }
        return self.parse_negatable(lhs, start, false).map(Some);
      }
      if self.is_kw(word::OPERATOR) {
        return self.parse_operator_infix(lhs, start, min_bp);
      }
    }

    let Some((bp, text)) = self.binary_operator() else {
      return Ok(None);
    };
    if bp < min_bp {
      return Ok(None);
    }
    self.bump()?;
    // `expr op ANY|SOME|ALL (array)` is a quantified comparison, not a call
    // to a function named `any`; the quantifier only legalises this operand.
    if self.is_quantifier() && self.peek_is(Tag::LParen)? {
      let all = self.is_kw(word::ALL);
      self.bump()?;
      self.expect_tag(Tag::LParen)?;
      let array = if self.starts_query() {
        let query = self.parse_select_stmt_id()?;
        let arg_start = self.cur.span.start();
        self.arena.push_expr(Expr::Subquery {
          query,
          span: self.span_from(arg_start),
        })
      } else {
        self.parse_expr()?
      };
      self.expect_tag(Tag::RParen)?;
      return Ok(Some(self.arena.push_expr(Expr::Quantified {
        expr: lhs,
        op: LocalHipStr::borrowed(text),
        all,
        array,
        span: self.span_from(start),
      })));
    }
    let right = self.parse_expr_bp(bp + 1)?;
    let span = self.span_from(start);
    Ok(Some(self.arena.push_expr(Expr::Binary {
      op: LocalHipStr::borrowed(text),
      left: lhs,
      right,
      span,
    })))
  }

  /// Parses `BETWEEN`, `IN`, `LIKE`, `ILIKE` or `SIMILAR TO`.
  fn parse_negatable(&mut self, lhs: ExprAstId, start: u32, negated: bool) -> Result<ExprAstId> {
    if self.eat_kw(word::BETWEEN)? {
      let symmetric = self.eat_kw(word::SYMMETRIC)?;
      if !symmetric {
        self.eat_kw(word::ASYMMETRIC)?;
      }
      let low = self.parse_expr_bp(BP_BETWEEN)?;
      self.expect_kw(word::AND)?;
      let high = self.parse_expr_bp(BP_BETWEEN)?;
      return Ok(self.arena.push_expr(Expr::Between {
        expr: lhs,
        low,
        high,
        negated,
        symmetric,
        span: self.span_from(start),
      }));
    }
    if self.eat_kw(word::IN)? {
      self.expect_tag(Tag::LParen)?;
      if self.starts_query() {
        let query = self.parse_select_stmt_id()?;
        self.expect_tag(Tag::RParen)?;
        return Ok(self.arena.push_expr(Expr::InSubquery {
          expr: lhs,
          query,
          negated,
          span: self.span_from(start),
        }));
      }
      let mut value_li: SmallVec<[NodeId; 4]> = SmallVec::new();
      loop {
        value_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
      let value_li = self.arena.push_list(value_li);
      return Ok(self.arena.push_expr(Expr::InList {
        expr: lhs,
        value_li,
        negated,
        span: self.span_from(start),
      }));
    }
    let case_insensitive = self.eat_kw(word::ILIKE)?;
    if !case_insensitive && !self.eat_kw(word::LIKE)? {
      self.expect_kw(word::SIMILAR)?;
      self.expect_kw(word::TO)?;
      let pattern = self.parse_expr_bp(BP_BETWEEN)?;
      let escape = self.parse_escape()?;
      return Ok(self.arena.push_expr(Expr::Similar {
        expr: lhs,
        pattern,
        negated,
        escape,
        span: self.span_from(start),
      }));
    }
    let pattern = self.parse_expr_bp(BP_BETWEEN)?;
    let escape = self.parse_escape()?;
    Ok(self.arena.push_expr(Expr::Like {
      expr: lhs,
      pattern,
      negated,
      case_insensitive,
      escape,
      span: self.span_from(start),
    }))
  }

  /// Parses an optional `ESCAPE expr` tail of `LIKE` and `SIMILAR TO`.
  fn parse_escape(&mut self) -> Result<Option<ExprAstId>> {
    if self.eat_kw(word::ESCAPE)? {
      Ok(Some(self.parse_expr_bp(BP_ESCAPE)?))
    } else {
      Ok(None)
    }
  }

  /// Parses `IS [NOT] NULL|TRUE|FALSE|UNKNOWN|DISTINCT FROM`.
  fn parse_is(&mut self, lhs: ExprAstId, start: u32) -> Result<ExprAstId> {
    self.bump()?;
    let negated = self.eat_kw(word::NOT)?;
    if self.eat_kw(word::NULL)? {
      return Ok(self.arena.push_expr(Expr::IsNull {
        expr: lhs,
        negated,
        span: self.span_from(start),
      }));
    }
    if self.eat_kw(word::TRUE)? {
      return Ok(self.arena.push_expr(Expr::IsBool {
        expr: lhs,
        value: Some(true),
        negated,
        span: self.span_from(start),
      }));
    }
    if self.eat_kw(word::FALSE)? {
      return Ok(self.arena.push_expr(Expr::IsBool {
        expr: lhs,
        value: Some(false),
        negated,
        span: self.span_from(start),
      }));
    }
    if self.eat_kw(word::UNKNOWN)? {
      return Ok(self.arena.push_expr(Expr::IsBool {
        expr: lhs,
        value: None,
        negated,
        span: self.span_from(start),
      }));
    }
    if self.eat_kw(word::JSON)? {
      while self.is_kw(word::VALUE)
        || self.is_kw(word::ARRAY)
        || self.is_kw(word::OBJECT)
        || self.is_kw(word::SCALAR)
        || self.is_kw(word::WITH)
        || self.is_kw(word::WITHOUT)
        || self.is_kw(word::UNIQUE)
        || self.is_kw(word::KEYS)
      {
        self.bump()?;
      }
      return Ok(self.arena.push_expr(Expr::IsPredicate {
        expr: lhs,
        negated,
        kind: LocalHipStr::borrowed(word::JSON),
        span: self.span_from(start),
      }));
    }
    if let Some(kind) = self.current_word()
      && matches!(kind.as_str(), "nfc" | "nfd" | "nfkc" | "nfkd")
      && self.peek_is_kw(word::NORMALIZED)?
    {
      self.bump()?;
      self.bump()?;
      return Ok(self.arena.push_expr(Expr::IsPredicate {
        expr: lhs,
        negated,
        kind,
        span: self.span_from(start),
      }));
    }
    if self.eat_word(word::DOCUMENT)? || self.eat_word(word::NORMALIZED)? {
      return Ok(self.arena.push_expr(Expr::IsPredicate {
        expr: lhs,
        negated,
        kind: LocalHipStr::borrowed(word::DOCUMENT),
        span: self.span_from(start),
      }));
    }
    if self.eat_word(word::OF)? {
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      return Ok(self.arena.push_expr(Expr::IsPredicate {
        expr: lhs,
        negated,
        kind: LocalHipStr::borrowed(word::OF),
        span: self.span_from(start),
      }));
    }
    if self.eat_kw(word::DISTINCT)? {
      self.expect_kw(word::FROM)?;
      let other = self.parse_expr_bp(BP_IS + 1)?;
      return Ok(self.arena.push_expr(Expr::IsDistinct {
        expr: lhs,
        other,
        negated,
        span: self.span_from(start),
      }));
    }
    Err(self.unexpected())
  }

  /// Parses `CASE [...] WHEN ... THEN ... END`.
  fn parse_case(&mut self, start: u32) -> Result<ExprAstId> {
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
  fn parse_cast(&mut self, start: u32) -> Result<ExprAstId> {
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
  fn parse_exists(&mut self, start: u32) -> Result<ExprAstId> {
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
  fn parse_array_literal(&mut self, start: u32) -> Result<ExprAstId> {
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
  fn is_value_keyword(&self) -> bool {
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
  fn is_type_literal_name(&self, part_li: &[NodeId]) -> bool {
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
    ) || super::resolve_type(name).is_some()
  }

  /// Whether the current token continues a multi-word type name.
  fn is_type_continuation(&self) -> bool {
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
  fn type_literal_follows_string(&mut self) -> Result<bool> {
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

  fn try_type_literal(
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
  fn skip_interval_unit_li(&mut self) -> Result<()> {
    loop {
      let text = match &self.cur.kind {
        TokenKind::Keyword { text, .. } => *text,
        TokenKind::Ident {
          name,
          quoted: false,
        } => name.as_str(),
        _ => return Ok(()),
      };
      if !matches!(
        text,
        "year" | "month" | "day" | "hour" | "minute" | "second" | "to"
      ) {
        return Ok(());
      }
      self.bump()?;
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
    }
  }

  /// Whether the current keyword is `ANY`, `ALL` or `SOME`.
  fn is_quantifier(&self) -> bool {
    self.is_kw(word::ANY) || self.is_kw(word::ALL) || self.is_kw(word::SOME)
  }

  /// Parses `ANY (expr)`, `ALL (array)` and `SOME (subquery)`.
  fn parse_quantified(&mut self, start: u32) -> Result<ExprAstId> {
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
  fn parse_array(&mut self, start: u32) -> Result<ExprAstId> {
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
  fn parse_row(&mut self, start: u32) -> Result<ExprAstId> {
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
  fn parse_parenthesized(&mut self, start: u32) -> Result<ExprAstId> {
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

  /// Parses a column reference, function call or typed literal.
  fn parse_name_expr(&mut self, start: u32) -> Result<ExprAstId> {
    let mut part_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let first = self.parse_any_ident()?;
    part_li.push(self.arena.push_ident(first));
    let mut star = None;
    while self.eat_tag(Tag::Dot)? {
      if self.tag() == Tag::Star {
        star = Some(self.cur.span);
        self.bump()?;
        break;
      }
      let part = self.parse_any_ident()?;
      part_li.push(self.arena.push_ident(part));
    }
    let original_len = part_li.len();
    let continuation = self.snapshot();
    while star.is_none() && self.is_type_continuation() {
      let part = self.parse_ident_any()?;
      part_li.push(self.arena.push_ident(part));
    }
    if part_li.len() > original_len && self.tag() != Tag::String {
      self.restore(continuation)?;
      part_li.truncate(original_len);
    }
    if star.is_none()
      && self.tag() == Tag::LParen
      && part_li.len() == 1
      && self.is_type_literal_name(&part_li)
      && self.type_literal_follows_string()?
    {
      let save = self.snapshot();
      match self.try_type_literal(part_li.clone(), start) {
        Ok(Some(type_name)) => {
          let lit = self.parse_literal()?;
          return Ok(self.arena.push_expr(Expr::Cast {
            expr: lit,
            type_name,
            span: self.span_from(start),
          }));
        }
        Ok(None) => {}
        Err(error) if !matches!(error.kind, ErrorKind::Limit) => {}
        Err(error) => return Err(error),
      }
      self.restore(save)?;
      let name = self.arena.push_list(part_li);
      return self.parse_func_call(name, start);
    }
    if star.is_none() && self.tag() == Tag::NamedParam && part_li.len() == 1 {
      let name = self.arena.push_list(part_li);
      let type_name = self.push_type(name, NodeList::EMPTY, 0, self.span_from(start));
      let lit = self.parse_expr()?;
      return Ok(self.arena.push_expr(Expr::Cast {
        expr: lit,
        type_name,
        span: self.span_from(start),
      }));
    }
    if star.is_none() && self.tag() == Tag::String && part_li.len() == 1 {
      let name = self.arena.push_list(part_li);
      let type_name = self.push_type(name, NodeList::EMPTY, 0, self.span_from(start));
      let lit = self.parse_literal()?;
      self.skip_interval_unit_li()?;
      return Ok(self.arena.push_expr(Expr::Cast {
        expr: lit,
        type_name,
        span: self.span_from(start),
      }));
    }
    if star.is_none() && self.tag() == Tag::LParen {
      let name = self.arena.push_list(part_li);
      return self.parse_func_call(name, start);
    }
    if star.is_none() && self.tag() == Tag::String && part_li.len() > 1 {
      let name = self.arena.push_list(part_li);
      let type_name = self.push_type(name, NodeList::EMPTY, 0, self.span_from(start));
      let lit = self.parse_literal()?;
      self.skip_interval_unit_li()?;
      return Ok(self.arena.push_expr(Expr::Cast {
        expr: lit,
        type_name,
        span: self.span_from(start),
      }));
    }
    if let Some(star_span) = star {
      part_li.push(self.arena.push(Node::Star(star_span)));
    }
    let field_li = self.arena.push_list(part_li);
    Ok(self.arena.push_expr(Expr::ColumnRef {
      field_li,
      span: self.span_from(start),
    }))
  }

  /// Parses a function call after its name.
  /// Pushes a zero integer literal, used for omitted `make_interval` fields.
  fn zero_literal_node(&mut self) -> NodeId {
    let span = self.cur.span;
    self
      .arena
      .push_expr(Expr::Literal {
        lit: Literal::Number {
          text: "0",
          kind: NumKind::Int,
        },
        span,
      })
      .node()
  }

  fn parse_func_call(&mut self, name: NodeList, start: u32) -> Result<ExprAstId> {
    self.expect_tag(Tag::LParen)?;
    // `make_interval` takes seven optional named parameters. The generic
    // argument loop discards names, so preserve them for this one builtin and
    // fill missing positions with zero.
    let make_interval = self
      .arena
      .list_slice(name)
      .last()
      .and_then(|&id| match self.arena.node(id) {
        Node::Ident(ident) => Some(ident.name.as_str()),
        _ => None,
      })
      .is_some_and(|ident| ident.eq_ignore_ascii_case("make_interval"));
    let mut named_arg_li: SmallVec<[(String, NodeId); 4]> = SmallVec::new();
    let mut positional_arg_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    let mut arg_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    let mut distinct = false;
    let mut variadic = false;
    let mut order_li = NodeList::EMPTY;
    if let Some(kind) = self.special_func(name) {
      self.parse_special_func_arg_li(kind, &mut arg_li)?;
    } else if !self.eat_tag(Tag::RParen)? {
      if self.eat_kw(word::DISTINCT)? {
        distinct = true;
      } else {
        self.eat_kw(word::ALL)?;
      }
      loop {
        variadic |= self.eat_kw(word::VARIADIC)?;
        let mut arg_name = None;
        if matches!(self.tag(), Tag::Ident | Tag::Keyword)
          && matches!(self.peek()?.tag(), Tag::EqualsGreater | Tag::ColonEquals)
        {
          if make_interval {
            arg_name = Some(self.cur.span.slice(self.src).to_ascii_lowercase());
          }
          self.bump()?;
          self.bump()?;
        }
        let arg = if self.tag() == Tag::Star {
          let star_span = self.cur.span;
          self.bump()?;
          self.arena.push(Node::Star(star_span))
        } else {
          self.parse_expr()?.node()
        };
        if make_interval {
          match arg_name {
            Some(name) => named_arg_li.push((name, arg)),
            None => positional_arg_li.push(arg),
          }
        } else {
          arg_li.push(arg);
        }
        while self.eat_tag(Tag::Colon)? {
          arg_li.push(self.parse_expr()?.node());
        }
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      if make_interval {
        let mut slot_li: [Option<NodeId>; 7] = [None; 7];
        for (index, node) in positional_arg_li.iter().enumerate() {
          if let Some(slot) = slot_li.get_mut(index) {
            *slot = Some(*node);
          }
        }
        for (name, node) in named_arg_li {
          let index = match name.as_str() {
            "years" => 0,
            "months" => 1,
            "weeks" => 2,
            "days" => 3,
            "hours" => 4,
            "mins" => 5,
            "secs" => 6,
            _ => continue,
          };
          slot_li[index] = Some(node);
        }
        for slot in slot_li {
          arg_li.push(match slot {
            Some(node) => node,
            None => self.zero_literal_node(),
          });
        }
      }
      if self.eat_kw(word::RETURNING)? {
        let _ = self.parse_type_name()?;
        self.skip_to_arg_end()?;
      }
      if self.eat_kw(word::ORDER)? {
        self.expect_kw(word::BY)?;
        order_li = self.parse_order_by()?;
      }
      self.expect_tag(Tag::RParen)?;
    }
    if make_interval && arg_li.is_empty() {
      for _ in 0..7 {
        arg_li.push(self.zero_literal_node());
      }
    }
    if self.eat_word(word::RESPECT)? || self.eat_word(word::IGNORE)? {
      self.expect_word(word::NULLS)?;
    }
    if self.eat_kw(word::WITHIN)? {
      self.expect_kw(word::GROUP)?;
      self.expect_tag(Tag::LParen)?;
      self.expect_kw(word::ORDER)?;
      self.expect_kw(word::BY)?;
      order_li = self.parse_order_by()?;
      self.expect_tag(Tag::RParen)?;
    }
    let mut filter = None;
    if self.eat_kw(word::FILTER)? {
      self.expect_tag(Tag::LParen)?;
      self.expect_kw(word::WHERE)?;
      filter = Some(self.parse_expr()?);
      self.expect_tag(Tag::RParen)?;
    }
    let mut over = None;
    if self.eat_kw(word::OVER)? {
      if self.tag() == Tag::LParen {
        let paren_start = self.cur.span.start();
        self.bump()?;
        let window = self.parse_window_body(paren_start)?;
        over = Some(self.arena.push(Node::Window(window)));
      } else {
        let name = self.parse_ident()?;
        over = Some(self.arena.push(Node::Ident(name)));
      }
    }
    let arg_li = self.arena.push_list(arg_li);
    Ok(self.arena.push_expr(Expr::Func {
      name,
      arg_li,
      distinct,
      variadic,
      order_li,
      filter,
      over,
      span: self.span_from(start),
    }))
  }

  /// Returns the special argument syntax used by a function name.
  fn special_func(&self, name: NodeList) -> Option<SpecialFunc> {
    let node_li = self.arena.list_slice(name);
    let id = *node_li.last()?;
    let Node::Ident(ident) = self.arena.node(id) else {
      return None;
    };
    Some(match ident.as_str() {
      "extract" => SpecialFunc::Extract,
      "substring" => SpecialFunc::Substring,
      "position" => SpecialFunc::Position,
      "overlay" => SpecialFunc::Overlay,
      "trim" => SpecialFunc::Trim,
      _ if ident.as_str().starts_with("xml") || is_sql_json_func(ident.as_str()) => {
        SpecialFunc::Tolerant
      }
      _ => return None,
    })
  }

  /// Parses the keyword-separated argument forms of `EXTRACT`, `SUBSTRING`,
  /// `POSITION`, `OVERLAY` and `TRIM`, consuming the closing parenthesis.
  fn parse_special_func_arg_li(
    &mut self,
    kind: SpecialFunc,
    arg_li: &mut SmallVec<[NodeId; 8]>,
  ) -> Result<()> {
    match kind {
      SpecialFunc::Extract => {
        let field = self.parse_ident_any()?;
        let field_expr = self.arena.push_expr(Expr::Literal {
          lit: Literal::String {
            value: field.name,
            kind: StrKind::Standard,
          },
          span: field.span,
        });
        arg_li.push(field_expr.node());
        self.expect_kw(word::FROM)?;
        arg_li.push(self.parse_expr()?.node());
      }
      SpecialFunc::Substring => {
        arg_li.push(self.parse_expr_bp(BP_ESCAPE)?.node());
        if self.eat_kw(word::SIMILAR)? {
          arg_li.push(self.parse_expr_bp(BP_ESCAPE)?.node());
          if self.eat_kw(word::ESCAPE)? {
            arg_li.push(self.parse_expr()?.node());
          }
        } else if self.eat_kw(word::FROM)? {
          arg_li.push(self.parse_expr_bp(BP_COMPARE + 1)?.node());
          if self.eat_kw(word::FOR)? {
            arg_li.push(self.parse_expr()?.node());
          }
        } else if self.eat_kw(word::FOR)? {
          // `substring(string FOR count)` starts at the first character.
          let span = self.cur.span;
          let one = self.arena.push_expr(Expr::Literal {
            lit: Literal::Number {
              text: "1",
              kind: NumKind::Int,
            },
            span,
          });
          arg_li.push(one.node());
          arg_li.push(self.parse_expr()?.node());
        } else {
          while self.eat_tag(Tag::Comma)? {
            arg_li.push(self.parse_expr()?.node());
          }
        }
      }
      SpecialFunc::Position => {
        arg_li.push(self.parse_expr_bp(BP_ESCAPE)?.node());
        self.expect_kw(word::IN)?;
        arg_li.push(self.parse_expr()?.node());
      }
      SpecialFunc::Overlay => {
        arg_li.push(self.parse_expr_bp(BP_ESCAPE)?.node());
        self.expect_word(word::PLACING)?;
        arg_li.push(self.parse_expr_bp(BP_ESCAPE)?.node());
        self.expect_kw(word::FROM)?;
        arg_li.push(self.parse_expr_bp(BP_ESCAPE)?.node());
        if self.eat_kw(word::FOR)? {
          arg_li.push(self.parse_expr()?.node());
        }
      }
      SpecialFunc::Trim => {
        let _ = self.eat_word(word::BOTH)?;
        let _ = self.eat_word(word::LEADING)?;
        let _ = self.eat_word(word::TRAILING)?;
        let first = if self.is_kw(word::FROM) {
          None
        } else {
          Some(self.parse_expr_bp(BP_ESCAPE)?.node())
        };
        if self.eat_kw(word::FROM)? {
          if let Some(first) = first {
            arg_li.push(first);
          }
          arg_li.push(self.parse_expr()?.node());
        } else if let Some(first) = first {
          arg_li.push(first);
        }
      }
      SpecialFunc::Tolerant => {
        let mut depth = 0u32;
        loop {
          match self.tag() {
            Tag::Eof | Tag::Semicolon => return Err(self.unexpected()),
            Tag::RParen if depth == 0 => {
              self.bump()?;
              return Ok(());
            }
            Tag::LParen => depth += 1,
            Tag::RParen => depth -= 1,
            _ => {}
          }
          self.bump()?;
        }
      }
    }
    self.expect_tag(Tag::RParen)?;
    Ok(())
  }

  /// Skips tokens up to the next argument comma or the closing parenthesis.
  fn skip_to_arg_end(&mut self) -> Result<()> {
    let mut depth = 0u32;
    loop {
      match self.tag() {
        Tag::Eof | Tag::Semicolon if depth > 0 => return Err(self.unexpected()),
        Tag::Eof | Tag::Semicolon => return Ok(()),
        Tag::Comma | Tag::RParen if depth == 0 => return Ok(()),
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        _ => {}
      }
      self.bump()?;
    }
  }

  /// Parses an identifier allowed in a function or type name.
  fn parse_any_ident(&mut self) -> Result<Ident<'a>> {
    self.parse_ident_where(KeywordInfo::is_type_func_name)
  }

  /// Returns the infix binding power and spelling of the current operator.
  fn binary_operator(&self) -> Option<(u8, &'a str)> {
    Some(match &self.cur.kind {
      TokenKind::Eq => (BP_COMPARE, "="),
      TokenKind::Lt => (BP_COMPARE, "<"),
      TokenKind::Gt => (BP_COMPARE, ">"),
      TokenKind::LessEquals => (BP_COMPARE, "<="),
      TokenKind::GreaterEquals => (BP_COMPARE, ">="),
      TokenKind::NotEquals => (BP_COMPARE, "<>"),
      TokenKind::Plus => (BP_ADD, "+"),
      TokenKind::Minus => (BP_ADD, "-"),
      TokenKind::Star => (BP_MUL, "*"),
      TokenKind::Slash => (BP_MUL, "/"),
      TokenKind::Percent => (BP_MUL, "%"),
      TokenKind::Caret => (BP_POW, "^"),
      TokenKind::Operator(text) => {
        let bp = match *text {
          "+" | "-" => BP_ADD,
          "*" | "/" | "%" => BP_MUL,
          "^" => BP_POW,
          _ => BP_OP,
        };
        (bp, text)
      }
      _ => return None,
    })
  }

  /// Returns the current operator text when the token is a user operator.
  fn operator_text(&self) -> Option<&'a str> {
    match &self.cur.kind {
      TokenKind::Operator(text) => Some(text),
      _ => None,
    }
  }

  /// Parses `OPERATOR(schema.op)` as an infix operator.
  ///
  /// Kept out of line so the hot recursive `parse_infix` frame stays small.
  #[inline(never)]
  fn parse_operator_infix(
    &mut self,
    lhs: ExprAstId,
    start: u32,
    min_bp: u8,
  ) -> Result<Option<ExprAstId>> {
    if BP_OP < min_bp {
      return Ok(None);
    }
    let text = self.parse_operator_construct()?;
    let right = self.parse_expr_bp(BP_OP + 1)?;
    let span = self.span_from(start);
    Ok(Some(self.arena.push_expr(Expr::Binary {
      op: LocalHipStr::borrowed(text),
      left: lhs,
      right,
      span,
    })))
  }

  /// Parses `OPERATOR(schema.op)` and returns the operator spelling.
  ///
  /// The schema is consumed but not retained: the binder resolves the operator
  /// by spelling against the visible catalog, matching PostgreSQL's own
  /// resolution when the qualifier names `pg_catalog`.
  fn parse_operator_construct(&mut self) -> Result<&'a str> {
    self.bump()?;
    self.expect_tag(Tag::LParen)?;
    self.parse_ident()?;
    self.expect_tag(Tag::Dot)?;
    let Some((_, text)) = self.binary_operator() else {
      return Err(self.unexpected());
    };
    self.bump()?;
    self.expect_tag(Tag::RParen)?;
    Ok(text)
  }

  /// Consumes `AND`/`OR` and builds a binary node.
  fn push_binary_keyword(
    &mut self,
    lhs: ExprAstId,
    text: &'static str,
    min_bp: u8,
    start: u32,
  ) -> Result<ExprAstId> {
    self.bump()?;
    let right = self.parse_expr_bp(min_bp)?;
    Ok(self.arena.push_expr(Expr::Binary {
      op: LocalHipStr::borrowed(text),
      left: lhs,
      right,
      span: self.span_from(start),
    }))
  }
}

/// Standard SQL/JSON functions whose positional clause syntax is skipped.
fn is_sql_json_func(name: &str) -> bool {
  matches!(
    name,
    "json_array"
      | "json_object"
      | "json_value"
      | "json_query"
      | "json_exists"
      | "json_table"
      | "json_scalar"
      | "json_serialize"
      | "json_arrayagg"
      | "json_objectagg"
  )
}

/// Keyword-separated function argument forms.
#[derive(Debug, Clone, Copy)]
enum SpecialFunc {
  /// `EXTRACT(field FROM source)`.
  Extract,
  /// `SUBSTRING(source FROM start [FOR count])`.
  Substring,
  /// `POSITION(needle IN haystack)`.
  Position,
  /// `OVERLAY(source PLACING replacement FROM start [FOR count])`.
  Overlay,
  /// `TRIM([BOTH|LEADING|TRAILING] [chars] FROM source)`.
  Trim,
  /// Positional keyword syntax that is skipped token by token.
  Tolerant,
}
