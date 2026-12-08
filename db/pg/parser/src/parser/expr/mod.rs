//! Pratt expression parser aligned with PostgreSQL 19 precedence.

use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::{
  BP_ADD, BP_AND, BP_AT, BP_BETWEEN, BP_CAST, BP_COLLATE, BP_COMPARE, BP_ESCAPE, BP_FIELD, BP_IS,
  BP_MUL, BP_NOT, BP_OP, BP_OR, BP_POW, BP_SUBSCRIPT, BP_UNARY, Parser,
};
use crate::{
  Expr, ExprAstId, Node, NodeId, UnaryOp,
  error::Result,
  keyword::word,
  token::{Tag, TokenKind},
};

mod call;
mod primary;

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
          return Err(self.unexpected());
        };
        self.bump()?;
        Ok(self.arena.push_expr(Expr::Param { id, span }))
      }
      Tag::NamedParam => {
        let TokenKind::NamedParam(name) = &self.cur.kind else {
          return Err(self.unexpected());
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
        negated: false,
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
    if let Some((all, array)) = self.quantified_pattern(pattern) {
      let op = match (negated, case_insensitive) {
        (true, true) => "!~~*",
        (true, false) => "!~~",
        (false, true) => "~~*",
        (false, false) => "~~",
      };
      return Ok(self.arena.push_expr(Expr::Quantified {
        expr: lhs,
        op: LocalHipStr::borrowed(op),
        all,
        negated,
        array,
        span: self.span_from(start),
      }));
    }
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

  /// Recognizes `LIKE ANY (...)` / `ILIKE ALL (...)` pattern operands.
  ///
  /// The generic call parse produces `any(...)`; it is retyped into a
  /// quantified comparison so the binder applies set semantics.
  fn quantified_pattern(&self, pattern: ExprAstId) -> Option<(bool, ExprAstId)> {
    let Expr::Func { name, arg_li, .. } = self.arena.expr(pattern) else {
      return None;
    };
    let last = self.arena.list_slice(*name).last().copied()?;
    let Node::Ident(ident) = self.arena.node(last) else {
      return None;
    };
    let all = ident.name.eq_ignore_ascii_case("all");
    if !all && !ident.name.eq_ignore_ascii_case("any") && !ident.name.eq_ignore_ascii_case("some") {
      return None;
    }
    let [arg] = self.arena.list_slice(*arg_li) else {
      return None;
    };
    matches!(self.arena.node(*arg), Node::Expr(_)).then(|| (all, ExprAstId(arg.0)))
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
