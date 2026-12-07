//! Function calls, typed literals and special keyword argument forms.

use smallvec::SmallVec;

use super::{BP_COMPARE, BP_ESCAPE, Parser};
use crate::{
  Expr, ExprAstId, Ident, Literal, Node, NodeId, NodeList,
  error::{ErrorKind, Result},
  keyword::{KeywordInfo, word},
  token::{NumKind, StrKind, Tag},
};

impl<'a> Parser<'a> {
  /// Parses a column reference, function call or typed literal.
  pub(super) fn parse_name_expr(&mut self, start: u32) -> Result<ExprAstId> {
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

  pub(super) fn parse_func_call(&mut self, name: NodeList, start: u32) -> Result<ExprAstId> {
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
