//! `COMMENT ON` statement parsing helpers.

use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  CommentStmt, FunctionArg, Ident, Node, NodeId, NodeList, Stmt, StmtId,
  error::{ErrorKind, Result},
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses `COMMENT ON <kind> <object> IS { string | NULL }`.
  pub(in super::super) fn parse_comment_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.expect_word(word::ON)?;
    let (kind, object) = self.parse_comment_target()?;
    self.expect_kw(word::IS)?;
    let comment = (!self.eat_kw(word::NULL)?)
      .then(|| self.parse_expr())
      .transpose()?;
    let span = self.span_from(start);
    Ok(self.arena.push_stmt(Stmt::Comment(CommentStmt {
      kind,
      object,
      comment,
      span,
    })))
  }

  /// Parses the `<kind> <object>` clause of `COMMENT ON`.
  fn parse_comment_target(&mut self) -> Result<(NodeList, NodeList)> {
    let mut kind_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let first = self.parse_ident_any()?;
    if first.quoted {
      return Err(self.unexpected());
    }
    let head = first.name.as_str().to_ascii_lowercase();
    kind_li.push(self.arena.push_ident(first));
    let object = match head.as_str() {
      "collation" | "column" | "conversion" | "database" | "extension" | "index" | "language"
      | "publication" | "role" | "schema" | "sequence" | "server" | "statistics"
      | "subscription" | "table" | "tablespace" | "view" => self.parse_name_any()?,
      "access" | "event" | "materialized" | "procedural" | "foreign" => {
        let words: &[&str] = match head.as_str() {
          "access" => &["method"],
          "event" => &["trigger"],
          "materialized" => &["view"],
          "procedural" => &["language"],
          _ if self.is_unquoted_word("data") => &["data", "wrapper"],
          _ => &["table"],
        };
        self.push_comment_words(&mut kind_li, words)?;
        self.parse_name_any()?
      }
      "text" => {
        self.push_comment_words(&mut kind_li, &["search"])?;
        let sub = ["configuration", "dictionary", "parser", "template"]
          .into_iter()
          .find(|w| self.is_unquoted_word(w))
          .ok_or_else(|| self.unexpected())?;
        self.push_comment_words(&mut kind_li, &[sub])?;
        self.parse_name_any()?
      }
      "aggregate" => self.parse_comment_callable_target(true, true)?,
      "function" | "procedure" | "routine" => self.parse_comment_callable_target(false, false)?,
      "constraint" | "policy" | "rule" | "trigger" => {
        let mut part_li: SmallVec<[NodeId; 4]> = SmallVec::new();
        part_li.push(self.push_ident_any()?);
        self.expect_kw(word::ON)?;
        if head == "constraint" && self.is_unquoted_word("domain") {
          part_li.push(self.push_ident_any()?);
        }
        part_li.push(self.parse_name_node_any()?);
        self.arena.push_list(part_li)
      }
      "domain" | "type" => {
        let save = self.snapshot();
        match self.parse_name_any() {
          Ok(name_li) if self.is_kw(word::IS) => name_li,
          Err(err) if matches!(err.kind, ErrorKind::Limit) => return Err(err),
          _ => {
            self.restore(save)?;
            let ty = self.parse_type_name()?;
            self.arena.push_list([ty])
          }
        }
      }
      "cast" => {
        self.expect_tag(Tag::LParen)?;
        let src = self.parse_type_name()?;
        self.expect_kw(word::AS)?;
        let dst = self.parse_type_name()?;
        self.expect_tag(Tag::RParen)?;
        self.arena.push_list([src, dst])
      }
      "large" => {
        self.push_comment_words(&mut kind_li, &["object"])?;
        if !matches!(self.cur.kind, TokenKind::Number { .. }) {
          return Err(self.unexpected());
        }
        let oid = self.parse_literal()?.node();
        self.arena.push_list([oid])
      }
      "operator" if self.is_unquoted_word("class") || self.is_unquoted_word("family") => {
        kind_li.push(self.push_ident_any()?);
        let name_id = self.parse_name_node_any()?;
        self.expect_kw(word::USING)?;
        let method_id = self.push_ident_any()?;
        self.arena.push_list([name_id, method_id])
      }
      "operator" => self.parse_comment_operator_target()?,
      "transform" => {
        self.expect_kw(word::FOR)?;
        let ty = self.parse_type_name()?;
        self.expect_word("language")?;
        let lang_id = self.push_ident_any()?;
        self.arena.push_list([ty, lang_id])
      }
      _ => return Err(self.unexpected()),
    };
    Ok((self.arena.push_list(kind_li), object))
  }

  fn is_unquoted_word(&self, expected: &str) -> bool {
    match &self.cur.kind {
      TokenKind::Keyword { text, .. } => *text == expected,
      TokenKind::Ident { name, quoted } => !*quoted && name.as_str().eq_ignore_ascii_case(expected),
      _ => false,
    }
  }

  fn push_comment_words(
    &mut self,
    kind_li: &mut SmallVec<[NodeId; 4]>,
    expected_li: &[&str],
  ) -> Result<()> {
    for &expected in expected_li {
      if !self.is_unquoted_word(expected) {
        return Err(self.unexpected());
      }
      kind_li.push(self.push_ident_any()?);
    }
    Ok(())
  }

  fn parse_name_node_any(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let part_li = self.parse_name_any()?;
    let span = self.span_from(start);
    Ok(self.arena.push(Node::Name { part_li, span }))
  }

  fn parse_comment_operator_target(&mut self) -> Result<NodeList> {
    let op_start = self.cur.span.start();
    let mut part_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if matches!(self.tag(), Tag::Ident | Tag::Keyword) && self.peek()?.tag() == Tag::Dot {
      part_li.push(self.push_ident_any()?);
      self.bump()?;
    }
    match self.tag() {
      Tag::Eq | Tag::Lt | Tag::Gt | Tag::LessEquals | Tag::GreaterEquals | Tag::NotEquals => {}
      Tag::Plus
      | Tag::Minus
      | Tag::Star
      | Tag::Slash
      | Tag::Percent
      | Tag::Caret
      | Tag::Operator => {}
      _ => return Err(self.unexpected()),
    }
    let op_span = self.cur.span;
    self.bump()?;
    part_li.push(self.arena.push_ident(Ident {
      name: LocalHipStr::borrowed(op_span.slice(self.src)),
      quoted: false,
      span: op_span,
    }));
    let part_li = self.arena.push_list(part_li);
    self.expect_tag(Tag::LParen)?;
    let mut pair = [NodeId(0); 2];
    for (idx, slot) in pair.iter_mut().enumerate() {
      if idx == 1 {
        self.expect_tag(Tag::Comma)?;
      }
      *slot = if self.is_unquoted_word("none") {
        self.push_ident_any()?
      } else {
        self.parse_type_name()?
      };
    }
    self.expect_tag(Tag::RParen)?;
    let arg_li = Some(self.arena.push_list(pair));
    let span = self.span_from(op_start);
    let node = self.arena.push(Node::RoutineName {
      part_li,
      arg_li,
      span,
    });
    Ok(self.arena.push_list([node]))
  }

  fn parse_comment_callable_target(
    &mut self,
    allow_star: bool,
    require_paren: bool,
  ) -> Result<NodeList> {
    let fn_start = self.cur.span.start();
    let part_li = self.parse_name_any()?;
    let arg_li = if require_paren || self.tag() == Tag::LParen {
      self.expect_tag(Tag::LParen)?;
      let mut list: SmallVec<[NodeId; 4]> = SmallVec::new();
      if allow_star && self.tag() == Tag::Star {
        let span = self.cur.span;
        self.bump()?;
        list.push(self.arena.push(Node::Star(span)));
      } else if self.tag() != Tag::RParen {
        loop {
          if allow_star && self.eat_kw(word::ORDER)? {
            self.expect_kw(word::BY)?;
            continue;
          }
          list.push(self.parse_comment_routine_arg()?);
          if !(self.eat_tag(Tag::Comma)? || (allow_star && self.is_kw(word::ORDER))) {
            break;
          }
        }
      }
      self.expect_tag(Tag::RParen)?;
      Some(self.arena.push_list(list))
    } else {
      None
    };
    let span = self.span_from(fn_start);
    let node = self.arena.push(Node::RoutineName {
      part_li,
      arg_li,
      span,
    });
    Ok(self.arena.push_list([node]))
  }

  fn eat_comment_arg_mode(&mut self) -> Result<Option<Ident<'a>>> {
    for kw in [word::IN, word::OUT, word::INOUT, word::VARIADIC] {
      if self.eat_word(kw)? {
        return Ok(Some(self.ident_from_static(kw)));
      }
    }
    Ok(None)
  }

  fn parse_comment_routine_arg(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let mut mode = self.eat_comment_arg_mode()?;
    let save = self.snapshot();
    let complete = match self.parse_type_name() {
      Ok(_) => matches!(self.tag(), Tag::Comma | Tag::RParen) || self.is_kw(word::ORDER),
      Err(error) if matches!(error.kind, ErrorKind::Limit) => return Err(error),
      Err(_) => false,
    };
    self.restore(save)?;
    let name = (!complete && matches!(self.tag(), Tag::Ident | Tag::Keyword))
      .then(|| self.parse_ident_any())
      .transpose()?;
    if name.is_some() {
      mode = self.eat_comment_arg_mode()?.or(mode);
    }
    let type_name = self.parse_type_name()?;
    let span = self.span_from(start);
    let arg = FunctionArg {
      mode,
      name,
      type_name,
      default: None,
      span,
    };
    Ok(self.arena.push(Node::FuncArg(arg)))
  }
}
