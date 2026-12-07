//! Vacuum, analyze, call, refresh, listen, discard and utility statements.

use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  AnalyzeStmt, CallStmt, CommentStmt, DiscardKind, DiscardStmt, Ident, ListenStmt, Node, NodeId,
  NodeList, NotifyStmt, RefreshMatViewStmt, Stmt, StmtId, StmtOption, TruncateStmt, UnlistenStmt,
  VacuumStmt,
  error::Result,
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses `VACUUM [(options)] [table [(columns)] [, ...]]`.
  pub(super) fn parse_vacuum(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let option_li = if self.tag() == Tag::LParen {
      let option_li = self.parse_paren_option_li()?;
      self.arena.push_list(option_li)
    } else {
      self.parse_bare_option_li(&[
        word::FULL,
        word::FREEZE,
        word::VERBOSE,
        word::ANALYZE,
        word::ANALYSE,
      ])?
    };
    let table_li = self.parse_relation_li()?;
    Ok(self.arena.push_stmt(Stmt::Vacuum(VacuumStmt {
      option_li,
      table_li,
      span: self.span_from(start),
    })))
  }

  /// Parses `ANALYZE [(options)] [table [(columns)] [, ...]]`.
  pub(super) fn parse_analyze(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let option_li = if self.tag() == Tag::LParen {
      let option_li = self.parse_paren_option_li()?;
      self.arena.push_list(option_li)
    } else {
      self.parse_bare_option_li(&[word::VERBOSE])?
    };
    let table_li = self.parse_relation_li()?;
    Ok(self.arena.push_stmt(Stmt::Analyze(AnalyzeStmt {
      option_li,
      table_li,
      span: self.span_from(start),
    })))
  }

  /// Collects bare option words up to the first relation or the statement end.
  fn parse_bare_option_li(&mut self, allow_li: &[&str]) -> Result<NodeList> {
    let mut option_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    loop {
      let Some(text) = self.current_word() else {
        break;
      };
      if !allow_li.contains(&text.as_str()) {
        break;
      }
      let start = self.cur.span.start();
      let name = self.parse_ident_any()?;
      let span = self.span_from(start);
      option_li.push(self.arena.push(Node::Option(StmtOption {
        name,
        value: None,
        span,
      })));
      let _ = self.eat_tag(Tag::Comma)?;
    }
    Ok(self.arena.push_list(option_li))
  }

  /// Parses a comma-separated relation list with optional column lists.
  fn parse_relation_li(&mut self) -> Result<NodeList> {
    let mut table_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      if self.at_stmt_end() || !matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        break;
      }
      let start = self.cur.span.start();
      let part_li = self.parse_name_any()?;
      table_li.push(self.arena.push(Node::Name {
        part_li,
        span: self.span_from(start),
      }));
      let _ = self.eat_tag(Tag::Star)?;
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(table_li))
  }

  /// Parses `CALL name [(args)]`.
  pub(super) fn parse_call(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let function = self.parse_name_any()?;
    let mut arg_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    if self.eat_tag(Tag::LParen)? && !self.eat_tag(Tag::RParen)? {
      loop {
        if matches!(self.tag(), Tag::Ident | Tag::Keyword)
          && matches!(self.peek()?.tag(), Tag::EqualsGreater | Tag::ColonEquals)
        {
          self.bump()?;
          self.bump()?;
        }
        arg_li.push(self.parse_value_expr()?.node());
        while self.eat_tag(Tag::Colon)? {
          arg_li.push(self.parse_expr()?.node());
        }
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    let arg_li = self.arena.push_list(arg_li);
    Ok(self.arena.push_stmt(Stmt::Call(CallStmt {
      function,
      arg_li,
      span: self.span_from(start),
    })))
  }

  /// Parses `REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA]`.
  pub(super) fn parse_refresh_mat_view(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.expect_word(word::MATERIALIZED)?;
    self.expect_word(word::VIEW)?;
    let concurrently = self.eat_kw(word::CONCURRENTLY)?;
    let name = self.parse_name()?;
    let with_data = if self.eat_kw(word::WITH)? {
      let data = !self.eat_kw(word::NO)?;
      self.expect_word(word::DATA)?;
      Some(data)
    } else {
      None
    };
    Ok(
      self
        .arena
        .push_stmt(Stmt::RefreshMaterializedView(RefreshMatViewStmt {
          concurrently,
          name,
          with_data,
          span: self.span_from(start),
        })),
    )
  }

  /// Parses `UNLISTEN { channel | * }`.
  pub(super) fn parse_unlisten(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let star = self.eat_tag(Tag::Star)?;
    let name = if star {
      NodeList::EMPTY
    } else {
      let ident = self.parse_ident_any()?;
      let id = self.arena.push_ident(ident);
      self.arena.push_list([id])
    };
    Ok(self.arena.push_stmt(Stmt::Unlisten(UnlistenStmt {
      name,
      star,
      span: self.span_from(start),
    })))
  }

  /// Parses `DISCARD { ALL | PLANS | SEQUENCES | TEMP | TEMPORARY }`.
  pub(super) fn parse_discard(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let kind = if self.eat_kw(word::ALL)? {
      DiscardKind::All
    } else if self.eat_word(word::PLANS)? {
      DiscardKind::Plan
    } else if self.eat_word(word::SEQUENCES)? || self.eat_word(word::SEQUENCE)? {
      DiscardKind::Sequence
    } else if self.eat_word(word::TEMP)? || self.eat_word(word::TEMPORARY)? {
      DiscardKind::Temporary
    } else {
      return Err(self.unexpected());
    };
    Ok(self.arena.push_stmt(Stmt::Discard(DiscardStmt {
      kind,
      span: self.span_from(start),
    })))
  }

  /// Parses `TRUNCATE [TABLE] [ONLY] name [, ...] [RESTART|CONTINUE IDENTITY] [CASCADE|RESTRICT]`.
  pub(super) fn parse_truncate_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.eat_word(word::TABLE)?;
    let mut table_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      self.eat_word(word::ONLY)?;
      table_li.push(self.parse_name_node()?);
      let _ = self.eat_tag(Tag::Star)?;
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    let mut restart_identity = false;
    let mut cascade = false;
    if self.eat_word(word::RESTART)? {
      restart_identity = true;
      self.expect_word(word::IDENTITY)?;
    } else if self.eat_word(word::CONTINUE)? {
      self.expect_word(word::IDENTITY)?;
    }
    if self.eat_word(word::CASCADE)? {
      cascade = true;
    } else {
      self.eat_word(word::RESTRICT)?;
    }
    let table_li = self.arena.push_list(table_li);
    Ok(self.arena.push_stmt(Stmt::Truncate(TruncateStmt {
      table_li,
      restart_identity,
      cascade,
      span: self.span_from(start),
    })))
  }

  /// Parses `COMMENT ON <kind> <object> IS { string | NULL }`.
  pub(super) fn parse_comment_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.expect_word(word::ON)?;
    let mut word_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    while !self.is_kw(word::IS) && !self.at_stmt_end() {
      if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let ident = self.parse_ident_any()?;
        word_li.push(self.arena.push_ident(ident));
      } else {
        self.bump()?;
      }
    }
    self.expect_kw(word::IS)?;
    let comment = if self.is_kw(word::NULL) {
      self.bump()?;
      None
    } else {
      Some(self.parse_expr()?)
    };
    let split = word_li.len().min(1);
    let mut kind_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    let mut object_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    for (index, id) in word_li.into_iter().enumerate() {
      if index < split {
        kind_li.push(id);
      } else {
        object_li.push(id);
      }
    }
    let kind = self.arena.push_list(kind_li);
    let object = self.arena.push_list(object_li);
    Ok(self.arena.push_stmt(Stmt::Comment(CommentStmt {
      kind,
      object,
      comment,
      span: self.span_from(start),
    })))
  }

  /// Parses `LISTEN channel`.
  pub(super) fn parse_listen_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let ident = self.parse_ident_any()?;
    let id = self.arena.push_ident(ident);
    let channel = self.arena.push_list([id]);
    Ok(self.arena.push_stmt(Stmt::Listen(ListenStmt {
      channel,
      span: self.span_from(start),
    })))
  }

  /// Parses `NOTIFY channel [, payload]`.
  pub(super) fn parse_notify_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let ident = self.parse_ident_any()?;
    let id = self.arena.push_ident(ident);
    let channel = self.arena.push_list([id]);
    let payload = if self.eat_tag(Tag::Comma)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    Ok(self.arena.push_stmt(Stmt::Notify(NotifyStmt {
      channel,
      payload,
      span: self.span_from(start),
    })))
  }

  /// Parses a string literal used as a prepared-transaction identifier.
  pub(super) fn parse_transaction_gid(&mut self) -> Result<NodeList> {
    match &self.cur.kind {
      TokenKind::String { .. } => {
        let expr = self.parse_literal()?;
        Ok(self.arena.push_list([expr.node()]))
      }
      _ => self.parse_name(),
    }
  }

  /// Builds an identifier node for an interned keyword spelling.
  pub(crate) fn ident_from_static(&mut self, text: &'static str) -> Ident<'a> {
    let span = self.cur.span;
    Ident {
      name: LocalHipStr::borrowed(text),
      quoted: false,
      span,
    }
  }
}
