//! Top-level statement dispatch and transaction/utility statements.

use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  ast::{
    AnalyzeStmt, CallStmt, CommentStmt, CopyValue, DeallocateStmt, DiscardKind, DiscardStmt,
    DoStmt, ExecuteStmt, ExplainOption, ExplainStmt, GenericStmt, Ident, ListenStmt, Node, NodeId,
    NodeList, NotifyStmt, PrepareStmt, RefreshMatViewStmt, ResetStmt, SetStmt, ShowStmt, Stmt,
    StmtId, StmtOption, TransactionKind, TransactionStmt, TruncateStmt, UnlistenStmt,
    UseTenantStmt, VacuumStmt, WithClause,
  },
  error::Result,
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses one statement under the nesting-depth guard.
  pub(crate) fn parse_stmt(&mut self) -> Result<StmtId> {
    self.guard(|parser| parser.parse_stmt_inner())
  }

  /// Dispatches on the leading keyword of one statement.
  fn parse_stmt_inner(&mut self) -> Result<StmtId> {
    let stmt_start = self.cur.span.start();
    let with = if self.is_kw(word::WITH) {
      self.bump()?;
      Some(self.parse_with(stmt_start)?)
    } else {
      None
    };
    let start = with
      .as_ref()
      .map_or(stmt_start, |clause| clause.span.start());
    // `USE` is a anydb soft keyword, so it arrives as an identifier.
    if self.is_soft_kw(word::USE) {
      if with.is_some() {
        return Err(self.unexpected());
      }
      return self.parse_use_tenant(start);
    }
    if !matches!(self.tag(), Tag::Keyword) {
      // Only a parenthesized query may start with a non-keyword token; words,
      // numbers and unknown identifiers are not valid statements.
      if self.tag() != Tag::LParen {
        return Err(self.unexpected());
      }
      return self.parse_query_stmt(with, start);
    }
    if with.is_some()
      && !matches!(
        self.current_keyword(),
        word::SELECT
          | word::VALUES
          | word::TABLE
          | word::INSERT
          | word::UPDATE
          | word::DELETE
          | word::MERGE
      )
    {
      // A CTE may only prefix a query or a DML statement.
      return Err(self.unexpected());
    }
    match self.current_keyword() {
      word::SELECT | word::VALUES | word::TABLE => self.parse_query_stmt(with, start),
      word::INSERT => self.parse_insert_stmt(with, start),
      word::UPDATE => self.parse_update_stmt(with, start),
      word::DELETE => self.parse_delete_stmt(with, start),
      word::MERGE => self.parse_merge_stmt(with, start),
      word::COPY => self.parse_copy_stmt(start),
      word::CREATE => self.parse_create_stmt(start),
      word::ALTER => self.parse_alter_stmt(start),
      word::DROP => self.parse_drop_stmt(start),
      word::GRANT => self.parse_grant_stmt(false, start),
      word::REVOKE => self.parse_grant_stmt(true, start),
      word::TRUNCATE => self.parse_truncate_stmt(start),
      word::COMMENT => self.parse_comment_stmt(start),
      word::LISTEN => self.parse_listen_stmt(start),
      word::NOTIFY => self.parse_notify_stmt(start),
      word::BEGIN => self.parse_begin(start, TransactionKind::Begin),
      word::START => self.parse_start_transaction(start),
      word::COMMIT | word::END => self.parse_commit(start),
      word::ROLLBACK | word::ABORT => self.parse_rollback(start),
      word::SAVEPOINT => self.parse_savepoint(start),
      word::RELEASE => self.parse_release(start),
      word::PREPARE => self.parse_prepare(start),
      word::EXECUTE => self.parse_execute(start),
      word::DEALLOCATE => self.parse_deallocate(start),
      word::SET => self.parse_set(start),
      word::SHOW => self.parse_show(start),
      word::RESET => self.parse_reset(start),
      word::EXPLAIN => self.parse_explain(start),
      word::DO_KW => self.parse_do(start),
      word::VACUUM => self.parse_vacuum(start),
      word::ANALYZE | word::ANALYSE => self.parse_analyze(start),
      word::CALL => self.parse_call(start),
      word::REFRESH => self.parse_refresh_mat_view(start),
      word::UNLISTEN => self.parse_unlisten(start),
      word::DISCARD => self.parse_discard(start),
      // `WITH` may only prefix a query or a DML statement.
      _ if with.is_some() => Err(self.unexpected()),
      keyword if is_generic_stmt_word(keyword) => self.parse_generic_stmt(start),
      _ => Err(self.unexpected()),
    }
  }

  /// Returns the current keyword spelling when the token is a keyword.
  pub(crate) fn current_keyword(&self) -> &'static str {
    match self.cur.kind {
      TokenKind::Keyword { text, .. } => text,
      _ => "",
    }
  }

  /// Parses a query statement with an already-consumed `WITH` clause.
  fn parse_query_stmt(&mut self, with: Option<WithClause>, start: u32) -> Result<StmtId> {
    let stmt = self.guard(|parser| parser.parse_select_after_with(with, start))?;
    Ok(self.arena.push_stmt(Stmt::Select(stmt)))
  }

  /// Consumes a statement that has no dedicated grammar and keeps its span.
  pub(crate) fn parse_generic_stmt(&mut self, start: u32) -> Result<StmtId> {
    let keyword = self.current_word();
    self.skip_statement_tail()?;
    Ok(self.arena.push_stmt(Stmt::Generic(GenericStmt {
      keyword,
      span: self.span_from(start),
    })))
  }

  /// Parses `BEGIN [WORK|TRANSACTION] [modes]`.
  fn parse_begin(&mut self, start: u32, kind: TransactionKind) -> Result<StmtId> {
    self.bump()?;
    self.eat_word(word::WORK)?;
    self.eat_word(word::TRANSACTION)?;
    let mode_li = self.parse_mode_li()?;
    Ok(self.arena.push_stmt(Stmt::Transaction(TransactionStmt {
      kind,
      mode_li,
      savepoint: None,
      span: self.span_from(start),
    })))
  }

  /// Parses `START TRANSACTION [modes]`.
  fn parse_start_transaction(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.expect_word(word::TRANSACTION)?;
    let mode_li = self.parse_mode_li()?;
    Ok(self.arena.push_stmt(Stmt::Transaction(TransactionStmt {
      kind: TransactionKind::Start,
      mode_li,
      savepoint: None,
      span: self.span_from(start),
    })))
  }

  /// Collects transaction mode words up to the end of the statement.
  fn parse_mode_li(&mut self) -> Result<NodeList> {
    let mut mode_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    while !self.at_stmt_end() {
      if self.eat_tag(Tag::Comma)? {
        continue;
      }
      if matches!(self.tag(), Tag::String) {
        let literal = self.parse_literal()?;
        mode_li.push(literal.node());
      } else {
        let ident = self.parse_ident_any()?;
        mode_li.push(self.arena.push_ident(ident));
      }
    }
    Ok(self.arena.push_list(mode_li))
  }

  /// Parses `COMMIT [WORK|TRANSACTION] [AND [NO] CHAIN]` and `COMMIT PREPARED`.
  fn parse_commit(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    if self.eat_word(word::PREPARED)? {
      let gid = self.parse_transaction_gid()?;
      return Ok(self.arena.push_stmt(Stmt::Transaction(TransactionStmt {
        kind: TransactionKind::CommitPrepared,
        mode_li: NodeList::EMPTY,
        savepoint: Some(gid),
        span: self.span_from(start),
      })));
    }
    self.eat_word(word::WORK)?;
    self.eat_word(word::TRANSACTION)?;
    let mode_li = self.parse_chain_mode()?;
    Ok(self.arena.push_stmt(Stmt::Transaction(TransactionStmt {
      kind: TransactionKind::Commit,
      mode_li,
      savepoint: None,
      span: self.span_from(start),
    })))
  }

  /// Parses `ROLLBACK [WORK|TRANSACTION] [TO [SAVEPOINT] name | AND [NO] CHAIN]`.
  fn parse_rollback(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    if self.eat_word(word::PREPARED)? {
      let gid = self.parse_transaction_gid()?;
      return Ok(self.arena.push_stmt(Stmt::Transaction(TransactionStmt {
        kind: TransactionKind::RollbackPrepared,
        mode_li: NodeList::EMPTY,
        savepoint: Some(gid),
        span: self.span_from(start),
      })));
    }
    self.eat_word(word::WORK)?;
    self.eat_word(word::TRANSACTION)?;
    if self.eat_word(word::TO)? {
      self.eat_word(word::SAVEPOINT)?;
      let name = self.parse_name()?;
      return Ok(self.arena.push_stmt(Stmt::Transaction(TransactionStmt {
        kind: TransactionKind::RollbackTo,
        mode_li: NodeList::EMPTY,
        savepoint: Some(name),
        span: self.span_from(start),
      })));
    }
    let mode_li = self.parse_chain_mode()?;
    Ok(self.arena.push_stmt(Stmt::Transaction(TransactionStmt {
      kind: TransactionKind::Rollback,
      mode_li,
      savepoint: None,
      span: self.span_from(start),
    })))
  }

  /// Parses the optional `AND [NO] CHAIN` tail.
  fn parse_chain_mode(&mut self) -> Result<NodeList> {
    let mut mode_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    if self.eat_word(word::AND)? {
      mode_li.push(self.push_word_ident(word::AND));
      if self.eat_word(word::NO)? {
        mode_li.push(self.push_word_ident(word::NO));
      }
      self.expect_word(word::CHAIN)?;
      mode_li.push(self.push_word_ident(word::CHAIN));
    }
    Ok(self.arena.push_list(mode_li))
  }

  /// Parses `SAVEPOINT name`.
  fn parse_savepoint(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let name = self.parse_name()?;
    Ok(self.arena.push_stmt(Stmt::Transaction(TransactionStmt {
      kind: TransactionKind::Savepoint,
      mode_li: NodeList::EMPTY,
      savepoint: Some(name),
      span: self.span_from(start),
    })))
  }

  /// Parses `RELEASE [SAVEPOINT] name`.
  fn parse_release(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.eat_word(word::SAVEPOINT)?;
    let name = self.parse_name()?;
    Ok(self.arena.push_stmt(Stmt::Transaction(TransactionStmt {
      kind: TransactionKind::Release,
      mode_li: NodeList::EMPTY,
      savepoint: Some(name),
      span: self.span_from(start),
    })))
  }

  /// Parses `PREPARE TRANSACTION 'gid'` or `PREPARE name [(types)] AS stmt`.
  fn parse_prepare(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    if self.eat_word(word::TRANSACTION)? {
      let gid = self.parse_transaction_gid()?;
      return Ok(self.arena.push_stmt(Stmt::Transaction(TransactionStmt {
        kind: TransactionKind::Prepare,
        mode_li: NodeList::EMPTY,
        savepoint: Some(gid),
        span: self.span_from(start),
      })));
    }
    let name = self.parse_name()?;
    let mut type_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_tag(Tag::LParen)? && !self.eat_tag(Tag::RParen)? {
      loop {
        let ty = self.parse_type_name()?;
        type_li.push(ty);
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    self.expect_kw(word::AS)?;
    let query = self.parse_stmt()?;
    let type_li = self.arena.push_list(type_li);
    Ok(self.arena.push_stmt(Stmt::Prepare(PrepareStmt {
      name,
      type_li,
      query,
      span: self.span_from(start),
    })))
  }

  /// Parses `EXECUTE name [(args)]`.
  fn parse_execute(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let name = self.parse_name()?;
    let mut arg_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    if self.eat_tag(Tag::LParen)? && !self.eat_tag(Tag::RParen)? {
      loop {
        arg_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    let arg_li = self.arena.push_list(arg_li);
    Ok(self.arena.push_stmt(Stmt::Execute(ExecuteStmt {
      name,
      arg_li,
      span: self.span_from(start),
    })))
  }

  /// Parses `DEALLOCATE [PREPARE] { name | ALL }`.
  fn parse_deallocate(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.eat_word(word::PREPARE)?;
    let name = if self.eat_word(word::ALL)? {
      None
    } else {
      Some(self.parse_name()?)
    };
    Ok(self.arena.push_stmt(Stmt::Deallocate(DeallocateStmt {
      name,
      span: self.span_from(start),
    })))
  }

  /// Parses `SET`.
  fn parse_set(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let local = if self.eat_word(word::LOCAL)? {
      true
    } else {
      self.eat_word(word::SESSION)?;
      false
    };
    let _ = self.eat_word(word::SESSION)?;
    if self.is_kw(word::XML) {
      self.bump()?;
      self.expect_word(word::OPTION)?;
      let xml = self.push_word_ident(word::XML);
      let option = self.push_word_ident(word::OPTION);
      let name = self.arena.push_list([xml, option]);
      let value_li = self.parse_tolerant_word_li()?;
      return Ok(self.arena.push_stmt(Stmt::Set(SetStmt {
        local,
        name,
        value_li,
        is_default: false,
        span: self.span_from(start),
      })));
    }
    if self.eat_word(word::CONSTRAINTS)? {
      let node = self.push_word_ident(word::CONSTRAINTS);
      let name = self.arena.push_list([node]);
      let value_li = self.parse_tolerant_word_li()?;
      return Ok(self.arena.push_stmt(Stmt::Set(SetStmt {
        local,
        name,
        value_li,
        is_default: false,
        span: self.span_from(start),
      })));
    }
    if self.eat_word(word::TRANSACTION)? {
      let mode_li = self.parse_mode_li()?;
      let node = self.push_word_ident(word::TRANSACTION);
      let name = self.arena.push_list([node]);
      return Ok(self.arena.push_stmt(Stmt::Set(SetStmt {
        local,
        name,
        value_li: mode_li,
        is_default: false,
        span: self.span_from(start),
      })));
    }
    if self.is_kw(word::CHARACTERISTICS) {
      self.bump()?;
      self.eat_word(word::AS)?;
      if self.eat_word(word::TRANSACTION)? {
        let mode_li = self.parse_mode_li()?;
        let session = self.push_word_ident(word::SESSION);
        let characteristics = self.push_word_ident(word::CHARACTERISTICS);
        let name = self.arena.push_list([session, characteristics]);
        return Ok(self.arena.push_stmt(Stmt::Set(SetStmt {
          local,
          name,
          value_li: mode_li,
          is_default: false,
          span: self.span_from(start),
        })));
      }
      return self.parse_generic_stmt(start);
    }
    let direct =
      self.is_kw(word::TIME) || self.is_kw(word::ROLE) || self.is_kw(word::AUTHORIZATION);
    let name = if self.is_kw(word::TIME) {
      self.bump()?;
      self.expect_word(word::ZONE)?;
      let time = self.push_word_ident(word::TIME);
      let zone = self.push_word_ident(word::ZONE);
      self.arena.push_list([time, zone])
    } else if self.is_kw(word::ROLE) || self.is_kw(word::AUTHORIZATION) {
      let ident = self.parse_ident_any()?;
      let id = self.arena.push_ident(ident);
      self.arena.push_list([id])
    } else {
      self.parse_name_any()?
    };
    let mut is_default = false;
    if !direct {
      if self.eat_word(word::TO)? || self.eat_tag(Tag::Eq)? {
        if self.eat_word(word::DEFAULT)? {
          is_default = true;
        }
      } else {
        self.expect_word(word::FROM)?;
        self.eat_word(word::CURRENT)?;
      }
    } else if self.eat_word(word::DEFAULT)? {
      is_default = true;
    }
    let mut value_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    if !is_default && !self.at_stmt_end() {
      loop {
        value_li.push(self.parse_set_value()?);
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
    }
    let value_li = self.arena.push_list(value_li);
    Ok(self.arena.push_stmt(Stmt::Set(SetStmt {
      local,
      name,
      value_li,
      is_default,
      span: self.span_from(start),
    })))
  }

  /// Parses one `SET` value, keeping bare words as identifier nodes.
  fn parse_set_value(&mut self) -> Result<NodeId> {
    match &self.cur.kind {
      TokenKind::Ident { .. } => {
        let ident = self.parse_ident_any()?;
        Ok(self.arena.push_ident(ident))
      }
      TokenKind::Keyword { text, .. }
        if !matches!(*text, word::TRUE | word::FALSE | word::NULL) =>
      {
        let ident = self.parse_ident_any()?;
        Ok(self.arena.push_ident(ident))
      }
      _ => Ok(self.parse_expr()?.node()),
    }
  }

  /// Parses `SHOW name` or `SHOW ALL`.
  fn parse_show(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let name = self.parse_word_li()?;
    Ok(self.arena.push_stmt(Stmt::Show(ShowStmt {
      name,
      span: self.span_from(start),
    })))
  }

  /// Parses `RESET name` or `RESET ALL`.
  fn parse_reset(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let name = self.parse_word_li()?;
    Ok(self.arena.push_stmt(Stmt::Reset(ResetStmt {
      name,
      span: self.span_from(start),
    })))
  }

  /// Collects bare words up to the end of the statement.
  fn parse_word_li(&mut self) -> Result<NodeList> {
    let mut word_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    while !self.at_stmt_end() {
      if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let ident = self.parse_ident_any()?;
        word_li.push(self.arena.push_ident(ident));
      } else {
        self.bump()?;
      }
    }
    Ok(self.arena.push_list(word_li))
  }

  /// Parses `EXPLAIN [options] statement`.
  fn parse_explain(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_tag(Tag::LParen)? {
      if !self.eat_tag(Tag::RParen)? {
        loop {
          option_li.push(self.parse_explain_option()?);
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
      }
    } else {
      loop {
        if self.is_kw(word::ANALYZE) || self.is_kw(word::ANALYSE) {
          let option_start = self.cur.span.start();
          self.bump()?;
          let name = self.ident_from_static(word::ANALYZE);
          let span = self.span_from(option_start);
          option_li.push(self.arena.push(Node::ExplainOption(ExplainOption {
            name,
            value: None,
            span,
          })));
        } else if self.is_kw(word::VERBOSE) {
          let option_start = self.cur.span.start();
          self.bump()?;
          let name = self.ident_from_static(word::VERBOSE);
          let span = self.span_from(option_start);
          option_li.push(self.arena.push(Node::ExplainOption(ExplainOption {
            name,
            value: None,
            span,
          })));
        } else {
          break;
        }
      }
    }
    let query = self.parse_stmt()?;
    let option_li = self.arena.push_list(option_li);
    Ok(self.arena.push_stmt(Stmt::Explain(ExplainStmt {
      option_li,
      query,
      span: self.span_from(start),
    })))
  }

  /// Parses one `EXPLAIN (name [value])` option.
  fn parse_explain_option(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let name = self.parse_ident_any()?;
    let value = match &self.cur.kind {
      TokenKind::String { value, .. } => {
        let value = value.clone();
        self.bump()?;
        Some(CopyValue::String(value))
      }
      TokenKind::Number { text, .. } => {
        let text = *text;
        self.bump()?;
        Some(CopyValue::Number(text))
      }
      TokenKind::Keyword {
        text: word::TRUE, ..
      } => {
        self.bump()?;
        Some(CopyValue::Bool(true))
      }
      TokenKind::Keyword {
        text: word::FALSE, ..
      } => {
        self.bump()?;
        Some(CopyValue::Bool(false))
      }
      TokenKind::Ident { .. } | TokenKind::Keyword { .. } => {
        Some(CopyValue::Name(self.parse_ident_any()?))
      }
      _ => None,
    };
    Ok(self.arena.push(Node::ExplainOption(ExplainOption {
      name,
      value,
      span: self.span_from(start),
    })))
  }

  /// Parses `DO [LANGUAGE lang] code`.
  ///
  /// PostgreSQL accepts the language name either as an identifier or as a
  /// string literal (`LANGUAGE 'plpgsql'`), so both spellings parse here.
  fn parse_do(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    let mut language = NodeList::EMPTY;
    if self.eat_word(word::LANGUAGE)? {
      language = self.parse_do_language()?;
    }
    let code = self.parse_expr()?;
    if self.eat_word(word::LANGUAGE)? {
      language = self.parse_do_language()?;
    }
    Ok(self.arena.push_stmt(Stmt::Do(DoStmt {
      code,
      language,
      span: self.span_from(start),
    })))
  }

  /// Parses a `DO` language name given as an identifier or string literal.
  fn parse_do_language(&mut self) -> Result<NodeList> {
    if matches!(self.tag(), Tag::String) {
      let literal = self.parse_literal()?;
      Ok(self.arena.push_list([literal.node()]))
    } else {
      self.parse_name_any()
    }
  }

  /// Parses `USE TENANT name`.
  fn parse_use_tenant(&mut self, start: u32) -> Result<StmtId> {
    self.bump()?;
    self.expect_word(word::TENANT)?;
    let name = self.parse_name()?;
    Ok(self.arena.push_stmt(Stmt::UseTenant(UseTenantStmt {
      name,
      span: self.span_from(start),
    })))
  }

  /// Parses `VACUUM [(options)] [table [(columns)] [, ...]]`.
  fn parse_vacuum(&mut self, start: u32) -> Result<StmtId> {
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
  fn parse_analyze(&mut self, start: u32) -> Result<StmtId> {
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
  fn parse_call(&mut self, start: u32) -> Result<StmtId> {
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
  fn parse_refresh_mat_view(&mut self, start: u32) -> Result<StmtId> {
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
  fn parse_unlisten(&mut self, start: u32) -> Result<StmtId> {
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
  fn parse_discard(&mut self, start: u32) -> Result<StmtId> {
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
  fn parse_truncate_stmt(&mut self, start: u32) -> Result<StmtId> {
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
  fn parse_comment_stmt(&mut self, start: u32) -> Result<StmtId> {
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
  fn parse_listen_stmt(&mut self, start: u32) -> Result<StmtId> {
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
  fn parse_notify_stmt(&mut self, start: u32) -> Result<StmtId> {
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
  fn parse_transaction_gid(&mut self) -> Result<NodeList> {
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

/// Whether `text` starts a PostgreSQL statement kept as [`Stmt::Generic`].
///
/// Unknown words and modelled statements never reach this list, so a stray
/// identifier cannot silently become a generic statement.
fn is_generic_stmt_word(text: &str) -> bool {
  matches!(
    text,
    word::CHECKPOINT
      | word::CLOSE
      | word::CLUSTER
      | word::DECLARE
      | word::FETCH
      | word::IMPORT
      | word::LOAD
      | word::LOCK
      | word::MOVE
      | word::REASSIGN
      | word::REINDEX
      | word::REPACK
      | word::SECURITY
  )
}
