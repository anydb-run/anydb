//! DROP and REASSIGN OWNED parsing.

use super::*;

impl<'a> Parser<'a> {
  /// Parses `DROP`.
  pub(crate) fn parse_drop_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.expect_kw(word::DROP)?;
    let kind = if self.is_soft_kw(word::ORG) {
      self.bump()?;
      DropKind::Org
    } else {
      match self.current_keyword() {
        word::DATABASE => {
          self.bump()?;
          DropKind::Database
        }
        word::EXTENSION => {
          self.bump()?;
          DropKind::Extension
        }
        word::SCHEMA => {
          self.bump()?;
          DropKind::Schema
        }
        word::TABLE => {
          self.bump()?;
          DropKind::Table
        }
        word::INDEX => {
          self.bump()?;
          self.eat_word(word::CONCURRENTLY)?;
          DropKind::Index
        }
        word::VIEW => {
          self.bump()?;
          DropKind::View
        }
        word::MATERIALIZED => {
          self.bump()?;
          self.expect_word(word::VIEW)?;
          DropKind::MaterializedView
        }
        word::SEQUENCE => {
          self.bump()?;
          DropKind::Sequence
        }
        word::TYPE => {
          self.bump()?;
          DropKind::Type
        }
        word::DOMAIN => {
          self.bump()?;
          DropKind::Domain
        }
        word::ROLE | word::USER => {
          self.bump()?;
          DropKind::Role
        }
        word::POLICY => {
          self.bump()?;
          DropKind::Policy
        }
        word::TRIGGER => {
          self.bump()?;
          DropKind::Trigger
        }
        word::FUNCTION | word::PROCEDURE | word::ROUTINE => {
          self.bump()?;
          DropKind::Function
        }
        word::PUBLICATION => {
          self.bump()?;
          DropKind::Publication
        }
        word::SUBSCRIPTION => {
          self.bump()?;
          DropKind::Subscription
        }
        word::OWNED => {
          self.bump()?;
          DropKind::Owned
        }
        "access" | "aggregate" | "cast" | "collation" | "conversion" | "event" | "foreign"
        | "group" | "language" | "operator" | "rule" | "server" | "statistics" | "tablespace"
        | "text" | "transform" => {
          self.bump()?;
          DropKind::Generic
        }
        _ => return Err(self.unexpected()),
      }
    };
    if kind == DropKind::Owned {
      self.expect_word(word::BY)?;
      let mut name_li: SmallVec<[NodeId; 8]> = SmallVec::new();
      loop {
        let ident = self.parse_ident_any()?;
        name_li.push(self.arena.push_ident(ident));
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      let behavior = if self.eat_word(word::CASCADE)? {
        Some(DropBehavior::Cascade)
      } else if self.eat_word(word::RESTRICT)? {
        Some(DropBehavior::Restrict)
      } else {
        None
      };
      if !self.at_stmt_end() {
        return Err(self.unexpected());
      }
      let name_li = self.arena.push_list(name_li);
      return Ok(self.arena.push_stmt(Stmt::Drop(DropStmt {
        kind,
        if_exists: false,
        name_li,
        behavior,
        force: false,
        span: self.span_from(start),
      })));
    }
    let if_exists = if self.is_kw(word::IF) {
      self.bump()?;
      self.expect_word(word::EXISTS)?;
      true
    } else {
      false
    };
    if matches!(kind, DropKind::Generic) {
      if self.at_stmt_end() {
        return Err(self.unexpected());
      }
      let mut depth = 0_u32;
      while !self.at_stmt_end() {
        match self.tag() {
          Tag::LParen | Tag::LBracket => depth += 1,
          Tag::RParen | Tag::RBracket => {
            if depth == 0 {
              return Err(self.unexpected());
            }
            depth -= 1;
          }
          _ => {}
        }
        self.bump()?;
      }
      if depth != 0 {
        return Err(self.unexpected());
      }
      return Ok(self.arena.push_stmt(Stmt::Drop(DropStmt {
        kind,
        if_exists,
        name_li: NodeList::EMPTY,
        behavior: None,
        force: false,
        span: self.span_from(start),
      })));
    }
    let name_li = self.parse_drop_name_li(kind)?;
    let behavior = if self.eat_word(word::CASCADE)? {
      Some(DropBehavior::Cascade)
    } else if self.eat_word(word::RESTRICT)? {
      Some(DropBehavior::Restrict)
    } else {
      None
    };
    let mut force = false;
    let has_with = self.eat_word(word::WITH)?;
    if has_with || (kind == DropKind::Database && self.tag() == Tag::LParen) {
      if kind != DropKind::Database {
        return Err(self.unexpected());
      }
      self.expect_tag(Tag::LParen)?;
      loop {
        if self.eat_word(word::FORCE)? {
          force = if matches!(self.tag(), Tag::Comma | Tag::RParen) {
            true
          } else {
            self.parse_database_bool()?
          };
        } else {
          return Err(self.unexpected());
        }
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    if !self.at_stmt_end() {
      return Err(self.unexpected());
    }
    Ok(self.arena.push_stmt(Stmt::Drop(DropStmt {
      kind,
      if_exists,
      name_li,
      behavior,
      force,
      span: self.span_from(start),
    })))
  }

  /// Parses comma-separated object references of `DROP`.
  fn parse_drop_name_li(&mut self, kind: DropKind) -> Result<NodeList> {
    let mut name_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      if self.at_stmt_end()
        || self.is_kw(word::CASCADE)
        || self.is_kw(word::RESTRICT)
        || self.is_kw(word::WITH)
        || (kind == DropKind::Database && self.tag() == Tag::LParen)
      {
        break;
      }
      let start = self.cur.span.start();
      if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let part_li = self.parse_name()?;
        if kind == DropKind::Function {
          let arg_li = if self.tag() == Tag::LParen {
            self.bump()?;
            Some(self.parse_routine_arg_li()?)
          } else {
            None
          };
          let span = self.span_from(start);
          name_li.push(self.arena.push(Node::RoutineName {
            part_li,
            arg_li,
            span,
          }));
        } else {
          name_li.push(self.arena.push(Node::Name {
            part_li,
            span: self.span_from(start),
          }));
        }
      } else {
        return Err(self.unexpected());
      }
      if self.eat_word(word::ON)? {
        let table_start = self.cur.span.start();
        let part_li = self.parse_name()?;
        name_li.push(self.arena.push(Node::Name {
          part_li,
          span: self.span_from(table_start),
        }));
      }
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    if name_li.is_empty() {
      return Err(self.unexpected());
    }
    Ok(self.arena.push_list(name_li))
  }

  /// Parses `REASSIGN OWNED BY role_list TO new_role`.
  pub(crate) fn parse_reassign_owned_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.expect_kw(word::REASSIGN)?;
    self.expect_word(word::OWNED)?;
    self.expect_word(word::BY)?;
    let mut old_role_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let ident = self.parse_ident_any()?;
      old_role_li.push(self.arena.push_ident(ident));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_kw(word::TO)?;
    let role = self.parse_ident_any()?;
    let role_id = self.arena.push_ident(role);
    let new_role = self.arena.push_list([role_id]);
    let old_role_li = self.arena.push_list(old_role_li);
    Ok(self.arena.push_stmt(Stmt::ReassignOwned(ReassignOwnedStmt {
      old_role_li,
      new_role,
      span: self.span_from(start),
    })))
  }
}
