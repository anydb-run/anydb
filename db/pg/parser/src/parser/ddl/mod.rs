//! DDL statement dispatch and CREATE TABLE parsing.

use smallvec::SmallVec;

use super::Parser;
use crate::{
  CreateExtensionDef, CreateObject, CreateStmt, DatabaseDef, GenericDef, NodeId, NodeList,
  SchemaDef, Stmt, StmtId, TableDef, TenantDef,
  error::{ErrorKind, Result},
  keyword::{KeywordInfo, word},
  token::Tag,
};

mod alter;
mod grant;
mod object;
mod publication;
mod table;

impl<'a> Parser<'a> {
  /// Parses `CREATE`.
  pub(crate) fn parse_create_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.expect_kw(word::CREATE)?;
    let mut temporary = false;
    let mut unlogged = false;
    let mut or_replace = false;
    loop {
      if self.eat_word(word::TEMP)? || self.eat_word(word::TEMPORARY)? {
        temporary = true;
      } else if self.eat_word(word::UNLOGGED)? {
        unlogged = true;
      } else if self.eat_word(word::GLOBAL)? || self.eat_word(word::LOCAL)? {
        continue;
      } else if self.eat_kw(word::OR)? {
        self.expect_word(word::REPLACE)?;
        or_replace = true;
      } else if self.eat_word(word::RECURSIVE)? {
        continue;
      } else {
        break;
      }
    }
    // `TENANT` is a soft keyword arriving as an identifier.
    let object = if self.is_soft_kw(word::TENANT) {
      CreateObject::Tenant(self.parse_create_tenant()?)
    } else {
      match self.current_keyword() {
        word::DATABASE => CreateObject::Database(self.parse_create_database()?),
        word::EXTENSION => CreateObject::Extension(self.parse_create_extension()?),
        word::SCHEMA => CreateObject::Schema(self.parse_create_schema()?),
        word::TABLE => CreateObject::Table(self.parse_create_table(temporary, unlogged)?),
        word::INDEX => CreateObject::Index(self.parse_create_index(false)?),
        word::VIEW => CreateObject::View(self.parse_create_view(false)?),
        word::MATERIALIZED => {
          self.bump()?;
          CreateObject::View(self.parse_create_view(true)?)
        }
        word::SEQUENCE => CreateObject::Sequence(self.parse_create_sequence()?),
        word::TYPE => CreateObject::Type(self.parse_create_type()?),
        word::DOMAIN => CreateObject::Type(self.parse_create_domain()?),
        word::ROLE | word::USER => CreateObject::Role(self.parse_create_role()?),
        word::POLICY => CreateObject::Policy(self.parse_create_policy()?),
        word::TRIGGER | word::CONSTRAINT => CreateObject::Trigger(self.parse_create_trigger()?),
        word::FUNCTION | word::PROCEDURE => {
          CreateObject::Function(self.parse_create_function(or_replace)?)
        }
        word::PUBLICATION => CreateObject::Publication(self.parse_create_publication()?),
        word::SUBSCRIPTION => CreateObject::Subscription(self.parse_create_subscription()?),
        word::UNIQUE => {
          self.bump()?;
          CreateObject::Index(self.parse_create_index(true)?)
        }
        _ => {
          let kind = self.collect_kind_word_li()?;
          self.skip_statement_tail()?;
          CreateObject::Generic(GenericDef {
            kind,
            span: self.span_from(start),
          })
        }
      }
    };
    let if_not_exists = match &object {
      CreateObject::Tenant(def) => def.if_not_exists,
      CreateObject::Schema(def) => def.if_not_exists,
      CreateObject::Table(def) => def.if_not_exists,
      CreateObject::Index(def) => def.if_not_exists,
      CreateObject::View(def) => def.if_not_exists,
      CreateObject::Sequence(def) => def.if_not_exists,
      CreateObject::Type(def) => def.if_not_exists,
      CreateObject::Extension(def) => def.if_not_exists,
      _ => false,
    };
    Ok(self.arena.push_stmt(Stmt::Create(Box::new(CreateStmt {
      object,
      if_not_exists,
      span: self.span_from(start),
    }))))
  }

  /// Consumes `IF NOT EXISTS` when present.
  fn eat_if_not_exists(&mut self) -> Result<bool> {
    if self.is_kw(word::IF) {
      self.bump()?;
      self.expect_word(word::NOT)?;
      self.expect_word(word::EXISTS)?;
      Ok(true)
    } else {
      Ok(false)
    }
  }

  /// Consumes the leading word of an unmodelled object kind.
  fn collect_kind_word_li(&mut self) -> Result<NodeList> {
    let mut kind_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
      let ident = self.parse_ident_any()?;
      kind_li.push(self.arena.push_ident(ident));
    }
    Ok(self.arena.push_list(kind_li))
  }

  /// Parses `CREATE EXTENSION [IF NOT EXISTS] name [[WITH] [SCHEMA s] [VERSION v] [CASCADE]]`.
  fn parse_create_extension(&mut self) -> Result<CreateExtensionDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = self.parse_name_any()?;
    let _ = self.eat_word(word::WITH)?;
    let mut schema = None;
    let mut version = None;
    let mut cascade = false;
    while !self.at_stmt_end() {
      if self.eat_kw(word::SCHEMA)? {
        schema = Some(self.parse_name_any()?);
      } else if self.eat_word("version")? {
        version = Some(self.parse_expr()?);
      } else if self.eat_word("cascade")? {
        cascade = true;
      } else {
        break;
      }
    }
    Ok(CreateExtensionDef {
      name,
      if_not_exists,
      schema,
      version,
      cascade,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE DATABASE`.
  fn parse_create_database(&mut self) -> Result<DatabaseDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name_any()?;
    self.eat_word(word::WITH)?;
    let option_li = self.parse_tolerant_word_li()?;
    Ok(DatabaseDef {
      name,
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE TENANT`.
  fn parse_create_tenant(&mut self) -> Result<TenantDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = self.parse_name_any()?;
    let option_li = if self.eat_word(word::WITH)? && self.tag() == Tag::LParen {
      let option_li = self.parse_paren_option_li()?;
      self.arena.push_list(option_li)
    } else {
      NodeList::EMPTY
    };
    Ok(TenantDef {
      name,
      if_not_exists,
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE SCHEMA`.
  fn parse_create_schema(&mut self) -> Result<SchemaDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let if_not_exists = self.eat_if_not_exists()?;
    let (name, authorization) = if self.eat_word(word::AUTHORIZATION)? {
      (NodeList::EMPTY, self.parse_name_any()?)
    } else {
      let name = self.parse_name_any()?;
      let authorization = if self.eat_word(word::AUTHORIZATION)? {
        self.parse_name_any()?
      } else {
        NodeList::EMPTY
      };
      (name, authorization)
    };
    self.skip_statement_tail()?;
    Ok(SchemaDef {
      name,
      if_not_exists,
      authorization,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE TABLE`.
  fn parse_create_table(&mut self, temporary: bool, unlogged: bool) -> Result<TableDef> {
    self.guard(|parser| parser.parse_create_table_inner(temporary, unlogged))
  }

  /// Parses `CREATE TABLE` below the nesting-depth guard.
  fn parse_create_table_inner(&mut self, temporary: bool, unlogged: bool) -> Result<TableDef> {
    let start = self.cur.span.start();
    self.expect_kw(word::TABLE)?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = self.parse_name()?;
    let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let mut query = None;
    let open = self.snapshot();
    if self.eat_tag(Tag::LParen)? {
      let parsed = self.parse_table_element_li(&mut element_li);
      if let Err(error) = parsed {
        if matches!(error.kind, ErrorKind::Limit) {
          return Err(error);
        }
        self.restore(open)?;
        self.expect_tag(Tag::LParen)?;
        let _ = self.parse_column_name_li()?;
        self.expect_tag(Tag::RParen)?;
        // The parenthesized name list is only valid for `CREATE TABLE ... AS`;
        // consume intermediate clauses such as `ON COMMIT DELETE ROWS`.
        while !self.is_kw(word::AS) && !self.at_stmt_end() {
          if self.tag() == Tag::LParen {
            self.skip_balanced_paren()?;
          } else {
            self.bump()?;
          }
        }
        if !self.is_kw(word::AS) {
          return Err(self.unexpected());
        }
      }
    } else if self.eat_word(word::OF)? {
      let _ = self.parse_type_name_bare()?;
      self.skip_statement_tail()?;
    } else if self.eat_word(word::PARTITION)? || self.eat_word(word::LIKE)? {
      self.skip_statement_tail()?;
    } else if self.eat_word(word::AS)? {
      query = Some(self.parse_stmt()?);
    }
    loop {
      if self.at_stmt_end() {
        break;
      }
      if self.eat_word(word::INHERITS)? {
        let _ = self.parse_paren_name_li()?;
      } else if self.eat_word(word::PARTITION)? {
        self.skip_statement_tail()?;
      } else if self.eat_word(word::USING)? {
        let _ = self.parse_name_any()?;
      } else if self.eat_word(word::WITH)? {
        if self.tag() == Tag::LParen {
          option_li.extend(self.parse_paren_option_li()?);
        } else {
          let _ = self.eat_word(word::NO)?;
          self.expect_word(word::DATA)?;
        }
      } else if self.eat_word(word::WITHOUT)? {
        let _ = self.eat_word(word::OIDS)?;
      } else if self.eat_word(word::ON)? {
        self.skip_statement_tail()?;
      } else if self.eat_word(word::TABLESPACE)? {
        let _ = self.parse_name_any()?;
      } else if self.eat_word(word::AS)? {
        query = Some(self.parse_stmt()?);
      } else if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      } else {
        return Err(self.unexpected());
      }
    }
    Ok(TableDef {
      name,
      if_not_exists,
      temporary,
      unlogged,
      element_li: self.arena.push_list(element_li),
      option_li: self.arena.push_list(option_li),
      query,
      span: self.span_from(start),
    })
  }

  /// Parses a type name without typmod, used by `CREATE TABLE ... OF type`.
  fn parse_type_name_bare(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let mut part_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let first = self.parse_ident_where(KeywordInfo::is_type_func_name)?;
    part_li.push(self.arena.push_ident(first));
    while self.eat_tag(Tag::Dot)? {
      let part = self.parse_ident_where(KeywordInfo::is_type_func_name)?;
      part_li.push(self.arena.push_ident(part));
    }
    let name = self.arena.push_list(part_li);
    Ok(self.push_type(name, NodeList::EMPTY, 0, self.span_from(start)))
  }
}
