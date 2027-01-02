//! DDL statement dispatch and CREATE TABLE parsing.

use smallvec::SmallVec;

use super::Parser;
use crate::{
  CreateExtensionDef, CreateObject, CreateStmt, DatabaseDef, DatabaseOpts, GenericDef, Node,
  NodeId, NodeList, OperatorClassDef, OrgDef, SchemaDef, Stmt, StmtId, TableDef, TablePartition,
  error::{ErrorKind, Result},
  keyword::{KeywordInfo, word},
  token::{Tag, TokenKind},
};

mod alter;
mod grant;
mod object;
mod partition;
mod publication;
mod table;

/// Parsed `CREATE DATABASE` / `ALTER DATABASE` components (`GV8_06`).
pub(super) struct ParsedDatabaseOpts {
  pub option_li: NodeList,
  pub owner: Option<NodeList>,
  pub opts: DatabaseOpts,
}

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
    // `ORG` is a soft keyword arriving as an identifier.
    let object = if self.is_soft_kw(word::ORG) {
      CreateObject::Org(self.parse_create_org()?)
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
        word::ROLE | word::USER => CreateObject::Role(self.parse_role_def()?),
        word::POLICY => CreateObject::Policy(self.parse_create_policy()?),
        word::TRIGGER | word::CONSTRAINT => {
          CreateObject::Trigger(self.parse_create_trigger(or_replace)?)
        }
        word::FUNCTION | word::PROCEDURE => {
          CreateObject::Function(self.parse_create_function(or_replace)?)
        }
        word::PUBLICATION => CreateObject::Publication(self.parse_create_publication()?),
        word::SUBSCRIPTION => CreateObject::Subscription(self.parse_create_subscription()?),
        word::OPERATOR => CreateObject::OperatorClass(self.parse_create_operator_class()?),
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
      CreateObject::Org(def) => def.if_not_exists,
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
    let parsed = self.parse_database_options(false)?;
    Ok(DatabaseDef {
      name,
      option_li: parsed.option_li,
      owner: parsed.owner,
      opts: parsed.opts,
      span: self.span_from(start),
    })
  }

  /// Parses structured `CREATE DATABASE` / `ALTER DATABASE` options in place (`GV8_06`).
  pub(super) fn parse_database_options(
    &mut self,
    allow_rename: bool,
  ) -> Result<ParsedDatabaseOpts> {
    let mut option_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    let mut owner = None;
    let mut opts = DatabaseOpts::default();
    while !self.at_stmt_end() {
      if allow_rename && self.eat_word("rename")? {
        self.expect_word(word::TO)?;
        let target = self.parse_ident_any()?;
        opts.rename_to = Some(target.as_str().to_owned());
        option_li.push(self.arena.push_ident(target));
        continue;
      }
      if self.is_kw(word::OWNER) && self.peek_is_word(word::TO)? {
        self.bump()?;
        self.bump()?;
        let role_li = self.parse_name_any()?;
        if let Some(role) = self.last_name_ident(role_li) {
          opts.owner = Some(role);
        }
        owner = Some(role_li);
        continue;
      }
      if self.eat_kw(word::SET)? {
        let guc = self.parse_ident_any()?;
        let guc_name = guc.as_str().to_owned();
        if self.eat_kw(word::FROM)? {
          self.expect_word("current")?;
          opts.from_current_li.push(guc_name);
          continue;
        }
        if !self.eat_tag(Tag::Eq)? {
          self.expect_word(word::TO)?;
        }
        let mut val = self.parse_database_set_val()?;
        while self.eat_tag(Tag::Comma)? {
          val.push_str(", ");
          val.push_str(&self.parse_database_set_val()?);
        }
        opts.set_param_li.push((guc_name, val));
        continue;
      }
      if self.eat_word("reset")? {
        let guc = self.parse_ident_any()?;
        opts.reset_param_li.push(guc.as_str().to_owned());
        continue;
      }
      let key_ident = self.parse_ident_any()?;
      option_li.push(self.arena.push_ident(key_ident.clone()));
      let key = key_ident.as_str();
      if key.eq_ignore_ascii_case("template") {
        self.eat_tag(Tag::Eq)?;
        let tpl = self.parse_ident_any()?;
        opts.template = Some(tpl.as_str().to_owned());
        option_li.push(self.arena.push_ident(tpl));
      } else if key.eq_ignore_ascii_case("owner") {
        self.eat_tag(Tag::Eq)?;
        let role = self.parse_ident_any()?;
        opts.owner = Some(role.as_str().to_owned());
        option_li.push(self.arena.push_ident(role));
      } else if key.eq_ignore_ascii_case("is_template") {
        self.eat_tag(Tag::Eq)?;
        opts.is_template = Some(self.parse_database_bool()?);
      } else if key.eq_ignore_ascii_case("allow_connections") {
        self.eat_tag(Tag::Eq)?;
        opts.allow_connections = Some(self.parse_database_bool()?);
      } else if key.eq_ignore_ascii_case("connection") {
        self.expect_word("limit")?;
        self.eat_tag(Tag::Eq)?;
        self.eat_tag(Tag::Minus)?;
        if !matches!(self.tag(), Tag::Number) {
          return Err(self.unexpected());
        }
        self.bump()?;
      } else if key.eq_ignore_ascii_case("encoding")
        || key.eq_ignore_ascii_case("lc_collate")
        || key.eq_ignore_ascii_case("lc_ctype")
        || key.eq_ignore_ascii_case("locale")
        || key.eq_ignore_ascii_case("locale_provider")
        || key.eq_ignore_ascii_case("icu_locale")
        || key.eq_ignore_ascii_case("icu_rules")
        || key.eq_ignore_ascii_case("builtin_locale")
        || key.eq_ignore_ascii_case("tablespace")
        || key.eq_ignore_ascii_case("oid")
        || key.eq_ignore_ascii_case("strategy")
      {
        self.eat_tag(Tag::Eq)?;
        self.parse_database_set_val()?;
      } else {
        return Err(self.unexpected());
      }
    }
    Ok(ParsedDatabaseOpts {
      option_li: self.arena.push_list(option_li),
      owner,
      opts,
    })
  }

  fn last_name_ident(&self, list: NodeList) -> Option<String> {
    self
      .arena
      .list_slice(list)
      .last()
      .and_then(|&id| match self.arena.node(id) {
        Node::Ident(ident) => Some(ident.as_str().to_owned()),
        _ => None,
      })
  }

  /// Parses a single database boolean option value (`TRUE`/`FALSE`/`ON`/`OFF`/`1`/`0`).
  pub(super) fn parse_database_bool(&mut self) -> Result<bool> {
    match &self.cur.kind {
      TokenKind::Number { text, .. } => {
        let val = match *text {
          "1" => true,
          "0" => false,
          _ => return Err(self.unexpected()),
        };
        self.bump()?;
        Ok(val)
      }
      TokenKind::Ident { .. } | TokenKind::Keyword { .. } => {
        let ident = self.parse_ident_any()?;
        match ident.as_str().to_ascii_lowercase().as_str() {
          "true" | "on" | "yes" | "1" => Ok(true),
          "false" | "off" | "no" | "0" => Ok(false),
          _ => Err(self.unexpected()),
        }
      }
      _ => Err(self.unexpected()),
    }
  }

  fn parse_database_set_val(&mut self) -> Result<String> {
    if self.eat_kw(word::DEFAULT)? {
      return Ok(String::from("0"));
    }
    match &self.cur.kind {
      TokenKind::String { value, .. } => {
        let out = value.to_string();
        self.bump()?;
        Ok(out)
      }
      TokenKind::Number { text, .. } => {
        let mut out = (*text).to_owned();
        self.bump()?;
        if matches!(
          self.cur.kind,
          TokenKind::Ident { quoted: false, .. } | TokenKind::Keyword { .. }
        ) && matches!(
          self.cur.span.slice(self.src).to_ascii_lowercase().as_str(),
          "us" | "ms" | "s" | "min" | "h" | "d"
        ) {
          out.push_str(self.cur.span.slice(self.src));
          self.bump()?;
        }
        Ok(out)
      }
      TokenKind::Ident { .. } | TokenKind::Keyword { .. } => {
        Ok(self.parse_ident_any()?.as_str().to_owned())
      }
      _ => Err(self.unexpected()),
    }
  }

  /// Parses `CREATE ORG`.
  fn parse_create_org(&mut self) -> Result<OrgDef> {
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
    Ok(OrgDef {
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
      owner: None,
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
    let mut column_li = NodeList::EMPTY;
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let mut query = None;
    let mut with_data = None;
    let mut partition = None;
    let open = self.snapshot();
    if self.is_kw(word::PARTITION) && self.peek_is_word(word::OF)? {
      partition = Some(TablePartition::Of(self.parse_partition_of_clause()?));
    } else if self.eat_tag(Tag::LParen)? {
      let parsed = self.parse_table_element_li(&mut element_li);
      if let Err(error) = parsed {
        if matches!(error.kind, ErrorKind::Limit) {
          return Err(error);
        }
        self.restore(open)?;
        self.expect_tag(Tag::LParen)?;
        column_li = self.parse_column_name_li()?;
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
    } else if self.eat_word(word::LIKE)? {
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
      } else if self.is_kw(word::PARTITION) && self.peek_is_word(word::BY)? {
        let part_by = self.parse_partition_by_clause()?;
        match &mut partition {
          None => partition = Some(TablePartition::By(part_by)),
          Some(TablePartition::Of(of)) => of.subpartition = Some(part_by),
          Some(TablePartition::By(_)) => {}
        }
      } else if self.eat_word(word::PARTITION)? {
        self.skip_statement_tail()?;
      } else if self.eat_word(word::USING)? {
        let _ = self.parse_name_any()?;
      } else if self.eat_word(word::WITH)? {
        if self.tag() == Tag::LParen {
          option_li.extend(self.parse_paren_option_li()?);
        } else {
          let has_no = self.eat_word(word::NO)?;
          self.expect_word(word::DATA)?;
          with_data = Some(!has_no);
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
      column_li,
      option_li: self.arena.push_list(option_li),
      query,
      with_data,
      partition,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE OPERATOR CLASS qualified_name ...`.
  fn parse_create_operator_class(&mut self) -> Result<OperatorClassDef> {
    let start = self.cur.span.start();
    self.expect_word(word::OPERATOR)?;
    let name = if self.eat_word("class")? {
      Some(self.parse_name_any()?)
    } else {
      None
    };
    self.skip_statement_tail()?;
    Ok(OperatorClassDef {
      name,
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
