//! DDL and privilege statements.

use anydb_sql_ir::PolicyCommand;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  ast::{
    AlterAction, AlterActionKind, AlterExtensionAction, AlterExtensionDef, AlterObject,
    AlterPublication, AlterStmt, AlterSubscription, AlterTable, AlterTenant, ColumnDef, Constraint,
    CreateExtensionDef, CreateObject, CreateStmt, DatabaseDef, DropBehavior, DropKind, DropStmt,
    ExprAstId, FunctionArg, FunctionDef, GenericDef, GrantObject, GrantStmt, IndexDef, Node,
    NodeId, NodeList, PolicyDef, PublicationAction, PublicationDef, PublicationTable, RoleDef,
    SchemaDef, SequenceDef, Stmt, StmtId, SubscriptionAction, SubscriptionDef, TableConstraint,
    TableDef, TenantAction, TenantDef, TriggerDef, TriggerTiming, TypeDef, TypeDefKind, ViewDef,
  },
  error::{ErrorKind, Result},
  keyword::{KeywordInfo, word},
  token::{Tag, TokenKind},
};

/// Publication objects collected from one `FOR` or `ALTER` action.
#[derive(Default)]
struct PublicationObject {
  /// `TABLE` entries.
  table_li: SmallVec<[NodeId; 4]>,
  /// `TABLES IN SCHEMA` entries.
  schema_li: SmallVec<[NodeId; 4]>,
  /// `EXCEPT (TABLE ...)` entries.
  except_li: SmallVec<[NodeId; 4]>,
  /// Whether `ALL TABLES` was present.
  all_relation: bool,
  /// Whether `ALL SEQUENCES` was present.
  all_sequence: bool,
}

impl<'a> Parser<'a> {
  /// Parses `CREATE`.
  pub(crate) fn parse_create_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.expect_kw(word::CREATE)?;
    let mut temporary = false;
    let mut unlogged = false;
    loop {
      if self.eat_word(word::TEMP)? || self.eat_word(word::TEMPORARY)? {
        temporary = true;
      } else if self.eat_word(word::UNLOGGED)? {
        unlogged = true;
      } else if self.eat_word(word::GLOBAL)? || self.eat_word(word::LOCAL)? {
        continue;
      } else if self.eat_kw(word::OR)? {
        self.expect_word(word::REPLACE)?;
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
        word::FUNCTION | word::PROCEDURE => CreateObject::Function(self.parse_create_function()?),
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
    Ok(self.arena.push_stmt(Stmt::Create(CreateStmt {
      object,
      if_not_exists,
      span: self.span_from(start),
    })))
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

  /// Parses `CREATE PUBLICATION`.
  fn parse_create_publication(&mut self) -> Result<PublicationDef> {
    let start = self.cur.span.start();
    self.expect_kw(word::PUBLICATION)?;
    let name = self.parse_name()?;
    let object = if self.eat_kw(word::FOR)? {
      self.parse_publication_object_li()?
    } else {
      PublicationObject::default()
    };
    let option_li = self.parse_with_option_li()?;
    Ok(PublicationDef {
      name,
      all_relation: object.all_relation,
      all_sequence: object.all_sequence,
      table_li: self.arena.push_list(object.table_li),
      schema_li: self.arena.push_list(object.schema_li),
      except_li: self.arena.push_list(object.except_li),
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE SUBSCRIPTION`.
  fn parse_create_subscription(&mut self) -> Result<SubscriptionDef> {
    let start = self.cur.span.start();
    self.expect_kw(word::SUBSCRIPTION)?;
    let name = self.parse_name()?;
    self.expect_kw(word::CONNECTION)?;
    let conninfo = Some(self.parse_connection_string()?);
    self.expect_kw(word::PUBLICATION)?;
    let publication_li = self.parse_name_node_li()?;
    let option_li = self.parse_with_option_li()?;
    Ok(SubscriptionDef {
      name,
      conninfo,
      publication_li,
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses the single-quoted connection string of a subscription.
  fn parse_connection_string(&mut self) -> Result<ExprAstId> {
    if !matches!(self.tag(), Tag::String) {
      return Err(self.unexpected());
    }
    self.parse_literal()
  }

  /// Parses an optional `WITH (...)` option list.
  fn parse_with_option_li(&mut self) -> Result<NodeList> {
    if self.eat_kw(word::WITH)? && self.tag() == Tag::LParen {
      let option_li = self.parse_paren_option_li()?;
      return Ok(self.arena.push_list(option_li));
    }
    Ok(NodeList::EMPTY)
  }

  /// Parses one comma-separated publication object list.
  ///
  /// Continuation items inherit the kind of the preceding explicit object:
  /// bare names after `TABLES IN SCHEMA` stay schemas, bare names after
  /// `TABLE` stay tables.
  fn parse_publication_object_li(&mut self) -> Result<PublicationObject> {
    let mut object = PublicationObject::default();
    let mut schema_context = false;
    loop {
      if self.is_kw(word::ALL) {
        self.bump()?;
        if self.eat_kw(word::TABLES)? {
          object.all_relation = true;
          if self.eat_kw(word::EXCEPT)? {
            self.expect_tag(Tag::LParen)?;
            loop {
              let _ = self.eat_kw(word::TABLE)?;
              let table = self.parse_publication_table()?;
              object.except_li.push(table);
              if !self.eat_tag(Tag::Comma)? {
                break;
              }
            }
            self.expect_tag(Tag::RParen)?;
          }
        } else {
          self.expect_kw(word::SEQUENCES)?;
          object.all_sequence = true;
        }
        schema_context = false;
      } else if self.is_kw(word::TABLES) && self.peek_is_kw(word::IN)? {
        self.bump()?;
        self.expect_kw(word::IN)?;
        self.expect_kw(word::SCHEMA)?;
        object.schema_li.push(self.parse_publication_schema()?);
        schema_context = true;
      } else if self.is_kw(word::CURRENT_SCHEMA) {
        let start = self.cur.span.start();
        self.bump()?;
        let id = self.push_word_ident(word::CURRENT_SCHEMA);
        let part_li = self.arena.push_list([id]);
        let span = self.span_from(start);
        object
          .schema_li
          .push(self.arena.push(Node::Name { part_li, span }));
        schema_context = true;
      } else {
        let explicit_table = self.eat_kw(word::TABLE)?;
        if !explicit_table && schema_context {
          object.schema_li.push(self.parse_publication_schema()?);
        } else {
          object.table_li.push(self.parse_publication_table()?);
          schema_context = false;
        }
      }
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(object)
  }

  /// Parses one `TABLES IN SCHEMA` name with its optional column list.
  fn parse_publication_schema(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let part_li = self.parse_name_any()?;
    let _ = self.parse_paren_name_li()?;
    Ok(self.arena.push(Node::Name {
      part_li,
      span: self.span_from(start),
    }))
  }

  /// Parses one `TABLE` publication object.
  fn parse_publication_table(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let _ = self.eat_kw(word::ONLY)?;
    let table = if self.tag() == Tag::LParen {
      self.bump()?;
      let name = self.parse_name_any()?;
      self.expect_tag(Tag::RParen)?;
      name
    } else {
      self.parse_name_any()?
    };
    let _ = self.eat_tag(Tag::Star)?;
    let column_li = self.parse_paren_name_li()?;
    let where_clause = if self.eat_kw(word::WHERE)? {
      self.expect_tag(Tag::LParen)?;
      let expr = self.parse_expr()?;
      self.expect_tag(Tag::RParen)?;
      Some(expr)
    } else {
      None
    };
    Ok(self.arena.push(Node::PublicationTable(PublicationTable {
      table,
      column_li,
      where_clause,
      span: self.span_from(start),
    })))
  }

  /// Parses `ALTER TENANT`.
  fn parse_alter_tenant(&mut self) -> Result<(AlterTenant, bool)> {
    let start = self.cur.span.start();
    self.bump()?;
    let mut if_exists = false;
    if self.eat_kw(word::IF)? {
      self.expect_kw(word::EXISTS)?;
      if_exists = true;
    }
    let name = self.parse_name_any()?;
    let mut option_li = NodeList::EMPTY;
    let mut new_name = None;
    let action = if self.eat_kw(word::SET)? {
      let li = self.parse_paren_option_li()?;
      option_li = self.arena.push_list(li);
      TenantAction::Set
    } else if self.eat_word(word::RENAME)? {
      self.expect_kw(word::TO)?;
      new_name = Some(self.parse_name_any()?);
      TenantAction::Rename
    } else {
      return Err(self.unexpected());
    };
    Ok((
      AlterTenant {
        name,
        action,
        option_li,
        new_name,
        span: self.span_from(start),
      },
      if_exists,
    ))
  }

  /// Parses `ALTER PUBLICATION`.
  fn parse_alter_publication(&mut self) -> Result<AlterPublication> {
    let start = self.cur.span.start();
    self.expect_kw(word::PUBLICATION)?;
    let name = self.parse_name()?;
    let mut object = PublicationObject::default();
    let mut option_li = NodeList::EMPTY;
    let mut owner = None;
    let mut new_name = None;
    let action = if self.eat_kw(word::ADD)? {
      object = self.parse_publication_object_li()?;
      PublicationAction::AddTable
    } else if self.eat_kw(word::SET)? {
      if self.tag() == Tag::LParen {
        let li = self.parse_paren_option_li()?;
        option_li = self.arena.push_list(li);
        PublicationAction::SetOption
      } else {
        object = self.parse_publication_object_li()?;
        PublicationAction::SetTable
      }
    } else if self.eat_kw(word::DROP)? {
      object = self.parse_publication_object_li()?;
      PublicationAction::DropTable
    } else if self.eat_word(word::OWNER)? {
      self.expect_kw(word::TO)?;
      owner = Some(self.parse_name_any()?);
      PublicationAction::Owner
    } else if self.eat_word(word::RENAME)? {
      self.expect_kw(word::TO)?;
      new_name = Some(self.parse_name_any()?);
      PublicationAction::Rename
    } else {
      return Err(self.unexpected());
    };
    Ok(AlterPublication {
      name,
      action,
      all_relation: object.all_relation,
      all_sequence: object.all_sequence,
      table_li: self.arena.push_list(object.table_li),
      schema_li: self.arena.push_list(object.schema_li),
      except_li: self.arena.push_list(object.except_li),
      option_li,
      owner,
      new_name,
      span: self.span_from(start),
    })
  }

  /// Parses `ALTER SUBSCRIPTION`.
  fn parse_alter_subscription(&mut self) -> Result<AlterSubscription> {
    let start = self.cur.span.start();
    self.expect_kw(word::SUBSCRIPTION)?;
    let name = self.parse_name()?;
    let mut conninfo = None;
    let mut publication_li = NodeList::EMPTY;
    let mut option_li = NodeList::EMPTY;
    let mut owner = None;
    let mut new_name = None;
    let action = if self.eat_kw(word::CONNECTION)? {
      conninfo = Some(self.parse_connection_string()?);
      SubscriptionAction::Connection
    } else if self.eat_kw(word::SET)? {
      if self.tag() == Tag::LParen {
        let li = self.parse_paren_option_li()?;
        option_li = self.arena.push_list(li);
        SubscriptionAction::SetOption
      } else {
        self.expect_kw(word::PUBLICATION)?;
        publication_li = self.parse_name_node_li()?;
        option_li = self.parse_with_option_li()?;
        SubscriptionAction::SetPublication
      }
    } else if self.eat_kw(word::REFRESH)? {
      self.expect_kw(word::PUBLICATION)?;
      option_li = self.parse_with_option_li()?;
      SubscriptionAction::RefreshPublication
    } else if self.eat_word(word::ENABLE)? {
      SubscriptionAction::Enable
    } else if self.eat_word(word::DISABLE)? {
      SubscriptionAction::Disable
    } else if self.eat_word(word::OWNER)? {
      self.expect_kw(word::TO)?;
      owner = Some(self.parse_name_any()?);
      SubscriptionAction::Owner
    } else if self.eat_word(word::RENAME)? {
      self.expect_kw(word::TO)?;
      new_name = Some(self.parse_name_any()?);
      SubscriptionAction::Rename
    } else {
      return Err(self.unexpected());
    };
    Ok(AlterSubscription {
      name,
      action,
      conninfo,
      publication_li,
      option_li,
      owner,
      new_name,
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

  /// Parses the parenthesized element list of `CREATE TABLE`.
  fn parse_table_element_li(&mut self, element_li: &mut SmallVec<[NodeId; 8]>) -> Result<()> {
    if self.eat_tag(Tag::RParen)? {
      return Ok(());
    }
    loop {
      if self.is_kw(word::LIKE) {
        self.bump()?;
        let _ = self.parse_name()?;
        while !self.at_stmt_end() && !matches!(self.tag(), Tag::Comma | Tag::RParen) {
          self.bump()?;
        }
      } else if self.starts_table_constraint() {
        let constraint = self.parse_table_constraint()?;
        element_li.push(constraint);
      } else {
        let column = self.parse_column_def()?;
        element_li.push(column);
      }
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_tag(Tag::RParen)?;
    Ok(())
  }

  /// Whether the current token starts a table constraint.
  fn starts_table_constraint(&self) -> bool {
    matches!(
      self.current_keyword(),
      word::CONSTRAINT
        | word::PRIMARY
        | word::UNIQUE
        | word::CHECK
        | word::FOREIGN
        | word::EXCLUDE
        | word::NOT
        | word::NULL
    )
  }

  /// Parses a parenthesized `name [= value], ...` option list.
  pub(crate) fn parse_paren_option_li(&mut self) -> Result<SmallVec<[NodeId; 4]>> {
    self.expect_tag(Tag::LParen)?;
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if !self.eat_tag(Tag::RParen)? {
      loop {
        option_li.push(self.parse_stmt_option()?);
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    Ok(option_li)
  }

  /// Parses one column definition.
  fn parse_column_def(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let name = self.parse_ident_any()?;
    let type_name = self.parse_type_name()?;
    let mut constraint_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    while !self.at_stmt_end() && !matches!(self.tag(), Tag::Comma | Tag::RParen) {
      let constraint_start = self.cur.span.start();
      let constraint = self.parse_column_constraint()?;
      constraint_li.push(self.arena.push(Node::Constraint {
        node: constraint,
        span: self.span_from(constraint_start),
      }));
    }
    let span = self.span_from(start);
    let constraint_li = self.arena.push_list(constraint_li);
    Ok(self.arena.push(Node::Column(ColumnDef {
      name,
      type_name,
      constraint_li,
      span,
    })))
  }

  /// Parses one column constraint.
  fn parse_column_constraint(&mut self) -> Result<Constraint> {
    if self.eat_kw(word::CONSTRAINT)? {
      let _ = self.parse_ident_any()?;
    }
    if self.is_kw(word::NOT) && self.peek_is_kw(word::DEFERRABLE)? {
      self.bump()?;
      self.bump()?;
      return Ok(Constraint::Generic);
    }
    if self.eat_word(word::STORAGE)? {
      let _ = self.parse_ident_any()?;
      return Ok(Constraint::Generic);
    }
    if self.eat_word(word::COMPRESSION)? {
      let _ = self.parse_ident_any()?;
      return Ok(Constraint::Generic);
    }
    if self.eat_kw(word::NO)? {
      self.expect_word(word::INHERIT)?;
      return Ok(Constraint::Generic);
    }
    if self.eat_word(word::ENFORCED)? {
      return Ok(Constraint::Generic);
    }
    if self.eat_kw(word::NOT)? {
      self.expect_kw(word::NULL)?;
      return Ok(Constraint::NotNull);
    }
    if self.eat_kw(word::NULL)? {
      return Ok(Constraint::Null);
    }
    if self.eat_kw(word::DEFAULT)? {
      return Ok(Constraint::Default(self.parse_expr()?));
    }
    if self.eat_kw(word::PRIMARY)? {
      self.expect_kw(word::KEY)?;
      self.skip_index_param()?;
      return Ok(Constraint::PrimaryKey);
    }
    if self.eat_kw(word::UNIQUE)? {
      self.skip_unique_param()?;
      return Ok(Constraint::Unique);
    }
    if self.eat_kw(word::CHECK)? {
      self.expect_tag(Tag::LParen)?;
      let expr = self.parse_expr()?;
      self.expect_tag(Tag::RParen)?;
      self.skip_no_inherit()?;
      self.skip_constraint_attribute()?;
      return Ok(Constraint::Check(expr));
    }
    if self.eat_kw(word::REFERENCES)? {
      let table = self.parse_name()?;
      let column_li = self.parse_paren_name_li()?;
      self.skip_reference_option()?;
      return Ok(Constraint::References { table, column_li });
    }
    if self.eat_kw(word::GENERATED)? {
      return self.parse_generated();
    }
    if self.eat_kw(word::COLLATE)? {
      return Ok(Constraint::Collate(self.parse_name()?));
    }
    if self.eat_kw(word::DEFERRABLE)? {
      return Ok(Constraint::Generic);
    }
    if self.is_kw(word::INITIALLY) {
      self.bump()?;
      self.bump()?;
      return Ok(Constraint::Generic);
    }
    Err(self.unexpected())
  }

  /// Parses a `GENERATED ...` column constraint.
  fn parse_generated(&mut self) -> Result<Constraint> {
    let always = self.eat_kw(word::ALWAYS)?;
    if !always {
      self.eat_word(word::BY)?;
      self.eat_kw(word::DEFAULT)?;
    }
    self.expect_kw(word::AS)?;
    if self.eat_word(word::IDENTITY)? {
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      return Ok(Constraint::Identity { always });
    }
    self.expect_tag(Tag::LParen)?;
    let expr = self.parse_expr()?;
    self.expect_tag(Tag::RParen)?;
    let stored = if self.eat_word(word::STORED)? {
      Some(true)
    } else if self.eat_word(word::VIRTUAL)? {
      Some(false)
    } else {
      None
    };
    Ok(Constraint::Generated { expr, stored })
  }

  /// Skips `WITH (...)`, `INCLUDE (...)` and `USING INDEX ...` clauses.
  fn skip_index_param(&mut self) -> Result<()> {
    loop {
      if self.eat_word(word::WITH)? {
        if self.tag() == Tag::LParen {
          self.skip_balanced_paren()?;
        }
      } else if self.eat_word(word::INCLUDE)? {
        self.skip_balanced_paren()?;
      } else if self.eat_word(word::USING)? {
        self.expect_word(word::INDEX)?;
        if self.eat_word(word::TABLESPACE)? {
          let _ = self.parse_name_any()?;
        }
      } else {
        return Ok(());
      }
    }
  }

  /// Skips `NULLS [NOT] DISTINCT` and index parameters after `UNIQUE`.
  fn skip_unique_param(&mut self) -> Result<()> {
    if self.eat_word(word::NULLS)? {
      self.eat_word(word::NOT)?;
      self.expect_word(word::DISTINCT)?;
    }
    self.skip_index_param()
  }

  /// Parses the optional column name of a `NOT NULL` table constraint.
  fn parse_constraint_column(&mut self) -> Result<NodeList> {
    if self.at_stmt_end() || matches!(self.tag(), Tag::Comma | Tag::RParen) {
      return Ok(NodeList::EMPTY);
    }
    let start = self.cur.span.start();
    let part_li = self.parse_name()?;
    let span = self.span_from(start);
    let node = self.arena.push(Node::Name { part_li, span });
    Ok(self.arena.push_list([node]))
  }

  /// Skips `DEFERRABLE`, `NOT VALID`, `ENFORCED` and related attributes.
  fn skip_constraint_attribute(&mut self) -> Result<()> {
    loop {
      if self.eat_word(word::DEFERRABLE)? {
        continue;
      }
      if self.is_kw(word::INITIALLY) {
        self.bump()?;
        self.bump()?;
      } else if self.is_kw(word::NOT) {
        self.bump()?;
        if !self.eat_word(word::DEFERRABLE)? {
          self.eat_word(word::VALID)?;
          self.eat_word(word::ENFORCED)?;
        }
      } else if self.eat_word(word::ENFORCED)? {
        continue;
      } else if self.eat_kw(word::NO)? {
        let _ = self.eat_word(word::INHERIT)?;
      } else {
        return Ok(());
      }
    }
  }

  /// Skips `NO INHERIT` after a `CHECK` constraint.
  fn skip_no_inherit(&mut self) -> Result<()> {
    if self.eat_word(word::NO)? {
      self.expect_word(word::INHERIT)?;
    }
    Ok(())
  }

  /// Skips reference actions such as `ON DELETE CASCADE`.
  fn skip_reference_option(&mut self) -> Result<()> {
    loop {
      if self.eat_word(word::MATCH)? {
        self.bump()?;
      } else if self.eat_kw(word::ON)? {
        self.bump()?;
        if self.eat_kw(word::SET)? {
          self.bump()?;
          if self.tag() == Tag::LParen {
            self.skip_balanced_paren()?;
          }
        } else if self.eat_word(word::NO)? {
          self.expect_word(word::ACTION)?;
        } else {
          self.bump()?;
        }
      } else if self.eat_word(word::DEFERRABLE)? {
        continue;
      } else if self.is_kw(word::INITIALLY) {
        self.bump()?;
        self.bump()?;
      } else if self.is_kw(word::NOT) {
        self.bump()?;
        if !self.eat_word(word::DEFERRABLE)? {
          let _ = self.eat_word(word::NULL)?;
          let _ = self.eat_word(word::ENFORCED)?;
        }
      } else if self.eat_word(word::ENFORCED)? {
        continue;
      } else {
        return Ok(());
      }
    }
  }

  /// Parses one table constraint.
  fn parse_table_constraint(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let name = if self.eat_kw(word::CONSTRAINT)? {
      Some(self.parse_ident_any()?)
    } else {
      None
    };
    let mut column_li = NodeList::EMPTY;
    let constraint = if self.eat_kw(word::NOT)? {
      self.expect_kw(word::NULL)?;
      column_li = self.parse_constraint_column()?;
      self.skip_constraint_attribute()?;
      Constraint::NotNull
    } else if self.eat_kw(word::NULL)? {
      column_li = self.parse_constraint_column()?;
      self.skip_constraint_attribute()?;
      Constraint::Null
    } else if self.eat_kw(word::PRIMARY)? {
      self.expect_kw(word::KEY)?;
      column_li = self.parse_paren_name_li()?;
      self.skip_index_param()?;
      self.skip_constraint_attribute()?;
      Constraint::PrimaryKey
    } else if self.eat_kw(word::UNIQUE)? {
      if self.eat_word(word::NULLS)? {
        self.eat_word(word::NOT)?;
        self.expect_word(word::DISTINCT)?;
      }
      column_li = self.parse_paren_name_li()?;
      self.skip_index_param()?;
      self.skip_constraint_attribute()?;
      Constraint::Unique
    } else if self.eat_kw(word::CHECK)? {
      self.expect_tag(Tag::LParen)?;
      let expr = self.parse_expr()?;
      self.expect_tag(Tag::RParen)?;
      self.skip_no_inherit()?;
      self.skip_constraint_attribute()?;
      Constraint::Check(expr)
    } else if self.eat_kw(word::FOREIGN)? {
      self.expect_kw(word::KEY)?;
      column_li = self.parse_paren_name_li()?;
      self.expect_kw(word::REFERENCES)?;
      let table = self.parse_name()?;
      let ref_column_li = self.parse_paren_name_li()?;
      self.skip_reference_option()?;
      self.skip_constraint_attribute()?;
      Constraint::References {
        table,
        column_li: ref_column_li,
      }
    } else if self.eat_word(word::EXCLUDE)? {
      if self.eat_word(word::USING)? {
        let _ = self.parse_name_any()?;
      }
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      if self.eat_word(word::INCLUDE)? {
        self.skip_balanced_paren()?;
      }
      if self.eat_word(word::WITH)? && self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      if self.eat_kw(word::WHERE)? {
        let _ = self.parse_expr()?;
      }
      self.skip_constraint_attribute()?;
      Constraint::Generic
    } else {
      return Err(self.unexpected());
    };
    Ok(self.arena.push(Node::TableConstraint(TableConstraint {
      name,
      constraint,
      column_li,
      span: self.span_from(start),
    })))
  }

  /// Parses `CREATE INDEX`.
  fn parse_create_index(&mut self, unique: bool) -> Result<IndexDef> {
    let start = self.cur.span.start();
    self.expect_word(word::INDEX)?;
    let concurrently = self.eat_word(word::CONCURRENTLY)?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = if self.is_kw(word::ON) {
      None
    } else {
      Some(self.parse_name_any()?)
    };
    self.expect_kw(word::ON)?;
    let only = self.eat_kw(word::ONLY)?;
    let table = self.parse_name()?;
    let method = if self.eat_kw(word::USING)? {
      self.parse_name_any()?
    } else {
      NodeList::EMPTY
    };
    let element_li = self.parse_index_elem_li()?;
    let nulls_not_distinct = if self.eat_word(word::NULLS)? {
      let not = self.eat_word(word::NOT)?;
      self.expect_word(word::DISTINCT)?;
      not
    } else {
      false
    };
    let include_li = if self.eat_word(word::INCLUDE)? {
      self.parse_paren_name_li()?
    } else {
      NodeList::EMPTY
    };
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_word(word::WITH)? && self.tag() == Tag::LParen {
      option_li.extend(self.parse_paren_option_li()?);
    }
    if self.eat_word(word::TABLESPACE)? {
      let _ = self.parse_name_any()?;
    }
    let where_clause = if self.eat_word(word::WHERE)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    Ok(IndexDef {
      name,
      if_not_exists,
      table,
      only,
      unique,
      concurrently,
      nulls_not_distinct,
      method,
      element_li,
      include_li,
      where_clause,
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE [MATERIALIZED] VIEW` after the keyword.
  fn parse_create_view(&mut self, materialized: bool) -> Result<ViewDef> {
    let start = self.cur.span.start();
    self.expect_word(word::VIEW)?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = self.parse_name()?;
    let column_li = self.parse_paren_name_li()?;
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      if self.eat_word(word::USING)? {
        let _ = self.parse_name_any()?;
      } else if self.eat_word(word::WITH)? {
        if self.tag() == Tag::LParen {
          option_li.extend(self.parse_paren_option_li()?);
        }
      } else if self.eat_word(word::TABLESPACE)? {
        let _ = self.parse_name_any()?;
      } else {
        break;
      }
    }
    self.expect_kw(word::AS)?;
    let query = Some(self.parse_stmt()?);
    if self.eat_word(word::WITH)? {
      if self.eat_word(word::NO)? {
        self.expect_word(word::DATA)?;
      } else {
        self.eat_word(word::CASCADED)?;
        self.eat_word(word::LOCAL)?;
        self.expect_word(word::CHECK)?;
        let _ = self.eat_word(word::OPTION)?;
      }
    }
    Ok(ViewDef {
      name,
      if_not_exists,
      column_li,
      materialized,
      query,
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE SEQUENCE`.
  fn parse_create_sequence(&mut self) -> Result<SequenceDef> {
    let start = self.cur.span.start();
    self.expect_word(word::SEQUENCE)?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = self.parse_name()?;
    let option_li = self.parse_tolerant_word_li()?;
    Ok(SequenceDef {
      name,
      if_not_exists,
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE TYPE`.
  fn parse_create_type(&mut self) -> Result<TypeDef> {
    let start = self.cur.span.start();
    self.expect_word(word::TYPE)?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = self.parse_name()?;
    let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    let option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let kind = if self.eat_word(word::AS)? {
      if self.eat_word(word::ENUM)? {
        self.expect_tag(Tag::LParen)?;
        if !self.eat_tag(Tag::RParen)? {
          loop {
            let label = self.parse_literal()?;
            element_li.push(label.node());
            if !self.eat_tag(Tag::Comma)? {
              break;
            }
          }
          self.expect_tag(Tag::RParen)?;
        }
        TypeDefKind::Enum
      } else if self.eat_word(word::RANGE)? {
        self.skip_balanced_paren()?;
        TypeDefKind::Range
      } else if self.tag() == Tag::LParen {
        self.bump()?;
        if !self.eat_tag(Tag::RParen)? {
          loop {
            element_li.push(self.parse_column_def()?);
            if !self.eat_tag(Tag::Comma)? {
              break;
            }
          }
          self.expect_tag(Tag::RParen)?;
        }
        TypeDefKind::Composite
      } else {
        self.skip_statement_tail()?;
        TypeDefKind::Generic
      }
    } else if self.tag() == Tag::LParen {
      self.skip_balanced_paren()?;
      TypeDefKind::Generic
    } else {
      TypeDefKind::Shell
    };
    Ok(TypeDef {
      name,
      if_not_exists,
      kind,
      base_type: None,
      element_li: self.arena.push_list(element_li),
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE DOMAIN`.
  fn parse_create_domain(&mut self) -> Result<TypeDef> {
    let start = self.cur.span.start();
    self.expect_word(word::DOMAIN)?;
    let name = self.parse_name()?;
    self.eat_word(word::AS)?;
    let base_type = Some(self.parse_type_name()?);
    let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    while !self.at_stmt_end() {
      let constraint_start = self.cur.span.start();
      let constraint = self.parse_column_constraint()?;
      element_li.push(self.arena.push(Node::Constraint {
        node: constraint,
        span: self.span_from(constraint_start),
      }));
    }
    Ok(TypeDef {
      name,
      if_not_exists: false,
      kind: TypeDefKind::Domain,
      base_type,
      element_li: self.arena.push_list(element_li),
      option_li: NodeList::EMPTY,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE ROLE` or `CREATE USER` after the keyword.
  fn parse_create_role(&mut self) -> Result<RoleDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name_any()?;
    self.eat_word(word::WITH)?;
    let option_li = self.parse_tolerant_word_li()?;
    Ok(RoleDef {
      name,
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE POLICY`.
  fn parse_create_policy(&mut self) -> Result<PolicyDef> {
    let start = self.cur.span.start();
    self.expect_word(word::POLICY)?;
    let name = self.parse_name_any()?;
    self.expect_kw(word::ON)?;
    let table = self.parse_name()?;
    let mut permissive = None;
    let mut command = None;
    let mut role_li = NodeList::EMPTY;
    let mut using = None;
    let mut check = None;
    loop {
      if self.eat_word(word::AS)? {
        if self.eat_word(word::PERMISSIVE)? {
          permissive = Some(true);
        } else {
          self.expect_word(word::RESTRICTIVE)?;
          permissive = Some(false);
        }
      } else if self.eat_kw(word::FOR)? {
        command = Some(if self.eat_kw(word::ALL)? {
          PolicyCommand::All
        } else if self.eat_kw(word::SELECT)? {
          PolicyCommand::Select
        } else if self.eat_kw(word::INSERT)? {
          PolicyCommand::Insert
        } else if self.eat_kw(word::UPDATE)? {
          PolicyCommand::Update
        } else {
          self.expect_kw(word::DELETE)?;
          PolicyCommand::Delete
        });
      } else if self.eat_kw(word::TO)? {
        role_li = self.parse_name_node_li()?;
      } else if self.eat_word(word::USING)? {
        self.expect_tag(Tag::LParen)?;
        using = Some(self.parse_expr()?);
        self.expect_tag(Tag::RParen)?;
      } else if self.is_kw(word::WITH) {
        self.bump()?;
        self.expect_word(word::CHECK)?;
        self.expect_tag(Tag::LParen)?;
        check = Some(self.parse_expr()?);
        self.expect_tag(Tag::RParen)?;
      } else {
        break;
      }
    }
    Ok(PolicyDef {
      name,
      table,
      permissive,
      command,
      role_li,
      using,
      check,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE [CONSTRAINT] TRIGGER`.
  fn parse_create_trigger(&mut self) -> Result<TriggerDef> {
    let start = self.cur.span.start();
    self.eat_kw(word::CONSTRAINT)?;
    self.expect_word(word::TRIGGER)?;
    let name = self.parse_name_any()?;
    let timing = if self.eat_kw(word::BEFORE)? {
      Some(TriggerTiming::Before)
    } else if self.eat_kw(word::AFTER)? {
      Some(TriggerTiming::After)
    } else if self.eat_word(word::INSTEAD)? {
      self.expect_kw(word::OF)?;
      Some(TriggerTiming::InsteadOf)
    } else {
      None
    };
    let mut event_li: SmallVec<[NodeId; 6]> = SmallVec::new();
    loop {
      let event = if self.eat_kw(word::INSERT)? {
        self.push_word_ident(word::INSERT)
      } else if self.eat_kw(word::UPDATE)? {
        let node = self.push_word_ident(word::UPDATE);
        if self.eat_kw(word::OF)? {
          let _ = self.parse_column_name_li()?;
        }
        node
      } else if self.eat_kw(word::DELETE)? {
        self.push_word_ident(word::DELETE)
      } else if self.eat_word(word::TRUNCATE)? {
        self.push_word_ident(word::TRUNCATE)
      } else {
        break;
      };
      event_li.push(event);
      if !self.eat_kw(word::OR)? {
        break;
      }
    }
    self.expect_kw(word::ON)?;
    let table = self.parse_name()?;
    let mut for_each_row = false;
    let mut when = None;
    loop {
      if self.eat_kw(word::FOR)? {
        self.eat_word(word::EACH)?;
        if self.eat_kw(word::ROW)? {
          for_each_row = true;
        } else {
          self.expect_word(word::STATEMENT)?;
        }
      } else if self.eat_kw(word::WHEN)? {
        self.expect_tag(Tag::LParen)?;
        when = Some(self.parse_expr()?);
        self.expect_tag(Tag::RParen)?;
      } else if self.eat_word(word::REFERENCING)? {
        while !self.is_kw(word::FOR)
          && !self.is_kw(word::WHEN)
          && !self.is_kw(word::EXECUTE)
          && !self.at_stmt_end()
        {
          self.bump()?;
        }
      } else if self.eat_word(word::FROM)? {
        let _ = self.parse_name()?;
      } else if self.eat_word(word::DEFERRABLE)? {
        continue;
      } else if self.is_kw(word::NOT) {
        self.bump()?;
        let _ = self.eat_word(word::DEFERRABLE)?;
      } else if self.is_kw(word::INITIALLY) {
        self.bump()?;
        self.bump()?;
      } else {
        break;
      }
    }
    self.expect_kw(word::EXECUTE)?;
    if !self.eat_kw(word::FUNCTION)? {
      self.expect_word(word::PROCEDURE)?;
    }
    let function = self.parse_name()?;
    if self.tag() == Tag::LParen {
      self.skip_balanced_paren()?;
    }
    Ok(TriggerDef {
      name,
      table,
      timing,
      event_li: self.arena.push_list(event_li),
      for_each_row,
      function,
      when,
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE [OR REPLACE] FUNCTION|PROCEDURE`.
  fn parse_create_function(&mut self) -> Result<FunctionDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name()?;
    let arg_li = self.parse_function_arg_li()?;
    let mut return_type = None;
    let mut returns_set = false;
    if self.eat_kw(word::RETURNS)? {
      if self.eat_word(word::TABLE)? {
        returns_set = true;
        if self.tag() == Tag::LParen {
          self.skip_balanced_paren()?;
        }
      } else {
        returns_set = self.eat_word(word::SETOF)?;
        return_type = Some(self.parse_type_name()?);
      }
    }
    let mut language = NodeList::EMPTY;
    let mut body = None;
    let mut link_symbol = None;
    let mut strict = false;
    let mut volatility = 2u8;
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    while !self.at_stmt_end() {
      if self.eat_word(word::LANGUAGE)? {
        language = if matches!(self.tag(), Tag::String) {
          let literal = self.parse_literal()?;
          self.arena.push_list([literal.node()])
        } else {
          self.parse_name_any()?
        };
      } else if self.eat_kw(word::AS)? {
        body = Some(self.parse_expr()?);
        if self.eat_tag(Tag::Comma)? {
          link_symbol = Some(self.parse_expr()?);
        }
      } else if self.eat_word(word::RETURN)? {
        body = Some(self.parse_expr()?);
      } else if self.is_kw(word::BEGIN) {
        self.skip_atomic_body()?;
      } else if self.tag() == Tag::LParen {
        option_li.extend(self.parse_paren_option_li()?);
      } else {
        let cur_kw = self.current_keyword();
        self.parse_create_function_option()?;
        match cur_kw {
          word::IMMUTABLE => volatility = 0,
          word::STABLE => volatility = 1,
          word::VOLATILE => volatility = 2,
          word::STRICT => strict = true,
          word::RETURNS => strict = true,
          word::CALLED => strict = false,
          _ => {}
        }
      }
    }
    Ok(FunctionDef {
      name,
      arg_li,
      return_type,
      returns_set,
      language,
      body,
      link_symbol,
      strict,
      volatility,
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }

  /// Validates one `CREATE FUNCTION` option that carries no AST node.
  fn parse_create_function_option(&mut self) -> Result<()> {
    if matches!(
      self.current_keyword(),
      word::IMMUTABLE
        | word::STABLE
        | word::VOLATILE
        | word::STRICT
        | word::WINDOW
        | word::LEAKPROOF
    ) {
      self.bump()?;
      return Ok(());
    }
    if self.eat_word(word::NOT)? {
      self.expect_word(word::LEAKPROOF)?;
      return Ok(());
    }
    if self.eat_word(word::CALLED)? {
      self.expect_kw(word::ON)?;
      self.expect_word(word::NULL)?;
      self.expect_word(word::INPUT)?;
      return Ok(());
    }
    if self.eat_word(word::RETURNS)? {
      self.expect_word(word::NULL)?;
      self.expect_kw(word::ON)?;
      self.expect_word(word::NULL)?;
      self.expect_word(word::INPUT)?;
      return Ok(());
    }
    if self.eat_word("external")? {
      self.expect_kw(word::SECURITY)?;
      self.expect_security_mode()?;
      return Ok(());
    }
    if self.eat_kw(word::SECURITY)? {
      self.expect_security_mode()?;
      return Ok(());
    }
    if self.eat_word(word::PARALLEL)? {
      let _ = self.parse_ident_any()?;
      return Ok(());
    }
    if self.eat_word(word::SUPPORT)? {
      let _ = self.parse_name()?;
      return Ok(());
    }
    if self.eat_word(word::TRANSFORM)? {
      loop {
        self.expect_word(word::FOR)?;
        self.expect_kw(word::TYPE)?;
        let _ = self.parse_type_name()?;
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      return Ok(());
    }
    if self.eat_word(word::COST)? || self.eat_word(word::ROWS)? {
      let _ = self.parse_expr()?;
      return Ok(());
    }
    if self.eat_kw(word::SET)? {
      let _ = self.parse_name_any()?;
      if self.eat_kw(word::FROM)? {
        self.expect_kw(word::CURRENT)?;
      } else {
        if !self.eat_kw(word::TO)? {
          let _ = self.eat_tag(Tag::Eq)?;
        }
        loop {
          let _ = self.parse_expr()?;
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
      }
      return Ok(());
    }
    if self.eat_kw(word::RESET)? {
      let _ = self.parse_name_any()?;
      return Ok(());
    }
    Err(self.unexpected())
  }

  /// Consumes the `DEFINER` or `INVOKER` word after `SECURITY`.
  fn expect_security_mode(&mut self) -> Result<()> {
    if self.eat_word(word::DEFINER)? {
      Ok(())
    } else {
      self.expect_word(word::INVOKER)
    }
  }

  /// Skips a SQL-standard `BEGIN ATOMIC ... END` body, including its inner
  /// semicolons and `CASE ... END` expressions.
  fn skip_atomic_body(&mut self) -> Result<()> {
    self.bump()?;
    let mut depth = 1u32;
    let mut paren_depth = 0u32;
    while depth > 0 {
      match self.tag() {
        Tag::Eof => return Err(self.unexpected()),
        Tag::LParen => {
          paren_depth += 1;
          self.bump()?;
        }
        Tag::RParen if paren_depth == 0 => return Err(self.unexpected()),
        Tag::RParen => {
          paren_depth -= 1;
          self.bump()?;
        }
        _ if self.is_kw(word::BEGIN) || self.is_kw(word::CASE) => {
          depth += 1;
          self.bump()?;
        }
        _ if self.is_kw(word::END) => {
          depth -= 1;
          self.bump()?;
        }
        _ => {
          self.bump()?;
        }
      }
    }
    if paren_depth != 0 {
      return Err(self.unexpected());
    }
    Ok(())
  }

  /// Parses a function argument list.
  fn parse_function_arg_li(&mut self) -> Result<NodeList> {
    let mut arg_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if !self.eat_tag(Tag::LParen)? {
      return Ok(NodeList::EMPTY);
    }
    if self.eat_tag(Tag::RParen)? {
      return Ok(NodeList::EMPTY);
    }
    loop {
      let start = self.cur.span.start();
      let mode = if self.eat_kw(word::IN)? {
        Some(self.ident_from_static(word::IN))
      } else if self.eat_word(word::OUT)? {
        Some(self.ident_from_static(word::OUT))
      } else if self.eat_word(word::INOUT)? {
        Some(self.ident_from_static(word::INOUT))
      } else if self.eat_kw(word::VARIADIC)? {
        Some(self.ident_from_static(word::VARIADIC))
      } else {
        None
      };
      let name = if matches!(self.tag(), Tag::Ident | Tag::Keyword) && self.is_followed_by_type()? {
        Some(self.parse_ident_any()?)
      } else {
        None
      };
      let mode = if name.is_some() {
        if self.eat_kw(word::IN)? {
          Some(self.ident_from_static(word::IN))
        } else if self.eat_word(word::OUT)? {
          Some(self.ident_from_static(word::OUT))
        } else if self.eat_word(word::INOUT)? {
          Some(self.ident_from_static(word::INOUT))
        } else if self.eat_kw(word::VARIADIC)? {
          Some(self.ident_from_static(word::VARIADIC))
        } else {
          mode
        }
      } else {
        mode
      };
      let type_name = self.parse_type_name()?;
      let default = if self.eat_kw(word::DEFAULT)? || self.eat_tag(Tag::Eq)? {
        Some(self.parse_expr()?)
      } else {
        None
      };
      arg_li.push(self.arena.push(Node::FuncArg(FunctionArg {
        mode,
        name,
        type_name,
        default,
        span: self.span_from(start),
      })));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_tag(Tag::RParen)?;
    Ok(self.arena.push_list(arg_li))
  }

  /// Whether the token after the current word starts a type rather than ending the argument.
  fn is_followed_by_type(&mut self) -> Result<bool> {
    let next = self.peek()?;
    Ok(match &next.kind {
      TokenKind::Ident { .. } => true,
      TokenKind::Keyword { text, .. } => !matches!(*text, word::DEFAULT | word::COLLATE),
      _ => false,
    })
  }

  /// Parses `ALTER`.
  pub(crate) fn parse_alter_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.expect_kw(word::ALTER)?;
    let mut if_exists = false;
    let object = if self.is_soft_kw(word::TENANT) {
      let (tenant, flag) = self.parse_alter_tenant()?;
      if_exists = flag;
      AlterObject::Tenant(tenant)
    } else {
      match self.current_keyword() {
        word::DATABASE => AlterObject::Database(self.parse_alter_database()?),
        word::EXTENSION => AlterObject::Extension(self.parse_alter_extension()?),
        word::SCHEMA => AlterObject::Schema(self.parse_alter_schema()?),
        word::TABLE => {
          let (table, flag) = self.parse_alter_table()?;
          if_exists = flag;
          AlterObject::Table(table)
        }
        word::INDEX => {
          let (index, flag) = self.parse_alter_table()?;
          if_exists = flag;
          AlterObject::Index(index)
        }
        word::VIEW | word::MATERIALIZED => {
          self.eat_word(word::MATERIALIZED)?;
          let (view, flag) = self.parse_alter_table()?;
          if_exists = flag;
          AlterObject::View(view)
        }
        word::SEQUENCE => {
          let (sequence, flag) = self.parse_alter_table()?;
          if_exists = flag;
          AlterObject::Sequence(sequence)
        }
        word::TYPE | word::DOMAIN => {
          let (ty, flag) = self.parse_alter_table()?;
          if_exists = flag;
          AlterObject::Type(ty)
        }
        word::ROLE | word::USER => AlterObject::Role(self.parse_alter_role()?),
        word::POLICY => {
          let policy = self.parse_create_policy()?;
          self.skip_statement_tail()?;
          AlterObject::Policy(policy)
        }
        word::FUNCTION | word::PROCEDURE | word::ROUTINE => {
          AlterObject::Function(self.parse_alter_function()?)
        }
        word::PUBLICATION => AlterObject::Publication(self.parse_alter_publication()?),
        word::SUBSCRIPTION => AlterObject::Subscription(self.parse_alter_subscription()?),
        _ => {
          let kind = self.collect_kind_word_li()?;
          self.skip_statement_tail()?;
          AlterObject::Generic(GenericDef {
            kind,
            span: self.span_from(start),
          })
        }
      }
    };
    Ok(self.arena.push_stmt(Stmt::Alter(AlterStmt {
      object,
      if_exists,
      span: self.span_from(start),
    })))
  }

  /// Parses `ALTER EXTENSION name { UPDATE [TO ver] | SET SCHEMA s | ... }`.
  fn parse_alter_extension(&mut self) -> Result<AlterExtensionDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name_any()?;
    let action = if self.eat_word(word::UPDATE)? {
      let ver = if self.eat_kw(word::TO)? {
        Some(self.parse_expr()?)
      } else {
        None
      };
      AlterExtensionAction::Update(ver)
    } else if self.eat_kw(word::SET)? && self.eat_kw(word::SCHEMA)? {
      AlterExtensionAction::SetSchema(self.parse_name_any()?)
    } else {
      self.skip_statement_tail()?;
      AlterExtensionAction::Generic
    };
    Ok(AlterExtensionDef {
      name,
      action,
      span: self.span_from(start),
    })
  }

  /// Parses the body of `ALTER DATABASE`.
  fn parse_alter_database(&mut self) -> Result<DatabaseDef> {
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

  /// Parses the body of `ALTER SCHEMA`.
  fn parse_alter_schema(&mut self) -> Result<SchemaDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name_any()?;
    self.skip_statement_tail()?;
    Ok(SchemaDef {
      name,
      if_not_exists: false,
      authorization: NodeList::EMPTY,
      span: self.span_from(start),
    })
  }

  /// Parses the body of `ALTER ROLE`.
  fn parse_alter_role(&mut self) -> Result<RoleDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name_any()?;
    self.eat_word(word::WITH)?;
    let option_li = self.parse_tolerant_word_li()?;
    Ok(RoleDef {
      name,
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses the body of `ALTER FUNCTION`.
  fn parse_alter_function(&mut self) -> Result<FunctionDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name()?;
    if self.tag() == Tag::LParen {
      self.skip_balanced_paren()?;
    }
    let option_li = self.parse_tolerant_word_li()?;
    Ok(FunctionDef {
      name,
      arg_li: NodeList::EMPTY,
      return_type: None,
      returns_set: false,
      language: NodeList::EMPTY,
      body: None,
      link_symbol: None,
      strict: false,
      volatility: 2,
      option_li,
      span: self.span_from(start),
    })
  }

  /// Parses the body of `ALTER TABLE` and index/view/sequence variants.
  fn parse_alter_table(&mut self) -> Result<(AlterTable, bool)> {
    let start = self.cur.span.start();
    self.bump()?;
    let mut if_exists = false;
    if self.is_kw(word::IF) {
      self.bump()?;
      self.expect_word(word::EXISTS)?;
      if_exists = true;
    }
    self.eat_kw(word::ONLY)?;
    let name = self.parse_name()?;
    let _ = self.eat_tag(Tag::Star)?;
    let action_li = self.parse_alter_action_li()?;
    Ok((
      AlterTable {
        name,
        action_li,
        span: self.span_from(start),
      },
      if_exists,
    ))
  }

  /// Parses comma-separated `ALTER TABLE` actions.
  fn parse_alter_action_li(&mut self) -> Result<NodeList> {
    let mut action_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      action_li.push(self.parse_alter_action()?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(action_li))
  }

  /// Parses one `ALTER TABLE` action.
  fn parse_alter_action(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let (kind, name, definition) = if self.eat_kw(word::ADD)? {
      if self.eat_kw(word::COLUMN)? {
        if self.is_kw(word::IF) {
          self.bump()?;
          self.expect_kw(word::NOT)?;
          self.expect_word(word::EXISTS)?;
        }
        let definition = Some(self.parse_column_def()?);
        (AlterActionKind::AddColumn, NodeList::EMPTY, definition)
      } else if self.starts_table_constraint() {
        let name = NodeList::EMPTY;
        let definition = Some(self.parse_table_constraint()?);
        (AlterActionKind::AddConstraint, name, definition)
      } else {
        (AlterActionKind::Generic, NodeList::EMPTY, None)
      }
    } else if self.eat_kw(word::DROP)? {
      if self.eat_kw(word::CONSTRAINT)? {
        if self.is_kw(word::IF) {
          self.bump()?;
          self.expect_word(word::EXISTS)?;
        }
        let ident = self.parse_ident_any()?;
        let node = self.arena.push_ident(ident);
        (
          AlterActionKind::DropConstraint,
          self.arena.push_list([node]),
          None,
        )
      } else {
        self.eat_kw(word::COLUMN)?;
        if self.is_kw(word::IF) {
          self.bump()?;
          self.expect_word(word::EXISTS)?;
        }
        let ident = self.parse_ident_any()?;
        let node = self.arena.push_ident(ident);
        (
          AlterActionKind::DropColumn,
          self.arena.push_list([node]),
          None,
        )
      }
    } else if self.eat_kw(word::ALTER)? {
      self.eat_kw(word::COLUMN)?;
      let node = self.parse_alter_column_name()?;
      (
        AlterActionKind::AlterColumn,
        self.arena.push_list([node]),
        None,
      )
    } else if self.eat_word(word::ENABLE)?
      || self.eat_word(word::DISABLE)?
      || self.eat_word(word::FORCE)?
      || self.eat_kw(word::NO)?
    {
      if self.eat_kw(word::ROW)? {
        self.expect_word(word::LEVEL)?;
        self.expect_word(word::SECURITY)?;
        (AlterActionKind::RowLevelSecurity, NodeList::EMPTY, None)
      } else {
        (AlterActionKind::TriggerState, NodeList::EMPTY, None)
      }
    } else if self.eat_word(word::OWNER)? {
      (AlterActionKind::Owner, NodeList::EMPTY, None)
    } else if self.eat_word(word::RENAME)? {
      (AlterActionKind::Rename, NodeList::EMPTY, None)
    } else if self.eat_kw(word::SET)? {
      (AlterActionKind::Set, NodeList::EMPTY, None)
    } else if self.eat_kw(word::RESET)? {
      (AlterActionKind::Reset, NodeList::EMPTY, None)
    } else {
      (AlterActionKind::Generic, NodeList::EMPTY, None)
    };
    self.skip_action_tail()?;
    Ok(self.arena.push(Node::AlterAction(AlterAction {
      kind,
      name,
      definition,
      span: self.span_from(start),
    })))
  }

  /// Parses a column name or ordinal position in an `ALTER` action.
  fn parse_alter_column_name(&mut self) -> Result<NodeId> {
    if matches!(self.tag(), Tag::Number) {
      let expr = self.parse_literal()?;
      return Ok(expr.node());
    }
    let ident = self.parse_ident_any()?;
    Ok(self.arena.push_ident(ident))
  }

  /// Skips the remainder of one comma-separated action.
  fn skip_action_tail(&mut self) -> Result<()> {
    let mut depth = 0u32;
    while !self.at_stmt_end() {
      match self.tag() {
        Tag::Comma if depth == 0 => return Ok(()),
        Tag::LParen | Tag::LBracket => depth += 1,
        Tag::RParen | Tag::RBracket => depth = depth.saturating_sub(1),
        _ => {}
      }
      self.bump()?;
    }
    Ok(())
  }

  /// Parses `DROP`.
  pub(crate) fn parse_drop_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.expect_kw(word::DROP)?;
    let kind = if self.is_soft_kw(word::TENANT) {
      self.bump()?;
      DropKind::Tenant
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
        _ => {
          self.bump()?;
          DropKind::Generic
        }
      }
    };
    let if_exists = if self.is_kw(word::IF) {
      self.bump()?;
      self.expect_word(word::EXISTS)?;
      true
    } else {
      false
    };
    if matches!(kind, DropKind::Generic) {
      self.skip_statement_tail()?;
      return Ok(self.arena.push_stmt(Stmt::Drop(DropStmt {
        kind,
        if_exists,
        name_li: NodeList::EMPTY,
        behavior: None,
        span: self.span_from(start),
      })));
    }
    let name_li = self.parse_drop_name_li()?;
    let behavior = if self.eat_word(word::CASCADE)? {
      Some(DropBehavior::Cascade)
    } else if self.eat_word(word::RESTRICT)? {
      Some(DropBehavior::Restrict)
    } else {
      None
    };
    if self.eat_word(word::WITH)? && self.tag() == Tag::LParen {
      self.skip_balanced_paren()?;
    }
    Ok(self.arena.push_stmt(Stmt::Drop(DropStmt {
      kind,
      if_exists,
      name_li,
      behavior,
      span: self.span_from(start),
    })))
  }

  /// Parses comma-separated object references of `DROP`.
  fn parse_drop_name_li(&mut self) -> Result<NodeList> {
    let mut name_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      if self.at_stmt_end() || self.is_kw(word::CASCADE) || self.is_kw(word::RESTRICT) {
        break;
      }
      let start = self.cur.span.start();
      if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let part_li = self.parse_name()?;
        if self.tag() == Tag::LParen {
          self.skip_balanced_paren()?;
        }
        name_li.push(self.arena.push(Node::Name {
          part_li,
          span: self.span_from(start),
        }));
      } else {
        self.bump()?;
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
    Ok(self.arena.push_list(name_li))
  }

  /// Parses `GRANT`/`REVOKE`.
  pub(crate) fn parse_grant_stmt(&mut self, revoke: bool, start: u32) -> Result<StmtId> {
    self.bump()?;
    let mut grant_option = false;
    if revoke && self.eat_word(word::GRANT)? {
      self.expect_kw(word::OPTION)?;
      // `REVOKE GRANT OPTION FOR` differs from a plain REVOKE.
      grant_option = true;
    }
    let _ = self.eat_kw(word::FOR)?;
    let mut privilege_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    while !self.at_stmt_end()
      && !self.is_kw(word::ON)
      && !self.is_kw(word::TO)
      && !self.is_kw(word::FROM)
    {
      if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let ident = self.parse_ident_any()?;
        privilege_li.push(self.arena.push_ident(ident));
      } else {
        self.bump()?;
      }
    }
    let mut object = None;
    let mut object_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    if self.eat_kw(word::ON)? {
      object = Some(self.parse_grant_object_kind()?);
      while !self.at_stmt_end() && !self.is_kw(word::TO) && !self.is_kw(word::FROM) {
        if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
          let ident = self.parse_ident_any()?;
          object_li.push(self.arena.push_ident(ident));
        } else {
          self.bump()?;
        }
      }
    }
    if !self.eat_kw(word::TO)? {
      let _ = self.eat_kw(word::FROM)?;
    }
    let mut role_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    while !self.at_stmt_end() {
      if self.eat_word(word::WITH)? {
        if self.eat_word(word::GRANT)? {
          self.expect_kw(word::OPTION)?;
          grant_option = true;
        }
      } else if self.eat_word(word::GRANTED)? {
        self.eat_word(word::BY)?;
        let _ = self.bump()?;
      } else if self.is_kw(word::CASCADE) || self.is_kw(word::RESTRICT) {
        // Consumed after the loop so `behavior` is recorded.
        break;
      } else if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let ident = self.parse_ident_any()?;
        role_li.push(self.arena.push_ident(ident));
      } else {
        self.bump()?;
      }
    }
    let behavior = if self.eat_word(word::CASCADE)? {
      Some(DropBehavior::Cascade)
    } else if self.eat_word(word::RESTRICT)? {
      Some(DropBehavior::Restrict)
    } else {
      None
    };
    let privilege_li = self.arena.push_list(privilege_li);
    let object_li = self.arena.push_list(object_li);
    let role_li = self.arena.push_list(role_li);
    Ok(self.arena.push_stmt(Stmt::Grant(GrantStmt {
      revoke,
      privilege_li,
      object,
      object_li,
      role_li,
      grant_option,
      behavior,
      span: self.span_from(start),
    })))
  }

  /// Parses the object kind after `ON` in `GRANT`.
  fn parse_grant_object_kind(&mut self) -> Result<GrantObject> {
    let object = match self.current_keyword() {
      word::TABLE => GrantObject::Table,
      word::SCHEMA => GrantObject::Schema,
      word::DATABASE => GrantObject::Database,
      word::SEQUENCE => GrantObject::Sequence,
      word::FUNCTION | word::PROCEDURE | word::ROUTINE => GrantObject::Function,
      word::TYPE => GrantObject::Type,
      word::DOMAIN => GrantObject::Domain,
      word::LANGUAGE => GrantObject::Language,
      _ => GrantObject::Generic,
    };
    if !matches!(object, GrantObject::Generic) {
      self.bump()?;
    } else if self.is_kw(word::ALL) {
      self.bump()?;
      self.bump()?;
      self.eat_word(word::IN)?;
      self.eat_word(word::SCHEMA)?;
    }
    Ok(object)
  }
}
