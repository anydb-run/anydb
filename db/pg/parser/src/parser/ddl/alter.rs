//! ALTER and DROP statements.

use smallvec::SmallVec;

use super::Parser;
use crate::{
  AlterAction, AlterActionDetail, AlterActionKind, AlterExtensionAction, AlterExtensionDef,
  AlterObject, AlterStmt, AlterTable, DatabaseDef, DropBehavior, DropKind, DropStmt, EnumAnchor,
  ExprAstId, FunctionDef, GenericDef, Node, NodeId, NodeList, RlsToggle, RoleDef, SchemaDef, Stmt,
  StmtId,
  error::Result,
  keyword::word,
  token::{Tag, TokenKind},
};

/// Kind, name, definition and structured detail of one parsed action branch.
type AlterActionParts = (AlterActionKind, NodeList, Option<NodeId>, AlterActionDetail);

impl<'a> Parser<'a> {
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
    Ok(self.arena.push_stmt(Stmt::Alter(Box::new(AlterStmt {
      object,
      if_exists,
      span: self.span_from(start),
    }))))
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
      or_replace: false,
      name,
      arg_li: NodeList::EMPTY,
      return_type: None,
      returns_set: false,
      language: NodeList::EMPTY,
      body: None,
      link_symbol: None,
      strict: false,
      security_definer: false,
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
    let (kind, name, definition, detail) = if self.eat_kw(word::ADD)? {
      if self.eat_kw(word::COLUMN)? {
        if self.is_kw(word::IF) {
          self.bump()?;
          self.expect_kw(word::NOT)?;
          self.expect_word(word::EXISTS)?;
        }
        let definition = Some(self.parse_column_def()?);
        (
          AlterActionKind::AddColumn,
          NodeList::EMPTY,
          definition,
          AlterActionDetail::None,
        )
      } else if self.starts_table_constraint() {
        let name = NodeList::EMPTY;
        let definition = Some(self.parse_table_constraint()?);
        (
          AlterActionKind::AddConstraint,
          name,
          definition,
          AlterActionDetail::None,
        )
      } else if self.is_kw(word::VALUE) && self.peek_starts_enum_value()? {
        let detail = self.parse_add_enum_value()?;
        (AlterActionKind::Generic, NodeList::EMPTY, None, detail)
      } else {
        (
          AlterActionKind::Generic,
          NodeList::EMPTY,
          None,
          AlterActionDetail::None,
        )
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
          AlterActionDetail::None,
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
          AlterActionDetail::None,
        )
      }
    } else if self.eat_kw(word::ALTER)? {
      self.eat_kw(word::COLUMN)?;
      let node = self.parse_alter_column_name()?;
      let (definition, detail) = if self.eat_kw(word::TYPE)? {
        (Some(self.parse_type_name()?), AlterActionDetail::None)
      } else if self.eat_word(word::DATA)? {
        self.expect_word(word::TYPE)?;
        (Some(self.parse_type_name()?), AlterActionDetail::None)
      } else if self.is_kw(word::SET) && self.peek_is_kw(word::DEFAULT)? {
        self.bump()?;
        self.bump()?;
        let expr = self.parse_expr()?;
        (Some(expr.node()), AlterActionDetail::SetDefault(expr))
      } else {
        // Clause words after the column name stay in the tail; the markers
        // below classify them from the lookahead without consuming.
        let detail = if self.is_kw(word::SET) {
          if self.peek_is_kw(word::NOT)? {
            AlterActionDetail::SetNotNull
          } else {
            AlterActionDetail::None
          }
        } else if self.is_kw(word::DROP) {
          if self.peek_is_kw(word::DEFAULT)? {
            AlterActionDetail::DropDefault
          } else if self.peek_is_kw(word::NOT)? {
            AlterActionDetail::DropNotNull
          } else {
            AlterActionDetail::None
          }
        } else {
          AlterActionDetail::None
        };
        (None, detail)
      };
      (
        AlterActionKind::AlterColumn,
        self.arena.push_list([node]),
        definition,
        detail,
      )
    } else if self.eat_word(word::ENABLE)? {
      self.finish_row_security(RlsToggle::Enable)?
    } else if self.eat_word(word::DISABLE)? {
      self.finish_row_security(RlsToggle::Disable)?
    } else if self.eat_word(word::FORCE)? {
      self.finish_row_security(RlsToggle::Force)?
    } else if self.eat_kw(word::NO)? {
      // `NO FORCE ROW LEVEL SECURITY`; a bare `NO ROW ...` keeps its legacy
      // shape with no structured toggle.
      if self.eat_word(word::FORCE)? {
        self.finish_row_security(RlsToggle::NoForce)?
      } else {
        let kind = self.finish_bare_row_security()?;
        (kind, NodeList::EMPTY, None, AlterActionDetail::None)
      }
    } else if self.eat_word(word::OWNER)? {
      (
        AlterActionKind::Owner,
        NodeList::EMPTY,
        None,
        AlterActionDetail::None,
      )
    } else if self.eat_word(word::RENAME)? {
      let detail = if self.is_kw(word::VALUE) {
        self.parse_rename_enum_value()?
      } else {
        AlterActionDetail::None
      };
      (AlterActionKind::Rename, NodeList::EMPTY, None, detail)
    } else if self.eat_kw(word::SET)? {
      (
        AlterActionKind::Set,
        NodeList::EMPTY,
        None,
        AlterActionDetail::None,
      )
    } else if self.eat_kw(word::RESET)? {
      (
        AlterActionKind::Reset,
        NodeList::EMPTY,
        None,
        AlterActionDetail::None,
      )
    } else {
      (
        AlterActionKind::Generic,
        NodeList::EMPTY,
        None,
        AlterActionDetail::None,
      )
    };
    let tail_start = self.cur.span.start() as usize;
    self.skip_action_tail()?;
    let tail = self
      .src
      .get(tail_start..self.last_end as usize)
      .unwrap_or("")
      .trim()
      .to_owned();
    Ok(self.arena.push(Node::AlterAction(AlterAction {
      kind,
      name,
      definition,
      detail,
      tail,
      span: self.span_from(start),
    })))
  }

  /// Completes an `ENABLE/DISABLE/FORCE ROW LEVEL SECURITY` sequence.
  fn finish_row_security(&mut self, toggle: RlsToggle) -> Result<AlterActionParts> {
    if self.eat_kw(word::ROW)? {
      self.expect_word(word::LEVEL)?;
      self.expect_word(word::SECURITY)?;
      Ok((
        AlterActionKind::RowLevelSecurity,
        NodeList::EMPTY,
        None,
        AlterActionDetail::RowLevelSecurity(toggle),
      ))
    } else {
      Ok((
        AlterActionKind::TriggerState,
        NodeList::EMPTY,
        None,
        AlterActionDetail::None,
      ))
    }
  }

  /// Completes a bare `NO ROW LEVEL SECURITY` sequence without a toggle.
  fn finish_bare_row_security(&mut self) -> Result<AlterActionKind> {
    if self.eat_kw(word::ROW)? {
      self.expect_word(word::LEVEL)?;
      self.expect_word(word::SECURITY)?;
      Ok(AlterActionKind::RowLevelSecurity)
    } else {
      Ok(AlterActionKind::TriggerState)
    }
  }

  /// Whether the token after a leading `VALUE` starts an enum label clause.
  ///
  /// A bare `ADD value ...` that names a column keeps the legacy tail shape.
  fn peek_starts_enum_value(&mut self) -> Result<bool> {
    let next = self.peek()?;
    Ok(matches!(
      &next.kind,
      TokenKind::String { .. } | TokenKind::Keyword { text: word::IF, .. }
    ))
  }

  /// Parses `ADD VALUE [IF NOT EXISTS] 'label' [BEFORE|AFTER 'anchor']`.
  fn parse_add_enum_value(&mut self) -> Result<AlterActionDetail> {
    self.bump()?;
    let mut if_not_exists = false;
    if self.is_kw(word::IF) {
      self.bump()?;
      let has_not = self.eat_kw(word::NOT)?;
      let has_exists = self.eat_word(word::EXISTS)?;
      if_not_exists = has_not && has_exists;
    }
    let label = self.string_literal_opt()?;
    let anchor = if self.eat_kw(word::BEFORE)? {
      Some(EnumAnchor {
        label: self.string_literal_opt()?,
        after: false,
      })
    } else if self.eat_kw(word::AFTER)? {
      Some(EnumAnchor {
        label: self.string_literal_opt()?,
        after: true,
      })
    } else {
      None
    };
    Ok(AlterActionDetail::AddEnumValue {
      if_not_exists,
      label,
      anchor,
    })
  }

  /// Parses `RENAME VALUE 'old' TO 'new'`.
  fn parse_rename_enum_value(&mut self) -> Result<AlterActionDetail> {
    self.bump()?;
    let old = self.string_literal_opt()?;
    let new = if self.eat_kw(word::TO)? {
      self.string_literal_opt()?
    } else {
      None
    };
    Ok(AlterActionDetail::RenameEnumValue { old, new })
  }

  /// Borrows the current token as a string literal when it is one.
  fn string_literal_opt(&mut self) -> Result<Option<ExprAstId>> {
    if matches!(self.tag(), Tag::String) {
      Ok(Some(self.parse_literal()?))
    } else {
      Ok(None)
    }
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
        force: false,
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
    let mut force = false;
    if self.eat_word(word::WITH)? {
      if kind != DropKind::Database {
        return Err(self.unexpected());
      }
      self.expect_tag(Tag::LParen)?;
      loop {
        if self.eat_word(word::FORCE)? {
          force = true;
        } else {
          return Err(self.unexpected());
        }
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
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
  fn parse_drop_name_li(&mut self) -> Result<NodeList> {
    let mut name_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      if self.at_stmt_end()
        || self.is_kw(word::CASCADE)
        || self.is_kw(word::RESTRICT)
        || self.is_kw(word::WITH)
      {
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
}
