//! ALTER SEQUENCE and ALTER DEFAULT PRIVILEGES parsing.

use super::*;

impl<'a> Parser<'a> {
  /// Parses the body of `ALTER SEQUENCE` as structured option actions.
  pub(super) fn parse_alter_sequence(&mut self) -> Result<(AlterTable, bool)> {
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
    let mut action_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    while !self.at_stmt_end() {
      let action_start = self.cur.span.start();
      let (kind, detail) = if self.eat_kw(word::SET)? {
        let logged = if self.eat_word("logged")? {
          true
        } else {
          self.expect_word(word::UNLOGGED)?;
          false
        };
        if !action_li.is_empty() || !self.at_stmt_end() {
          return Err(self.unexpected());
        }
        (
          AlterActionKind::Set,
          AlterActionDetail::SequenceLogged(logged),
        )
      } else {
        self.parse_sequence_action()?
      };
      action_li.push(self.arena.push(Node::AlterAction(AlterAction {
        kind,
        name: NodeList::EMPTY,
        definition: None,
        detail,
        tail: String::new(),
        span: self.span_from(action_start),
      })));
      let _ = self.eat_tag(Tag::Comma)?;
    }
    Ok((
      AlterTable {
        name,
        action_li: self.arena.push_list(action_li),
        span: self.span_from(start),
      },
      if_exists,
    ))
  }

  /// Parses one structured `ALTER SEQUENCE` option.
  fn parse_sequence_action(&mut self) -> Result<(AlterActionKind, AlterActionDetail)> {
    if self.eat_word(word::OWNER)? {
      self.expect_kw(word::TO)?;
      return Ok((
        AlterActionKind::Owner,
        AlterActionDetail::Owner(self.parse_name_any()?),
      ));
    }
    if self.eat_word(word::INCREMENT)? {
      let _ = self.eat_kw(word::BY)?;
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceIncrement(self.parse_expr()?),
      ));
    }
    if self.eat_word(word::MINVALUE)? {
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceMinValue(self.parse_expr()?),
      ));
    }
    if self.eat_word(word::MAXVALUE)? {
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceMaxValue(self.parse_expr()?),
      ));
    }
    if self.eat_kw(word::NO)? {
      if self.eat_word(word::MINVALUE)? {
        return Ok((
          AlterActionKind::Generic,
          AlterActionDetail::SequenceNoMinValue,
        ));
      }
      if self.eat_word(word::MAXVALUE)? {
        return Ok((
          AlterActionKind::Generic,
          AlterActionDetail::SequenceNoMaxValue,
        ));
      }
      self.expect_word(word::CYCLE)?;
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceCycle(false),
      ));
    }
    if self.eat_word(word::START)? {
      let _ = self.eat_kw(word::WITH)?;
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceStart(self.parse_expr()?),
      ));
    }
    if self.eat_word(word::CACHE)? {
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceCache(self.parse_expr()?),
      ));
    }
    if self.eat_kw(word::CYCLE)? {
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceCycle(true),
      ));
    }
    if self.eat_word(word::RESTART)? {
      let value =
        if self.eat_kw(word::WITH)? || matches!(self.tag(), Tag::Number | Tag::Minus | Tag::Plus) {
          Some(self.parse_expr()?)
        } else {
          None
        };
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceRestart(value),
      ));
    }
    if self.eat_word(word::OWNED)? {
      self.expect_word(word::BY)?;
      if self.eat_kw(word::NONE)? {
        return Ok((
          AlterActionKind::Generic,
          AlterActionDetail::SequenceOwnedBy(None),
        ));
      }
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceOwnedBy(Some(self.parse_name_any()?)),
      ));
    }
    if self.eat_kw(word::AS)? {
      let ty = self.parse_type_name()?;
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceType(ty),
      ));
    }
    Err(self.unexpected())
  }

  fn parse_default_acl_role_li(&mut self) -> Result<NodeList> {
    let mut role_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let ident = match self.current_keyword() {
        word::CURRENT_USER | word::CURRENT_ROLE | word::SESSION_USER => self.parse_ident_any()?,
        word::WITH | word::CASCADE | word::RESTRICT => return Err(self.unexpected()),
        _ => self.parse_ident()?,
      };
      role_li.push(self.arena.push_ident(ident));
      if !self.eat_tag(Tag::Comma)? {
        return Ok(self.arena.push_list(role_li));
      }
    }
  }

  /// Parses `ALTER DEFAULT PRIVILEGES ...`.
  pub(super) fn parse_alter_default_privileges(&mut self) -> Result<AlterDefaultPrivileges> {
    let start = self.cur.span.start();
    self.bump()?;
    self.expect_word(word::PRIVILEGES)?;
    let mut owner_role = None;
    let mut schema = None;
    loop {
      if self.eat_kw(word::FOR)? {
        if owner_role.is_some() {
          return Err(self.unexpected());
        }
        if !self.eat_word(word::ROLE)? {
          self.expect_kw(word::USER)?;
        }
        owner_role = Some(self.parse_default_acl_role_li()?);
      } else if self.eat_kw(word::IN)? {
        self.expect_word(word::SCHEMA)?;
        if schema.is_some() {
          return Err(self.unexpected());
        }
        let mut schema_li: SmallVec<[NodeId; 4]> = SmallVec::new();
        loop {
          let ident = self.parse_ident()?;
          schema_li.push(self.arena.push_ident(ident));
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        schema = Some(self.arena.push_list(schema_li));
      } else {
        break;
      }
    }
    let mut grant_option = false;
    let revoke = if self.eat_kw(word::GRANT)? {
      false
    } else {
      self.expect_kw(word::REVOKE)?;
      if self.eat_kw(word::GRANT)? {
        self.expect_kw(word::OPTION)?;
        self.expect_kw(word::FOR)?;
        grant_option = true;
      }
      true
    };
    let mut privilege_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    loop {
      if self.is_kw(word::ON) || self.is_kw(word::GRANT) {
        return Err(self.unexpected());
      }
      let all = self.is_kw(word::ALL);
      let mut ident: Ident<'a> = self.parse_ident_any()?;
      if all {
        if !privilege_li.is_empty() {
          return Err(self.unexpected());
        }
        if self.eat_word(word::PRIVILEGES)? {
          ident.name = LocalHipStr::borrowed("all privileges");
          ident.span = self.span_from(ident.span.start());
        }
      }
      privilege_li.push(self.arena.push_ident(ident));
      if all || !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_kw(word::ON)?;
    let object = if self.eat_word(word::TABLES)? {
      DefaultPrivilegeObject::Table
    } else if self.eat_word(word::SEQUENCES)? {
      DefaultPrivilegeObject::Sequence
    } else if self.eat_word(word::FUNCTIONS)? || self.eat_word(word::ROUTINES)? {
      DefaultPrivilegeObject::Routine
    } else if self.eat_word("schemas")? {
      DefaultPrivilegeObject::Schema
    } else if self.eat_word("types")? {
      DefaultPrivilegeObject::Type
    } else if self.eat_word("large")? {
      self.expect_word("objects")?;
      DefaultPrivilegeObject::LargeObject
    } else {
      return Err(self.unexpected());
    };
    if revoke {
      self.expect_kw(word::FROM)?;
    } else {
      self.expect_kw(word::TO)?;
    }
    let grantee_li = self.parse_default_acl_role_li()?;
    let behavior = if revoke {
      if self.eat_kw(word::CASCADE)? {
        Some(DropBehavior::Cascade)
      } else if self.eat_kw(word::RESTRICT)? {
        Some(DropBehavior::Restrict)
      } else {
        None
      }
    } else {
      if self.eat_kw(word::WITH)? {
        self.expect_kw(word::GRANT)?;
        self.expect_kw(word::OPTION)?;
        grant_option = true;
      }
      None
    };
    if !self.at_stmt_end() {
      return Err(self.unexpected());
    }
    Ok(AlterDefaultPrivileges {
      owner_role,
      schema,
      revoke,
      grant_option,
      behavior,
      privilege_li: self.arena.push_list(privilege_li),
      object,
      grantee_li,
      span: self.span_from(start),
    })
  }
}
