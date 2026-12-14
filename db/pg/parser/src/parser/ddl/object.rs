//! Views, sequences, types, roles, policies, triggers and functions.

use anydb_sql_ir::PolicyCommand;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  FunctionArg, FunctionDef, Node, NodeId, NodeList, PolicyDef, RoleDef, SequenceDef, SequenceOwner,
  SequenceSpec, TriggerDef, TriggerTiming, TypeDef, TypeDefKind, ViewDef,
  error::Result,
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses `CREATE [MATERIALIZED] VIEW` after the keyword.
  pub(super) fn parse_create_view(&mut self, materialized: bool) -> Result<ViewDef> {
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
    let mut with_data = None;
    if self.eat_word(word::WITH)? {
      if self.eat_word(word::NO)? {
        self.expect_word(word::DATA)?;
        with_data = Some(false);
      } else if self.eat_word(word::DATA)? {
        with_data = Some(true);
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
      with_data,
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }

  /// Parses `CREATE SEQUENCE`.
  pub(super) fn parse_create_sequence(&mut self) -> Result<SequenceDef> {
    let start = self.cur.span.start();
    self.expect_word(word::SEQUENCE)?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = self.parse_name()?;
    let spec = self.parse_sequence_spec()?;
    let option_li = self.parse_tolerant_word_li()?;
    Ok(SequenceDef {
      name,
      if_not_exists,
      option_li,
      spec,
      span: self.span_from(start),
    })
  }

  /// Parses the modelled `CREATE SEQUENCE` options.
  ///
  /// Unknown option words stop the structured pass so the caller keeps their
  /// verbatim text in `option_li`.
  fn parse_sequence_spec(&mut self) -> Result<SequenceSpec> {
    let mut spec = SequenceSpec::default();
    loop {
      if self.eat_kw(word::AS)? {
        spec.data_type = Some(self.parse_type_name()?);
      } else if self.eat_kw(word::INCREMENT)? {
        let _ = self.eat_kw(word::BY)?;
        spec.increment = Some(self.parse_expr()?);
      } else if self.eat_kw(word::MINVALUE)? {
        spec.min_value = Some(self.parse_expr()?);
      } else if self.eat_kw(word::MAXVALUE)? {
        spec.max_value = Some(self.parse_expr()?);
      } else if self.eat_kw(word::START)? {
        let _ = self.eat_kw(word::WITH)?;
        spec.start = Some(self.parse_expr()?);
      } else if self.eat_kw(word::CACHE)? {
        spec.cache = Some(self.parse_expr()?);
      } else if self.eat_kw(word::CYCLE)? {
        spec.cycle = Some(true);
      } else if self.eat_kw(word::OWNED)? {
        self.expect_kw(word::BY)?;
        if self.eat_kw(word::NONE)? {
          spec.owned_by = Some(SequenceOwner::NoOwner);
        } else {
          spec.owned_by = Some(SequenceOwner::Column(self.parse_name_any()?));
        }
      } else if self.is_kw(word::NO) {
        let no_kw = self.peek_keyword_text()?;
        let handled = match no_kw {
          Some(text) if text == word::MINVALUE => {
            self.bump()?;
            self.bump()?;
            spec.no_min_value = true;
            true
          }
          Some(text) if text == word::MAXVALUE => {
            self.bump()?;
            self.bump()?;
            spec.no_max_value = true;
            true
          }
          Some(text) if text == word::CYCLE => {
            self.bump()?;
            self.bump()?;
            spec.cycle = Some(false);
            true
          }
          _ => false,
        };
        if !handled {
          break;
        }
      } else {
        break;
      }
    }
    Ok(spec)
  }

  /// Keyword spelling of the lookahead token, without consuming it.
  fn peek_keyword_text(&mut self) -> Result<Option<&'static str>> {
    Ok(match &self.peek()?.kind {
      TokenKind::Keyword { text, .. } => Some(text),
      _ => None,
    })
  }

  /// Parses `CREATE TYPE`.
  pub(super) fn parse_create_type(&mut self) -> Result<TypeDef> {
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
  pub(super) fn parse_create_domain(&mut self) -> Result<TypeDef> {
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
  pub(super) fn parse_create_role(&mut self) -> Result<RoleDef> {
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
  pub(super) fn parse_create_policy(&mut self) -> Result<PolicyDef> {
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
  pub(super) fn parse_create_trigger(&mut self) -> Result<TriggerDef> {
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
  pub(super) fn parse_create_function(&mut self, or_replace: bool) -> Result<FunctionDef> {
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
    let mut security_definer = false;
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
        if let Some(definer) = self.parse_create_function_option()? {
          security_definer = definer;
        }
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
      or_replace,
      name,
      arg_li,
      return_type,
      returns_set,
      language,
      body,
      link_symbol,
      strict,
      security_definer,
      volatility,
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }

  /// Validates one `CREATE FUNCTION` option that carries no AST node.
  ///
  /// Returns the `SECURITY DEFINER` flag when the option is a security clause
  /// so the caller records it on the function definition.
  fn parse_create_function_option(&mut self) -> Result<Option<bool>> {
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
      return Ok(None);
    }
    if self.eat_word(word::NOT)? {
      self.expect_word(word::LEAKPROOF)?;
      return Ok(None);
    }
    if self.eat_word(word::CALLED)? {
      self.expect_kw(word::ON)?;
      self.expect_word(word::NULL)?;
      self.expect_word(word::INPUT)?;
      return Ok(None);
    }
    if self.eat_word(word::RETURNS)? {
      self.expect_word(word::NULL)?;
      self.expect_kw(word::ON)?;
      self.expect_word(word::NULL)?;
      self.expect_word(word::INPUT)?;
      return Ok(None);
    }
    if self.eat_word("external")? {
      self.expect_kw(word::SECURITY)?;
      return self.expect_security_mode().map(Some);
    }
    if self.eat_kw(word::SECURITY)? {
      return self.expect_security_mode().map(Some);
    }
    if self.eat_word(word::PARALLEL)? {
      let _ = self.parse_ident_any()?;
      return Ok(None);
    }
    if self.eat_word(word::SUPPORT)? {
      let _ = self.parse_name()?;
      return Ok(None);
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
      return Ok(None);
    }
    if self.eat_word(word::COST)? || self.eat_word(word::ROWS)? {
      let _ = self.parse_expr()?;
      return Ok(None);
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
      return Ok(None);
    }
    if self.eat_kw(word::RESET)? {
      let _ = self.parse_name_any()?;
      return Ok(None);
    }
    Err(self.unexpected())
  }

  /// Consumes the `DEFINER` or `INVOKER` word after `SECURITY`.
  fn expect_security_mode(&mut self) -> Result<bool> {
    if self.eat_word(word::DEFINER)? {
      Ok(true)
    } else {
      self.expect_word(word::INVOKER)?;
      Ok(false)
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
}
