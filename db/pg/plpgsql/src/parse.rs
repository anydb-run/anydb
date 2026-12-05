//! Recursive-descent PL/pgSQL parser.
//!
//! The parser owns only syntax. Embedded SQL is split into text and candidate
//! variable references so the compiler can bind the latter to compile-time
//! slots; the statement text itself is prepared by the host unchanged.

use anydb_base::OwnedDatum;
use anydb_parser::{NumKind, Span, Tag, Token, TokenKind};

use crate::{
  ast::{
    AliasAst, BlockAst, ColAst, DeclAst, DiagItem, ExprAst, ExprKind, FunctionAst, FunctionKind,
    HandlerAst, IntoAst, ParamAst, ParamMode, QueryAst, RaiseAst, RaiseLevel, RaiseOption,
    ReturnAst, SqlAst, SqlPiece, Stmt, Target, Volatility,
  },
  error::{Error, Result},
  lex::Cursor,
  value::{BinOp, UnOp},
};

/// Words that introduce a SQL statement rather than an assignment.
const SQL_STARTER: &[&str] = &[
  "select",
  "with",
  "values",
  "insert",
  "update",
  "delete",
  "merge",
  "call",
  "truncate",
  "create",
  "alter",
  "drop",
  "grant",
  "revoke",
  "comment",
  "analyze",
  "analyse",
  "vacuum",
  "copy",
  "listen",
  "unlisten",
  "notify",
  "reset",
  "set",
  "show",
  "explain",
  "prepare",
  "deallocate",
  "discard",
  "reindex",
  "cluster",
  "checkpoint",
  "lock",
  "refresh",
];

/// Words that can terminate a type name at depth zero.
const FUNCTION_OPTION: &[&str] = &[
  "language",
  "as",
  "immutable",
  "stable",
  "volatile",
  "strict",
  "security",
  "cost",
  "rows",
  "parallel",
  "leakproof",
  "window",
  "support",
  "transform",
  "called",
  "returns",
  "set",
];

/// Words after which a name is a relation, not a PL/pgSQL variable.
const RELATION_POSITION: &[&str] = &[
  "from",
  "join",
  "update",
  "insert",
  "into",
  "table",
  "on",
  "using",
  "delete",
  "truncate",
  "references",
  "call",
];

/// Words that can begin a clause after `SELECT ... INTO target`.
const SELECT_BOUNDARY: &[&str] = &[
  "from",
  "where",
  "group",
  "having",
  "order",
  "limit",
  "offset",
  "union",
  "intersect",
  "except",
  "window",
  "fetch",
  "for",
  "into",
  "returning",
];

/// Parses one `CREATE [OR REPLACE] FUNCTION / PROCEDURE` statement.
pub fn parse_function(src: &str) -> Result<FunctionAst> {
  let mut parser = Parser::new(src)?;
  parser.parse_create()
}

/// Parses one anonymous `DO` block.
pub fn parse_do(src: &str) -> Result<FunctionAst> {
  let mut parser = Parser::new(src)?;
  parser.parse_do()
}

/// Parses a bare PL/pgSQL body, as used by tests and by the cache loader.
pub fn parse_body(src: &str) -> Result<BlockAst> {
  let mut parser = Parser::new(src)?;
  let block = parser.parse_block(None, false)?;
  if !parser.cursor.eof() {
    return Err(parser.cursor.syntax("unexpected text after block"));
  }
  Ok(block)
}

/// Parser state.
/// Hard cap on parser recursion; matches the compiler and evaluator.
const MAX_RECURSION_DEPTH: u16 = 256;

struct Parser<'a> {
  cursor: Cursor<'a>,
  depth: u16,
}

impl<'a> Parser<'a> {
  fn new(src: &'a str) -> Result<Self> {
    Ok(Self {
      cursor: Cursor::new(src)?,
      depth: 0,
    })
  }

  /// Runs `body` one recursion level deeper, rejecting excessive nesting.
  fn guard<T>(&mut self, body: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
    self.depth = self.depth.saturating_add(1);
    if self.depth > MAX_RECURSION_DEPTH {
      self.depth -= 1;
      return Err(Error::DepthLimit);
    }
    let out = body(&mut *self);
    self.depth -= 1;
    out
  }

  // ---------------------------------------------------------------- header

  fn parse_create(&mut self) -> Result<FunctionAst> {
    self.cursor.expect_word("create")?;
    let replace = self.cursor.eat_word("or")?;
    if replace {
      self.cursor.expect_word("replace")?;
    }
    let kind = if self.cursor.eat_word("function")? {
      FunctionKind::Function
    } else if self.cursor.eat_word("procedure")? {
      FunctionKind::Procedure
    } else {
      return Err(self.cursor.syntax("expected FUNCTION or PROCEDURE"));
    };
    let name = self.parse_qualified_name()?;
    let arg_li = if self.cursor.eat_tag(Tag::LParen)? {
      let arg_li = self.parse_param_li()?;
      self.cursor.expect_tag(Tag::RParen)?;
      arg_li
    } else {
      Vec::new()
    };
    let has_output = arg_li.iter().any(|param| param.mode.is_output());
    let ret = if kind == FunctionKind::Procedure {
      ReturnAst::Void
    } else if self.cursor.is_word("returns") {
      self.cursor.bump()?;
      self.parse_return_ast()?
    } else if has_output {
      // PostgreSQL derives a record result from OUT / INOUT parameters.
      ReturnAst::Void
    } else {
      return Err(self.cursor.syntax("expected RETURNS"));
    };

    let mut volatility = Volatility::default();
    let mut lang = String::from("plpgsql");
    let mut strict = false;
    let mut security_definer = false;
    let mut set_guc = false;
    let mut body_src: Option<String> = None;
    while !self.cursor.eof() {
      if self.cursor.eat_word("language")? {
        lang = self.parse_language()?;
      } else if self.cursor.eat_word("immutable")? {
        volatility = Volatility::Immutable;
      } else if self.cursor.eat_word("stable")? {
        volatility = Volatility::Stable;
      } else if self.cursor.eat_word("volatile")? {
        volatility = Volatility::Volatile;
      } else if self.cursor.eat_word("strict")? {
        strict = true;
      } else if self.cursor.eat_word("called")? {
        self.skip_word(&["on", "null", "input"])?;
        strict = false;
      } else if self.cursor.eat_word("returns")? {
        self.skip_word(&["null", "on", "null", "input"])?;
        strict = true;
      } else if self.cursor.eat_word("security")? {
        security_definer = self.cursor.eat_word("definer")?;
        if !security_definer {
          let _ = self.cursor.eat_word("invoker")?;
        }
      } else if self.cursor.eat_word("set")? {
        set_guc = true;
        self.skip_set_clause()?;
      } else if self.cursor.eat_word("as")? {
        let TokenKind::String { value, .. } = self.cursor.cur().kind.clone() else {
          return Err(self.cursor.syntax("expected string body after AS"));
        };
        body_src = Some(value.to_string());
        self.cursor.bump()?;
        // A second string is the C symbol of a non-PLSQL function.
        if matches!(self.cursor.cur().kind, TokenKind::String { .. }) {
          self.cursor.bump()?;
        }
      } else if self.cursor.eat_word("cost")?
        || self.cursor.eat_word("rows")?
        || self.cursor.eat_word("parallel")?
      {
        self.cursor.bump()?;
      } else if self.cursor.eat_word("leakproof")? || self.cursor.eat_word("window")? {
        // Flags with no argument.
      } else if self.cursor.eat_word("not")? {
        let _ = self.cursor.eat_word("leakproof")?;
      } else if self.cursor.eat_word("support")? || self.cursor.eat_word("transform")? {
        self.skip_to_option_boundary()?;
      } else if self.cursor.eat_tag(Tag::Semicolon)? {
        if !self.cursor.eof() {
          return Err(
            self
              .cursor
              .syntax("unexpected text after function definition"),
          );
        }
        break;
      } else {
        return Err(
          self
            .cursor
            .syntax("unexpected token in function definition"),
        );
      }
    }
    if lang != "plpgsql" {
      return Err(Error::Unsupported("only LANGUAGE plpgsql is compiled here"));
    }
    let Some(body_src) = body_src else {
      return Err(Error::Unsupported("function body is missing"));
    };
    let body = parse_body(&body_src)?;
    Ok(FunctionAst {
      name,
      kind,
      param_li: arg_li,
      ret,
      lang,
      volatility,
      strict,
      security_definer,
      set_guc,
      body,
      body_src,
    })
  }

  /// Reads a language name given as an identifier or a string literal.
  fn parse_language(&mut self) -> Result<String> {
    if let TokenKind::String { value, .. } = self.cursor.cur().kind.clone() {
      self.cursor.bump()?;
      Ok(value.as_str().to_ascii_lowercase())
    } else {
      Ok(self.cursor.expect_ident()?.to_ascii_lowercase())
    }
  }

  fn parse_do(&mut self) -> Result<FunctionAst> {
    self.cursor.expect_word("do")?;
    let mut lang = String::from("plpgsql");
    let mut body_src: Option<String> = None;
    while !self.cursor.eof() {
      if self.cursor.eat_word("language")? {
        lang = self.parse_language()?;
      } else if self.cursor.eat_word("as")? {
        continue;
      } else if let TokenKind::String { value, .. } = self.cursor.cur().kind.clone() {
        if body_src.is_some() {
          return Err(self.cursor.syntax("duplicate DO body"));
        }
        body_src = Some(value.to_string());
        self.cursor.bump()?;
      } else if self.cursor.eat_tag(Tag::Semicolon)? {
        if !self.cursor.eof() {
          return Err(self.cursor.syntax("unexpected text after DO block"));
        }
        break;
      } else {
        return Err(self.cursor.syntax("unexpected token in DO block"));
      }
    }
    if lang != "plpgsql" {
      return Err(Error::Unsupported("only LANGUAGE plpgsql is compiled here"));
    }
    let Some(body_src) = body_src else {
      return Err(Error::Unsupported("DO body is missing"));
    };
    let body = parse_body(&body_src)?;
    Ok(FunctionAst {
      name: String::new(),
      kind: FunctionKind::Do,
      param_li: Vec::new(),
      ret: ReturnAst::Void,
      lang,
      volatility: Volatility::Volatile,
      strict: false,
      security_definer: false,
      set_guc: false,
      body,
      body_src,
    })
  }

  fn parse_qualified_name(&mut self) -> Result<String> {
    let mut name = self.cursor.expect_ident()?;
    while self.cursor.eat_tag(Tag::Dot)? {
      name.push('.');
      name.push_str(&self.cursor.expect_ident()?);
    }
    Ok(name)
  }

  fn parse_return_ast(&mut self) -> Result<ReturnAst> {
    if self.cursor.eat_word("table")? {
      self.cursor.expect_tag(Tag::LParen)?;
      let mut col_li = Vec::new();
      loop {
        let name = self.cursor.expect_ident()?;
        let type_name = self.collect_type(&[])?;
        if type_name.is_empty() {
          return Err(self.cursor.syntax("expected a column type"));
        }
        col_li.push(ColAst { name, type_name });
        if !self.cursor.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.cursor.expect_tag(Tag::RParen)?;
      return Ok(ReturnAst::Table(col_li));
    }
    if self.cursor.eat_word("setof")? {
      let type_name = self.collect_type(FUNCTION_OPTION)?;
      if type_name.is_empty() {
        return Err(self.cursor.syntax("expected SETOF type"));
      }
      return Ok(ReturnAst::SetOf(type_name));
    }
    let type_name = self.collect_type(FUNCTION_OPTION)?;
    if type_name.is_empty() {
      return Err(self.cursor.syntax("expected return type"));
    }
    if type_name.eq_ignore_ascii_case("void") {
      Ok(ReturnAst::Void)
    } else {
      Ok(ReturnAst::One(type_name))
    }
  }

  fn parse_param_li(&mut self) -> Result<Vec<ParamAst>> {
    let mut param_li = Vec::new();
    if self.cursor.tag() == Tag::RParen {
      return Ok(param_li);
    }
    loop {
      let mode = if self.cursor.eat_word("out")? {
        ParamMode::Out
      } else if self.cursor.eat_word("inout")? {
        ParamMode::InOut
      } else if self.cursor.eat_word("variadic")? {
        ParamMode::Variadic
      } else {
        let _ = self.cursor.eat_word("in")?;
        ParamMode::In
      };
      let name = self.param_name()?;
      let type_name = self.collect_type(&["default"])?;
      if type_name.is_empty() {
        return Err(self.cursor.syntax("expected a parameter type"));
      }
      let default = if self.cursor.eat_word("default")?
        || self.cursor.eat_tag(Tag::ColonEquals)?
        || self.cursor.eat_tag(Tag::Eq)?
      {
        Some(self.parse_expr()?)
      } else {
        None
      };
      param_li.push(ParamAst {
        name,
        mode,
        type_name,
        default,
      });
      if !self.cursor.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(param_li)
  }

  /// Distinguishes `arg integer` from an unnamed `integer` parameter.
  fn param_name(&mut self) -> Result<Option<String>> {
    let Some(word) = self.cursor.word().map(str::to_owned) else {
      return Ok(None);
    };
    let quoted = self.cursor.is_quoted();
    let separator_next = matches!(
      self.cursor.peek_tag(),
      Tag::Comma | Tag::RParen | Tag::ColonEquals | Tag::Eq
    ) || self.cursor.peek_is_word_any(&["default"]);
    let starts_type = !quoted
      && (is_type_word(&word)
        || separator_next
        || self.cursor.peek_tag() == Tag::Dot
        || self.cursor.peek_tag() == Tag::LParen);
    if starts_type {
      return Ok(None);
    }
    self.cursor.bump()?;
    Ok(Some(word))
  }

  fn skip_word(&mut self, word_li: &[&str]) -> Result<()> {
    for word in word_li {
      if !self.cursor.eat_word(word)? {
        break;
      }
    }
    Ok(())
  }

  /// Skips a function-level `SET name TO value` clause.
  fn skip_set_clause(&mut self) -> Result<()> {
    let mut depth = 0i32;
    while !self.cursor.eof() {
      if depth == 0
        && self.cursor.word().is_some_and(|word| {
          FUNCTION_OPTION
            .iter()
            .any(|opt| word.eq_ignore_ascii_case(opt))
        })
      {
        return Ok(());
      }
      match self.cursor.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        Tag::Semicolon if depth == 0 => return Ok(()),
        _ => {}
      }
      self.cursor.bump()?;
    }
    Ok(())
  }

  fn skip_to_option_boundary(&mut self) -> Result<()> {
    while !self.cursor.eof() {
      if self.cursor.word().is_some_and(|word| {
        FUNCTION_OPTION
          .iter()
          .any(|opt| word.eq_ignore_ascii_case(opt))
      }) {
        return Ok(());
      }
      self.cursor.bump()?;
    }
    Ok(())
  }

  // ----------------------------------------------------------------- block

  fn parse_block(&mut self, label: Option<String>, nested: bool) -> Result<BlockAst> {
    self.guard(|parser| parser.parse_block_inner(label, nested))
  }

  fn parse_block_inner(&mut self, label: Option<String>, nested: bool) -> Result<BlockAst> {
    let decl_li = if self.cursor.eat_word("declare")? {
      self.parse_decl_li()?
    } else {
      Vec::new()
    };
    self.cursor.expect_word("begin")?;
    let stmt_li = self.parse_stmt_li(&["end", "exception"])?;
    let handler_li = if self.cursor.eat_word("exception")? {
      self.parse_handler_li()?
    } else {
      Vec::new()
    };
    self.cursor.expect_word("end")?;
    let end_label = if self.cursor.word().is_some() && self.cursor.tag() != Tag::Semicolon {
      Some(self.cursor.expect_ident()?)
    } else {
      None
    };
    self.check_end_label(label.as_deref(), end_label.as_deref())?;
    if nested {
      self.cursor.expect_tag(Tag::Semicolon)?;
    } else {
      let _ = self.cursor.eat_tag(Tag::Semicolon)?;
    }
    Ok(BlockAst {
      label,
      decl_li,
      stmt_li,
      handler_li,
    })
  }

  /// Validates an optional `END label` against its block or loop label.
  fn check_end_label(&self, label: Option<&str>, end_label: Option<&str>) -> Result<()> {
    match (label, end_label) {
      (Some(label), Some(end_label)) if label != end_label => Err(self.cursor.syntax(&format!(
        "end label \"{end_label}\" differs from block's label \"{label}\""
      ))),
      (None, Some(end_label)) => Err(self.cursor.syntax(&format!(
        "end label \"{end_label}\" specified for unlabeled block"
      ))),
      _ => Ok(()),
    }
  }

  fn parse_handler_li(&mut self) -> Result<Vec<HandlerAst>> {
    let mut handler_li = Vec::new();
    while self.cursor.eat_word("when")? {
      let mut cond_li = Vec::new();
      loop {
        cond_li.push(self.parse_condition()?);
        if !self.cursor.eat_word("or")? {
          break;
        }
      }
      self.cursor.expect_word("then")?;
      let body = self.parse_stmt_li(&["when", "end"])?;
      handler_li.push(HandlerAst { cond_li, body });
    }
    Ok(handler_li)
  }

  fn parse_condition(&mut self) -> Result<String> {
    if self.cursor.eat_word("sqlstate")? {
      let TokenKind::String { value, .. } = self.cursor.cur().kind.clone() else {
        return Err(self.cursor.syntax("expected a SQLSTATE string"));
      };
      self.cursor.bump()?;
      return Ok(value.to_string());
    }
    let name = self.cursor.expect_ident()?.to_ascii_lowercase();
    Ok(name)
  }

  fn parse_decl_li(&mut self) -> Result<Vec<DeclAst>> {
    let mut decl_li = Vec::new();
    while !self.cursor.eof() && !self.cursor.is_word("begin") {
      decl_li.push(self.parse_decl()?);
    }
    Ok(decl_li)
  }

  fn parse_decl(&mut self) -> Result<DeclAst> {
    let name = self.cursor.expect_ident()?;
    if self.cursor.eat_word("alias")? {
      self.cursor.expect_word("for")?;
      let alias = match &self.cursor.cur().kind {
        TokenKind::Param(value) => {
          let index = *value;
          self.cursor.bump()?;
          AliasAst::Param(index)
        }
        _ => AliasAst::Var(self.cursor.expect_ident()?),
      };
      self.cursor.expect_tag(Tag::Semicolon)?;
      return Ok(DeclAst {
        name,
        type_name: String::new(),
        constant: false,
        not_null: false,
        default: None,
        alias: Some(alias),
      });
    }
    if self.cursor.is_word("cursor") {
      return Err(Error::Unsupported("explicit cursors are not supported"));
    }
    let constant = self.cursor.eat_word("constant")?;
    if self.cursor.eat_word("collate")? {
      self.cursor.bump()?;
    }
    let type_name = self.collect_type(&["default", "not", "collate"])?;
    if type_name.is_empty() {
      return Err(self.cursor.syntax("expected a variable type"));
    }
    let not_null = if self.cursor.eat_word("not")? {
      self.cursor.expect_word("null")?;
      true
    } else {
      false
    };
    if self.cursor.eat_word("collate")? {
      self.cursor.bump()?;
    }
    let default = if self.cursor.eat_word("default")?
      || self.cursor.eat_tag(Tag::ColonEquals)?
      || self.cursor.eat_tag(Tag::Eq)?
    {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(DeclAst {
      name,
      type_name,
      constant,
      not_null,
      default,
      alias: None,
    })
  }

  // ------------------------------------------------------------ statements

  fn parse_stmt_li(&mut self, stop_word_li: &[&str]) -> Result<Vec<Stmt>> {
    let mut stmt_li = Vec::new();
    while !self.cursor.eof() && !stop_word_li.iter().any(|word| self.cursor.is_word(word)) {
      stmt_li.push(self.parse_stmt()?);
    }
    Ok(stmt_li)
  }

  fn parse_stmt(&mut self) -> Result<Stmt> {
    self.guard(|parser| parser.parse_stmt_inner())
  }

  fn parse_stmt_inner(&mut self) -> Result<Stmt> {
    if self.cursor.operator() == Some("<<") {
      return self.parse_labeled_stmt();
    }
    let Some(word) = self.cursor.word().map(str::to_ascii_lowercase) else {
      return self.parse_assign_or_sql();
    };
    if self.cursor.is_quoted() {
      return self.parse_assign_or_sql();
    }
    match word.as_str() {
      "if" => self.parse_if(),
      "case" => self.parse_case_stmt(),
      "loop" => self.parse_loop(None),
      "while" => self.parse_while(None),
      "for" => self.parse_for(None),
      "exit" => self.parse_exit(),
      "continue" => self.parse_continue(),
      "return" => self.parse_return(),
      "raise" => self.parse_raise(),
      "execute" => self.parse_execute(),
      "get" => self.parse_get_diag(),
      "perform" => self.parse_perform(),
      "commit" => self.parse_txn(true),
      "rollback" => self.parse_txn(false),
      "null" => {
        self.cursor.bump()?;
        self.cursor.expect_tag(Tag::Semicolon)?;
        Ok(Stmt::Null)
      }
      "begin" | "declare" => {
        let block = self.parse_block(None, true)?;
        Ok(Stmt::Block(Box::new(block)))
      }
      "open" | "fetch" | "close" | "move" | "assert" | "foreach" => Err(Error::Unsupported(
        "statement is not implemented by this PL/pgSQL engine",
      )),
      _ => self.parse_assign_or_sql(),
    }
  }

  fn parse_labeled_stmt(&mut self) -> Result<Stmt> {
    self.cursor.bump()?;
    let label = self.cursor.expect_ident()?;
    if self.cursor.operator() == Some(">>") {
      self.cursor.bump()?;
    } else {
      return Err(self.cursor.syntax("expected >> after a label"));
    }
    if self.cursor.is_word("loop") {
      self.parse_loop(Some(label))
    } else if self.cursor.is_word("while") {
      self.parse_while(Some(label))
    } else if self.cursor.is_word("for") {
      self.parse_for(Some(label))
    } else if self.cursor.is_word("begin") || self.cursor.is_word("declare") {
      let block = self.parse_block(Some(label), true)?;
      Ok(Stmt::Block(Box::new(block)))
    } else {
      Err(
        self
          .cursor
          .syntax("a label must precede LOOP, WHILE, FOR or BEGIN"),
      )
    }
  }

  fn parse_if(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("if")?;
    let cond = self.parse_expr()?;
    self.cursor.expect_word("then")?;
    let mut branch_li = vec![(cond, self.parse_stmt_li(&["elsif", "else", "end"])?)];
    while self.cursor.eat_word("elsif")? {
      let cond = self.parse_expr()?;
      self.cursor.expect_word("then")?;
      branch_li.push((cond, self.parse_stmt_li(&["elsif", "else", "end"])?));
    }
    let else_li = if self.cursor.eat_word("else")? {
      self.parse_stmt_li(&["end"])?
    } else {
      Vec::new()
    };
    self.cursor.expect_word("end")?;
    self.cursor.expect_word("if")?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::If { branch_li, else_li })
  }

  fn parse_case_stmt(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("case")?;
    let operand = if self.cursor.is_word("when") {
      None
    } else {
      Some(self.parse_expr()?)
    };
    let mut when_li = Vec::new();
    while self.cursor.eat_word("when")? {
      let mut cond_li = vec![self.parse_expr()?];
      while self.cursor.eat_tag(Tag::Comma)? {
        cond_li.push(self.parse_expr()?);
      }
      self.cursor.expect_word("then")?;
      let body = self.parse_stmt_li(&["when", "else", "end"])?;
      when_li.push((cond_li, body));
    }
    let else_li = if self.cursor.eat_word("else")? {
      self.parse_stmt_li(&["end"])?
    } else {
      Vec::new()
    };
    self.cursor.expect_word("end")?;
    self.cursor.expect_word("case")?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Case {
      operand,
      when_li,
      else_li,
    })
  }

  fn parse_loop(&mut self, label: Option<String>) -> Result<Stmt> {
    self.cursor.expect_word("loop")?;
    let body = self.parse_stmt_li(&["end"])?;
    self.expect_end_loop(label.as_deref())?;
    Ok(Stmt::Loop { label, body })
  }

  fn parse_while(&mut self, label: Option<String>) -> Result<Stmt> {
    self.cursor.expect_word("while")?;
    let cond = self.parse_expr()?;
    self.cursor.expect_word("loop")?;
    let body = self.parse_stmt_li(&["end"])?;
    self.expect_end_loop(label.as_deref())?;
    Ok(Stmt::While { label, cond, body })
  }

  fn expect_end_loop(&mut self, label: Option<&str>) -> Result<()> {
    self.cursor.expect_word("end")?;
    self.cursor.expect_word("loop")?;
    let end_label = if self.cursor.word().is_some() && self.cursor.tag() != Tag::Semicolon {
      Some(self.cursor.expect_ident()?)
    } else {
      None
    };
    self.check_end_label(label, end_label.as_deref())?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(())
  }

  fn parse_for(&mut self, label: Option<String>) -> Result<Stmt> {
    self.cursor.expect_word("for")?;
    let var = self.cursor.expect_ident()?;
    self.cursor.expect_word("in")?;
    let reverse = self.cursor.eat_word("reverse")?;
    if !reverse && self.cursor.is_word("execute") {
      self.cursor.bump()?;
      let sql = self.parse_expr()?;
      let using_li = self.parse_using_opt()?;
      self.cursor.expect_word("loop")?;
      let body = self.parse_stmt_li(&["end"])?;
      self.expect_end_loop(label.as_deref())?;
      return Ok(Stmt::ForQuery {
        label,
        rec: var,
        query: QueryAst {
          stmt: empty_sql(),
          sql: Some(sql),
        },
        using_li,
        body,
      });
    }
    if !reverse
      && self.cursor.word().is_some_and(|word| {
        matches!(
          word.to_ascii_lowercase().as_str(),
          "select" | "with" | "values"
        )
      })
    {
      let stmt = self.collect_sql_until(&["loop"])?;
      self.cursor.expect_word("loop")?;
      let body = self.parse_stmt_li(&["end"])?;
      self.expect_end_loop(label.as_deref())?;
      return Ok(Stmt::ForQuery {
        label,
        rec: var,
        query: QueryAst { stmt, sql: None },
        using_li: Vec::new(),
        body,
      });
    }
    let lo = self.parse_expr()?;
    self.cursor.expect_tag(Tag::DotDot)?;
    let hi = self.parse_expr()?;
    let step = if self.cursor.eat_word("by")? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.cursor.expect_word("loop")?;
    let body = self.parse_stmt_li(&["end"])?;
    self.expect_end_loop(label.as_deref())?;
    Ok(Stmt::ForRange {
      label,
      var,
      reverse,
      lo,
      hi,
      step,
      body,
    })
  }

  fn parse_exit(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("exit")?;
    let label = if self.cursor.word().is_some() && !self.cursor.is_word("when") {
      Some(self.cursor.expect_ident()?)
    } else {
      None
    };
    let when = if self.cursor.eat_word("when")? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Exit { label, when })
  }

  fn parse_continue(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("continue")?;
    let label = if self.cursor.word().is_some() && !self.cursor.is_word("when") {
      Some(self.cursor.expect_ident()?)
    } else {
      None
    };
    let when = if self.cursor.eat_word("when")? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Continue { label, when })
  }

  fn parse_return(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("return")?;
    if self.cursor.eat_word("next")? {
      let expr = if self.cursor.tag() == Tag::Semicolon {
        None
      } else {
        Some(self.parse_expr()?)
      };
      self.cursor.expect_tag(Tag::Semicolon)?;
      return Ok(Stmt::ReturnNext(expr));
    }
    if self.cursor.eat_word("query")? {
      if self.cursor.eat_word("execute")? {
        let sql = self.parse_expr()?;
        let using_li = self.parse_using_opt()?;
        self.cursor.expect_tag(Tag::Semicolon)?;
        return Ok(Stmt::ReturnQueryExecute { sql, using_li });
      }
      let stmt = self.collect_sql_until(&[])?;
      self.cursor.expect_tag(Tag::Semicolon)?;
      return Ok(Stmt::ReturnQuery(QueryAst { stmt, sql: None }));
    }
    if self.cursor.tag() == Tag::Semicolon {
      self.cursor.bump()?;
      return Ok(Stmt::Return(None));
    }
    let expr = self.parse_expr()?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Return(Some(expr)))
  }

  fn parse_raise(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("raise")?;
    if self.cursor.tag() == Tag::Semicolon {
      self.cursor.bump()?;
      return Ok(Stmt::Raise(RaiseAst {
        level: RaiseLevel::Exception,
        rethrow: true,
        sqlstate: None,
        format: None,
        arg_li: Vec::new(),
        option_li: Vec::new(),
      }));
    }
    let level = if self.cursor.eat_word("debug")? {
      RaiseLevel::Debug
    } else if self.cursor.eat_word("log")? {
      RaiseLevel::Log
    } else if self.cursor.eat_word("info")? {
      RaiseLevel::Info
    } else if self.cursor.eat_word("notice")? {
      RaiseLevel::Notice
    } else if self.cursor.eat_word("warning")? {
      RaiseLevel::Warning
    } else {
      let _ = self.cursor.eat_word("exception")?;
      RaiseLevel::Exception
    };
    let mut sqlstate = None;
    let mut format = None;
    if self.cursor.eat_word("sqlstate")? {
      let TokenKind::String { value, .. } = self.cursor.cur().kind.clone() else {
        return Err(self.cursor.syntax("expected a SQLSTATE string"));
      };
      sqlstate = Some(value.to_string());
      self.cursor.bump()?;
      if self.cursor.eat_word("using")? {
        // `RAISE SQLSTATE ... USING ...` has no format string.
        return Ok(Stmt::Raise(self.parse_raise_using(
          level,
          sqlstate,
          format,
          Vec::new(),
          true,
        )?));
      }
      self.cursor.expect_tag(Tag::Semicolon)?;
      return Ok(Stmt::Raise(RaiseAst {
        level,
        rethrow: false,
        sqlstate,
        format,
        arg_li: Vec::new(),
        option_li: Vec::new(),
      }));
    }
    if !self.cursor.is_word("using") && self.cursor.tag() != Tag::Semicolon {
      format = Some(self.parse_expr()?);
    }
    let mut arg_li = Vec::new();
    while self.cursor.eat_tag(Tag::Comma)? {
      arg_li.push(self.parse_expr()?);
    }
    let using = self.cursor.eat_word("using")?;
    Ok(Stmt::Raise(
      self.parse_raise_using(level, sqlstate, format, arg_li, using)?,
    ))
  }

  fn parse_raise_using(
    &mut self,
    level: RaiseLevel,
    sqlstate: Option<String>,
    format: Option<ExprAst>,
    arg_li: Vec<ExprAst>,
    using: bool,
  ) -> Result<RaiseAst> {
    let mut option_li = Vec::new();
    if using {
      loop {
        let option = self.parse_raise_option()?;
        self.cursor.expect_tag(Tag::Eq)?;
        let expr = self.parse_expr()?;
        option_li.push((option, expr));
        if !self.cursor.eat_tag(Tag::Comma)? {
          break;
        }
      }
    }
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(RaiseAst {
      level,
      rethrow: false,
      sqlstate,
      format,
      arg_li,
      option_li,
    })
  }

  fn parse_raise_option(&mut self) -> Result<RaiseOption> {
    let name = self.cursor.expect_ident()?.to_ascii_lowercase();
    Ok(match name.as_str() {
      "message" => RaiseOption::Message,
      "detail" => RaiseOption::Detail,
      "hint" => RaiseOption::Hint,
      "errcode" => RaiseOption::Errcode,
      "column" => RaiseOption::Column,
      "constraint" => RaiseOption::Constraint,
      "datatype" => RaiseOption::Datatype,
      "table" => RaiseOption::Table,
      "schema" => RaiseOption::Schema,
      _ => return Err(self.cursor.syntax("unknown RAISE USING option")),
    })
  }

  fn parse_execute(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("execute")?;
    let sql = self.parse_expr()?;
    let into = if self.cursor.eat_word("into")? {
      Some(self.parse_into_rest()?)
    } else {
      None
    };
    let using_li = self.parse_using_opt()?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Execute {
      sql,
      into,
      using_li,
    })
  }

  fn parse_using_opt(&mut self) -> Result<Vec<ExprAst>> {
    let mut using_li = Vec::new();
    if !self.cursor.eat_word("using")? {
      return Ok(using_li);
    }
    loop {
      using_li.push(self.parse_expr()?);
      if self.cursor.eat_word("as")? {
        let _ = self.cursor.expect_ident()?;
      }
      if !self.cursor.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(using_li)
  }

  fn parse_get_diag(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("get")?;
    let stacked = if self.cursor.eat_word("stacked")? {
      true
    } else {
      let _ = self.cursor.eat_word("current")?;
      false
    };
    self.cursor.expect_word("diagnostics")?;
    let mut assign_li = Vec::new();
    loop {
      let target = self.parse_target()?;
      self.cursor.expect_tag(Tag::Eq)?;
      let item = self.parse_diag_item()?;
      assign_li.push((target, item));
      if !self.cursor.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::GetDiag { stacked, assign_li })
  }

  fn parse_diag_item(&mut self) -> Result<DiagItem> {
    let name = self.cursor.expect_ident()?.to_ascii_uppercase();
    Ok(match name.as_str() {
      "RETURNED_SQLSTATE" => DiagItem::ReturnedSqlstate,
      "MESSAGE_TEXT" => DiagItem::MessageText,
      "PG_EXCEPTION_DETAIL" => DiagItem::ExceptionDetail,
      "PG_EXCEPTION_HINT" => DiagItem::ExceptionHint,
      "PG_EXCEPTION_CONTEXT" => DiagItem::ExceptionContext,
      "COLUMN_NAME" => DiagItem::ColumnName,
      "CONSTRAINT_NAME" => DiagItem::ConstraintName,
      "PG_DATATYPE_NAME" => DiagItem::DatatypeName,
      "TABLE_NAME" => DiagItem::TableName,
      "SCHEMA_NAME" => DiagItem::SchemaName,
      "ROW_COUNT" => DiagItem::RowCount,
      _ => return Err(self.cursor.syntax("unknown diagnostics item")),
    })
  }

  fn parse_perform(&mut self) -> Result<Stmt> {
    self.cursor.expect_word("perform")?;
    let mut stmt = self.collect_sql_until(&[])?;
    // `PERFORM expr` executes the expression as `SELECT expr`.
    stmt.piece_li.insert(0, SqlPiece::Raw("SELECT".to_owned()));
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Perform(QueryAst { stmt, sql: None }))
  }

  fn parse_txn(&mut self, commit: bool) -> Result<Stmt> {
    if commit {
      self.cursor.expect_word("commit")?;
    } else {
      self.cursor.expect_word("rollback")?;
    }
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(if commit { Stmt::Commit } else { Stmt::Rollback })
  }

  fn parse_assign_or_sql(&mut self) -> Result<Stmt> {
    if self.cursor.word().is_some_and(|word| {
      SQL_STARTER
        .iter()
        .any(|item| word.eq_ignore_ascii_case(item))
    }) {
      let stmt = self.collect_sql_until(&[])?;
      self.cursor.expect_tag(Tag::Semicolon)?;
      return Ok(Stmt::Sql(stmt));
    }
    let target = self.parse_target()?;
    if !self.cursor.eat_tag(Tag::ColonEquals)? && !self.cursor.eat_tag(Tag::Eq)? {
      return Err(self.cursor.syntax("expected := in assignment"));
    }
    let expr = self.parse_expr()?;
    self.cursor.expect_tag(Tag::Semicolon)?;
    Ok(Stmt::Assign { target, expr })
  }

  fn parse_target(&mut self) -> Result<Target> {
    let base = self.cursor.expect_ident()?;
    if self.cursor.eat_tag(Tag::Dot)? {
      let field = self.cursor.expect_ident()?;
      return Ok(Target::Field { base, field });
    }
    if self.cursor.eat_tag(Tag::LBracket)? {
      let index = self.parse_expr()?;
      self.cursor.expect_tag(Tag::RBracket)?;
      return Ok(Target::Index { base, index });
    }
    Ok(Target::Var(base))
  }

  fn parse_into_rest(&mut self) -> Result<IntoAst> {
    let strict = self.cursor.eat_word("strict")?;
    let mut target_li = Vec::new();
    loop {
      target_li.push(self.parse_target()?);
      if !self.cursor.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(IntoAst { target_li, strict })
  }

  // ------------------------------------------------------------------- SQL

  /// Collects tokens through the terminating semicolon (consumed) or up to a
  /// stop word (not consumed).
  fn collect_sql_until(&mut self, stop_word_li: &[&str]) -> Result<SqlAst> {
    let mut token_li: Vec<Token<'a>> = Vec::new();
    let mut depth = 0i32;
    while !self.cursor.eof() {
      let at_stop = depth == 0 && stop_word_li.iter().any(|word| self.cursor.is_word(word));
      if at_stop {
        break;
      }
      if depth == 0 && self.cursor.tag() == Tag::Semicolon {
        break;
      }
      match self.cursor.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        _ => {}
      }
      token_li.push(self.cursor.cur().clone());
      self.cursor.bump()?;
    }
    self.build_sql(token_li)
  }

  fn build_sql(&self, mut token_li: Vec<Token<'a>>) -> Result<SqlAst> {
    let into = self.extract_into(&mut token_li)?;
    let mut piece_li = Vec::with_capacity(token_li.len());
    let mut idx = 0usize;
    while idx < token_li.len() {
      let token = &token_li[idx];
      let text = token.span.slice(self.cursor.src()).to_owned();
      match &token.kind {
        TokenKind::Param(index) => {
          piece_li.push(SqlPiece::Var {
            text: format!("${index}"),
            name: format!("${index}"),
            field: None,
          });
          idx += 1;
          continue;
        }
        TokenKind::NamedParam(name) => {
          piece_li.push(SqlPiece::Var {
            text: format!(":{name}"),
            name: name.to_string(),
            field: None,
          });
          idx += 1;
          continue;
        }
        _ => {}
      }
      let candidate = matches!(
        &token.kind,
        TokenKind::Ident { .. } | TokenKind::Keyword { .. }
      ) && !idx.checked_sub(1).is_some_and(|prev| {
        token_word(&token_li[prev]).is_some_and(|word| {
          RELATION_POSITION
            .iter()
            .any(|item| word.eq_ignore_ascii_case(item))
        })
      });
      if !candidate {
        piece_li.push(SqlPiece::Raw(text));
        idx += 1;
        continue;
      }
      let Some(word) = token_word(token) else {
        piece_li.push(SqlPiece::Raw(text));
        idx += 1;
        continue;
      };
      let next_is_call = token_li
        .get(idx + 1)
        .is_some_and(|next| next.tag() == Tag::LParen);
      if next_is_call {
        piece_li.push(SqlPiece::Raw(text));
        idx += 1;
        continue;
      }
      if token_li
        .get(idx + 1)
        .is_some_and(|next| next.tag() == Tag::Dot)
        && let Some(field_token) = token_li.get(idx + 2)
        && let Some(field) = token_word(field_token)
      {
        let field_text = field_token.span.slice(self.cursor.src());
        piece_li.push(SqlPiece::Var {
          text: format!("{text}.{field_text}"),
          name: word.to_owned(),
          field: Some(field.to_owned()),
        });
        idx += 3;
        continue;
      }
      piece_li.push(SqlPiece::Var {
        text,
        name: word.to_owned(),
        field: None,
      });
      idx += 1;
    }
    Ok(SqlAst { piece_li, into })
  }

  /// Removes an `INTO target, ...` clause from a `SELECT` or `RETURNING`
  /// statement and returns its parsed targets.
  fn extract_into(&self, token_li: &mut Vec<Token<'a>>) -> Result<Option<IntoAst>> {
    let Some(first) = token_li.first().and_then(token_word) else {
      return Ok(None);
    };
    let is_select = matches!(
      first.to_ascii_lowercase().as_str(),
      "select" | "with" | "values"
    );
    if !is_select {
      let returning = token_li.iter().position(|token| {
        token_word(token).is_some_and(|word| word.eq_ignore_ascii_case("returning"))
      });
      let Some(returning) = returning else {
        return Ok(None);
      };
      if !token_li[returning..]
        .iter()
        .any(|token| token_word(token).is_some_and(|word| word.eq_ignore_ascii_case("into")))
      {
        return Ok(None);
      }
    }
    let search_start = if is_select {
      0
    } else {
      token_li
        .iter()
        .position(|token| {
          token_word(token).is_some_and(|word| word.eq_ignore_ascii_case("returning"))
        })
        .map_or(token_li.len(), |idx| idx + 1)
    };
    let mut depth = 0i32;
    let mut into_idx = None;
    for (idx, token) in token_li.iter().enumerate().skip(search_start) {
      match token.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        _ => {}
      }
      if depth == 0 && token_word(token).is_some_and(|word| word.eq_ignore_ascii_case("into")) {
        into_idx = Some(idx);
        break;
      }
    }
    let Some(into_idx) = into_idx else {
      return Ok(None);
    };
    let mut start = into_idx + 1;
    let strict = token_li
      .get(start)
      .and_then(token_word)
      .is_some_and(|word| word.eq_ignore_ascii_case("strict"));
    if strict {
      start += 1;
    }
    let mut end = start;
    while end < token_li.len() {
      let Some(word) = token_word(&token_li[end]) else {
        end += 1;
        continue;
      };
      let boundary = if is_select {
        SELECT_BOUNDARY
          .iter()
          .any(|item| word.eq_ignore_ascii_case(item))
      } else {
        false
      };
      if boundary {
        break;
      }
      end += 1;
    }
    let target_li = self.parse_target_slice(&token_li[start..end])?;
    token_li.remove(into_idx);
    let remove_cnt = end.saturating_sub(into_idx + 1);
    for _ in 0..remove_cnt {
      if into_idx < token_li.len() {
        token_li.remove(into_idx);
      }
    }
    Ok(Some(IntoAst { target_li, strict }))
  }

  fn parse_target_slice(&self, token_li: &[Token<'a>]) -> Result<Vec<Target>> {
    if token_li.is_empty() {
      return Err(Error::Unsupported("INTO without a target"));
    }
    let start = token_li[0].span.start() as usize;
    let end = token_li[token_li.len() - 1].span.end() as usize;
    let src = &self.cursor.src()[start..end];
    let mut cursor = Cursor::new(src)?;
    let mut target_li = Vec::new();
    loop {
      target_li.push(parse_target_at(&mut cursor)?);
      if !cursor.eat_tag(Tag::Comma)? {
        break;
      }
    }
    if !cursor.eof() {
      return Err(cursor.syntax("unexpected token in INTO target list"));
    }
    Ok(target_li)
  }

  // ------------------------------------------------------------ expressions

  fn parse_expr(&mut self) -> Result<ExprAst> {
    self.guard(|parser| parser.parse_or())
  }

  fn parse_or(&mut self) -> Result<ExprAst> {
    let mut lhs = self.parse_and()?;
    while self.cursor.eat_word("or")? {
      let rhs = self.parse_and()?;
      let span = lhs.span.join(rhs.span);
      lhs = ExprAst {
        kind: ExprKind::Binary(BinOp::Or, Box::new(lhs), Box::new(rhs)),
        span,
      };
    }
    Ok(lhs)
  }

  fn parse_and(&mut self) -> Result<ExprAst> {
    let mut lhs = self.parse_not()?;
    while self.cursor.eat_word("and")? {
      let rhs = self.parse_not()?;
      let span = lhs.span.join(rhs.span);
      lhs = ExprAst {
        kind: ExprKind::Binary(BinOp::And, Box::new(lhs), Box::new(rhs)),
        span,
      };
    }
    Ok(lhs)
  }

  fn parse_not(&mut self) -> Result<ExprAst> {
    if self.cursor.eat_word("not")? {
      let start = self.cursor.span();
      let expr = self.guard(|parser| parser.parse_not())?;
      return Ok(ExprAst {
        kind: ExprKind::Unary(UnOp::Not, Box::new(expr)),
        span: start.join(self.cursor.span()),
      });
    }
    self.parse_comparison()
  }

  fn parse_comparison(&mut self) -> Result<ExprAst> {
    let mut lhs = self.parse_additive()?;
    loop {
      if self.cursor.eat_word("is")? {
        let negated = self.cursor.eat_word("not")?;
        if self.cursor.eat_word("null")? {
          lhs = ExprAst {
            kind: ExprKind::IsNull(Box::new(lhs), negated),
            span: self.cursor.span(),
          };
        } else if self.cursor.eat_word("true")? {
          lhs = ExprAst {
            kind: ExprKind::IsTruth(Box::new(lhs), true, negated),
            span: self.cursor.span(),
          };
        } else if self.cursor.eat_word("false")? {
          lhs = ExprAst {
            kind: ExprKind::IsTruth(Box::new(lhs), false, negated),
            span: self.cursor.span(),
          };
        } else {
          return Err(self.cursor.syntax("expected NULL, TRUE or FALSE after IS"));
        }
        continue;
      }
      let negated_op = self.cursor.is_word("not")
        && self
          .cursor
          .peek_is_word_any(&["in", "between", "like", "ilike"]);
      if negated_op {
        self.cursor.bump()?;
      }
      if self.cursor.eat_word("in")? {
        self.cursor.expect_tag(Tag::LParen)?;
        let mut list = Vec::new();
        if self.cursor.tag() != Tag::RParen {
          loop {
            list.push(self.parse_expr()?);
            if !self.cursor.eat_tag(Tag::Comma)? {
              break;
            }
          }
        }
        self.cursor.expect_tag(Tag::RParen)?;
        lhs = ExprAst {
          kind: ExprKind::InList(Box::new(lhs), list, negated_op),
          span: self.cursor.span(),
        };
        continue;
      }
      if self.cursor.eat_word("between")? {
        let lo = self.parse_additive()?;
        self.cursor.expect_word("and")?;
        let hi = self.parse_additive()?;
        lhs = ExprAst {
          kind: ExprKind::Between(Box::new(lhs), Box::new(lo), Box::new(hi), negated_op),
          span: self.cursor.span(),
        };
        continue;
      }
      let case_insensitive = if self.cursor.eat_word("like")? {
        false
      } else if self.cursor.eat_word("ilike")? {
        true
      } else {
        if negated_op {
          return Err(self.cursor.syntax("expected IN, BETWEEN or LIKE after NOT"));
        }
        let Some(op) = self.comparison_op() else {
          break;
        };
        self.cursor.bump()?;
        let rhs = self.parse_additive()?;
        let span = lhs.span.join(rhs.span);
        lhs = ExprAst {
          kind: ExprKind::Binary(op, Box::new(lhs), Box::new(rhs)),
          span,
        };
        continue;
      };
      let pattern = self.parse_additive()?;
      lhs = ExprAst {
        kind: ExprKind::Like {
          expr: Box::new(lhs),
          pattern: Box::new(pattern),
          negated: negated_op,
          case_insensitive,
        },
        span: self.cursor.span(),
      };
    }
    Ok(lhs)
  }

  fn comparison_op(&self) -> Option<BinOp> {
    Some(match self.cursor.tag() {
      Tag::Eq => BinOp::Eq,
      Tag::NotEquals => BinOp::Ne,
      Tag::Lt => BinOp::Lt,
      Tag::LessEquals => BinOp::Le,
      Tag::Gt => BinOp::Gt,
      Tag::GreaterEquals => BinOp::Ge,
      _ => return None,
    })
  }

  fn parse_additive(&mut self) -> Result<ExprAst> {
    let mut lhs = self.parse_multiplicative()?;
    loop {
      let op = match self.cursor.tag() {
        Tag::Plus => BinOp::Add,
        Tag::Minus => BinOp::Sub,
        Tag::Operator if self.cursor.operator() == Some("||") => BinOp::Concat,
        _ => break,
      };
      self.cursor.bump()?;
      let rhs = self.parse_multiplicative()?;
      let span = lhs.span.join(rhs.span);
      lhs = ExprAst {
        kind: ExprKind::Binary(op, Box::new(lhs), Box::new(rhs)),
        span,
      };
    }
    Ok(lhs)
  }

  fn parse_multiplicative(&mut self) -> Result<ExprAst> {
    let mut lhs = self.parse_unary()?;
    loop {
      let op = match self.cursor.tag() {
        Tag::Star => BinOp::Mul,
        Tag::Slash => BinOp::Div,
        Tag::Percent => BinOp::Rem,
        _ => break,
      };
      self.cursor.bump()?;
      let rhs = self.parse_unary()?;
      let span = lhs.span.join(rhs.span);
      lhs = ExprAst {
        kind: ExprKind::Binary(op, Box::new(lhs), Box::new(rhs)),
        span,
      };
    }
    Ok(lhs)
  }

  fn parse_unary(&mut self) -> Result<ExprAst> {
    let op = match self.cursor.tag() {
      Tag::Plus => Some(UnOp::Plus),
      Tag::Minus => Some(UnOp::Neg),
      _ => None,
    };
    if let Some(op) = op {
      let start = self.cursor.span();
      self.cursor.bump()?;
      let expr = self.guard(|parser| parser.parse_unary())?;
      return Ok(ExprAst {
        kind: ExprKind::Unary(op, Box::new(expr)),
        span: start.join(self.cursor.span()),
      });
    }
    self.parse_power()
  }

  fn parse_power(&mut self) -> Result<ExprAst> {
    let lhs = self.parse_postfix()?;
    if self.cursor.eat_tag(Tag::Caret)? {
      let rhs = self.parse_unary()?;
      let span = lhs.span.join(rhs.span);
      return Ok(ExprAst {
        kind: ExprKind::Binary(BinOp::Pow, Box::new(lhs), Box::new(rhs)),
        span,
      });
    }
    Ok(lhs)
  }

  fn parse_postfix(&mut self) -> Result<ExprAst> {
    let mut expr = self.parse_primary()?;
    loop {
      if self.cursor.eat_tag(Tag::LBracket)? {
        let index = self.parse_expr()?;
        self.cursor.expect_tag(Tag::RBracket)?;
        expr = ExprAst {
          kind: ExprKind::Index(Box::new(expr), Box::new(index)),
          span: self.cursor.span(),
        };
        continue;
      }
      if self.cursor.eat_tag(Tag::Dot)? {
        let field = self.cursor.expect_ident()?;
        expr = ExprAst {
          kind: ExprKind::Field(Box::new(expr), field),
          span: self.cursor.span(),
        };
        continue;
      }
      if self.cursor.eat_tag(Tag::Typecast)? {
        let type_name = self.collect_cast_type()?;
        if type_name.is_empty() {
          return Err(self.cursor.syntax("expected a type after ::"));
        }
        expr = ExprAst {
          kind: ExprKind::Cast(Box::new(expr), type_name),
          span: self.cursor.span(),
        };
        continue;
      }
      break;
    }
    Ok(expr)
  }

  /// Collects exactly the PostgreSQL type syntax after `::`.
  ///
  /// Only a schema-qualified base name, the recognised multi-word types,
  /// one typmod and array suffixes are consumed; any other keyword or
  /// identifier marks the end of the type and the start of the next
  /// expression or statement token.
  fn collect_cast_type(&mut self) -> Result<String> {
    let start = self.cursor.span().start();
    if !matches!(self.cursor.tag(), Tag::Ident | Tag::Keyword) {
      return Ok(String::new());
    }
    let mut end = self.cursor.span().end();
    let mut base = self.cursor.word().unwrap_or_default().to_ascii_lowercase();
    self.cursor.bump()?;
    // `schema.type` or `catalog.schema.type`.
    while self.cursor.tag() == Tag::Dot
      && matches!(self.cursor.peek_tag(), Tag::Ident | Tag::Keyword)
    {
      self.cursor.bump()?;
      end = self.cursor.span().end();
      base = self.cursor.word().unwrap_or_default().to_ascii_lowercase();
      self.cursor.bump()?;
    }
    match base.as_str() {
      "double" if self.cursor.is_word("precision") => {
        end = self.cursor.span().end();
        self.cursor.bump()?;
      }
      "character" | "char" | "nchar" | "bit" if self.cursor.is_word("varying") => {
        end = self.cursor.span().end();
        self.cursor.bump()?;
      }
      "national" => {
        if self.cursor.is_word("character") || self.cursor.is_word("char") {
          end = self.cursor.span().end();
          self.cursor.bump()?;
          if self.cursor.is_word("varying") {
            end = self.cursor.span().end();
            self.cursor.bump()?;
          }
        }
      }
      "time" | "timestamp" => {
        end = self.consume_typmod(end)?;
        if self.cursor.is_word("with") || self.cursor.is_word("without") {
          end = self.cursor.span().end();
          self.cursor.bump()?;
          if self.cursor.is_word("time") {
            end = self.cursor.span().end();
            self.cursor.bump()?;
          }
          if self.cursor.is_word("zone") {
            end = self.cursor.span().end();
            self.cursor.bump()?;
          }
        }
      }
      "interval" => {
        while matches!(
          self.cursor.word(),
          Some("year" | "month" | "day" | "hour" | "minute" | "second" | "to")
        ) {
          end = self.cursor.span().end();
          self.cursor.bump()?;
        }
      }
      _ => {}
    }
    // A typmod `(p)` or `(p, s)` may follow any base type.
    end = self.consume_typmod(end)?;
    // One or more array suffixes: `[]` or `[n]`.
    while self.cursor.tag() == Tag::LBracket {
      end = self.cursor.span().end();
      self.cursor.bump()?;
      while !matches!(self.cursor.tag(), Tag::RBracket | Tag::Eof | Tag::Semicolon) {
        end = self.cursor.span().end();
        self.cursor.bump()?;
      }
      if self.cursor.tag() == Tag::RBracket {
        end = self.cursor.span().end();
        self.cursor.bump()?;
      }
    }
    Ok(self.cursor.src()[start as usize..end as usize].to_owned())
  }

  /// Consumes one balanced parenthesised typmod, returning the new end offset.
  fn consume_typmod(&mut self, mut end: u32) -> Result<u32> {
    if self.cursor.tag() != Tag::LParen {
      return Ok(end);
    }
    let mut depth = 0i32;
    loop {
      match self.cursor.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        Tag::Eof | Tag::Semicolon => return Ok(end),
        _ => {}
      }
      end = self.cursor.span().end();
      self.cursor.bump()?;
      if depth == 0 {
        break;
      }
    }
    Ok(end)
  }

  fn parse_primary(&mut self) -> Result<ExprAst> {
    let span = self.cursor.span();
    match self.cursor.cur().kind.clone() {
      TokenKind::Number { text, kind } => {
        self.cursor.bump()?;
        Ok(ExprAst {
          kind: ExprKind::Const(parse_number(text, kind)?),
          span,
        })
      }
      TokenKind::String { value, .. } => {
        self.cursor.bump()?;
        Ok(ExprAst {
          kind: ExprKind::Const(OwnedDatum::Text(value.to_string().into())),
          span,
        })
      }
      TokenKind::Param(index) => {
        self.cursor.bump()?;
        Ok(ExprAst {
          kind: ExprKind::Arg(index),
          span,
        })
      }
      TokenKind::NamedParam(name) => {
        self.cursor.bump()?;
        Ok(ExprAst {
          kind: ExprKind::Var(name.to_string()),
          span,
        })
      }
      TokenKind::LParen => {
        self.cursor.bump()?;
        if self.subquery_ahead() {
          let query = self.collect_subquery()?;
          let end = self.cursor.span();
          self.cursor.expect_tag(Tag::RParen)?;
          return Ok(ExprAst {
            kind: ExprKind::Query(query),
            span: span.join(end),
          });
        }
        let expr = self.parse_expr()?;
        self.cursor.expect_tag(Tag::RParen)?;
        Ok(expr)
      }
      _ => {
        let Some(word) = self.cursor.word().map(str::to_owned) else {
          return Err(self.cursor.syntax("expected an expression"));
        };
        if !self.cursor.is_quoted() {
          if word.eq_ignore_ascii_case("null") {
            self.cursor.bump()?;
            return Ok(ExprAst {
              kind: ExprKind::Const(OwnedDatum::Null),
              span,
            });
          }
          if word.eq_ignore_ascii_case("true") || word.eq_ignore_ascii_case("false") {
            self.cursor.bump()?;
            return Ok(ExprAst {
              kind: ExprKind::Const(OwnedDatum::Bool(word.eq_ignore_ascii_case("true"))),
              span,
            });
          }
          if word.eq_ignore_ascii_case("case") {
            return self.parse_case_expr();
          }
        }
        self.cursor.bump()?;
        if self.cursor.eat_tag(Tag::LParen)? {
          let mut arg_li = Vec::new();
          if self.cursor.tag() != Tag::RParen {
            loop {
              arg_li.push(self.parse_expr()?);
              if !self.cursor.eat_tag(Tag::Comma)? {
                break;
              }
            }
          }
          self.cursor.expect_tag(Tag::RParen)?;
          return Ok(ExprAst {
            kind: ExprKind::Call(word, arg_li),
            span: span.join(self.cursor.span()),
          });
        }
        Ok(ExprAst {
          kind: ExprKind::Var(word),
          span,
        })
      }
    }
  }

  /// Whether the current token opens a parenthesized scalar subquery.
  fn subquery_ahead(&self) -> bool {
    !self.cursor.is_quoted()
      && self.cursor.word().is_some_and(|word| {
        ["select", "with", "values"]
          .iter()
          .any(|start| word.eq_ignore_ascii_case(start))
      })
  }

  /// Collects the tokens of one scalar subquery up to its closing `)`.
  fn collect_subquery(&mut self) -> Result<SqlAst> {
    let mut token_li: Vec<Token<'a>> = Vec::new();
    let mut depth = 0i32;
    while !self.cursor.eof() {
      match self.cursor.tag() {
        Tag::RParen if depth == 0 => break,
        Tag::RParen => depth -= 1,
        Tag::LParen => depth += 1,
        _ => {}
      }
      token_li.push(self.cursor.cur().clone());
      self.cursor.bump()?;
    }
    self.build_sql(token_li)
  }

  fn parse_case_expr(&mut self) -> Result<ExprAst> {
    let start = self.cursor.span();
    self.cursor.expect_word("case")?;
    let operand = if self.cursor.is_word("when") {
      None
    } else {
      Some(Box::new(self.parse_expr()?))
    };
    let mut when_li = Vec::new();
    while self.cursor.eat_word("when")? {
      let cond = self.parse_expr()?;
      self.cursor.expect_word("then")?;
      let result = self.parse_expr()?;
      when_li.push((cond, result));
    }
    let else_expr = if self.cursor.eat_word("else")? {
      Some(Box::new(self.parse_expr()?))
    } else {
      None
    };
    self.cursor.expect_word("end")?;
    Ok(ExprAst {
      kind: ExprKind::Case {
        operand,
        when_li,
        else_expr,
      },
      span: start.join(self.cursor.span()),
    })
  }

  // ------------------------------------------------------------------ types

  /// Collects a type name until a depth-zero terminator.
  fn collect_type(&mut self, stop_word_li: &[&str]) -> Result<String> {
    let start = self.cursor.span().start();
    let mut end = start;
    let mut depth = 0i32;
    loop {
      if self.cursor.eof() {
        break;
      }
      if depth == 0 {
        if stop_word_li.iter().any(|word| self.cursor.is_word(word)) {
          break;
        }
        match self.cursor.tag() {
          Tag::Semicolon | Tag::Comma | Tag::RParen | Tag::ColonEquals | Tag::Eq => break,
          _ => {}
        }
      }
      match self.cursor.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => {
          if depth == 0 {
            break;
          }
          depth -= 1;
        }
        _ => {}
      }
      end = self.cursor.span().end();
      self.cursor.bump()?;
    }
    Ok(
      self.cursor.src()[start as usize..end as usize]
        .trim()
        .to_owned(),
    )
  }
}

impl Cursor<'_> {
  /// Case-insensitive match against the first lookahead token.
  fn peek_is_word_any(&self, word_li: &[&str]) -> bool {
    self
      .peek_word()
      .is_some_and(|word| word_li.iter().any(|item| word.eq_ignore_ascii_case(item)))
  }
}

/// Parses a target from a standalone cursor.
fn parse_target_at(cursor: &mut Cursor<'_>) -> Result<Target> {
  let base = cursor.expect_ident()?;
  if cursor.eat_tag(Tag::Dot)? {
    let field = cursor.expect_ident()?;
    return Ok(Target::Field { base, field });
  }
  if cursor.eat_tag(Tag::LBracket)? {
    let start = cursor.span().start();
    let mut depth = 0i32;
    while !cursor.eof() {
      match cursor.tag() {
        Tag::LBracket => depth += 1,
        Tag::RBracket => {
          if depth == 0 {
            break;
          }
          depth -= 1;
        }
        _ => {}
      }
      cursor.bump()?;
    }
    let end = cursor.span().start();
    let src = cursor.src();
    // The subscript grammar is a single scalar expression.
    let text = src[start as usize..end as usize].trim();
    let index = if text.is_empty() {
      ExprAst {
        kind: ExprKind::Const(OwnedDatum::Null),
        span: Span::default(),
      }
    } else {
      parse_expr_text(src, start, end)?
    };
    cursor.expect_tag(Tag::RBracket)?;
    return Ok(Target::Index { base, index });
  }
  Ok(Target::Var(base))
}

/// Parses an expression from a byte range of `src`.
fn parse_expr_text(src: &str, start: u32, end: u32) -> Result<ExprAst> {
  let text = &src[start as usize..end as usize];
  let mut parser = Parser::new(text)?;
  parser.parse_expr()
}

/// Extracts the identifier text of a token.
fn token_word<'t>(token: &'t Token<'_>) -> Option<&'t str> {
  match &token.kind {
    TokenKind::Ident { name, .. } => Some(name.as_str()),
    TokenKind::Keyword { text, .. } => Some(text),
    _ => None,
  }
}

/// Builds a constant from a numeric literal.
fn parse_number(text: &str, kind: NumKind) -> Result<OwnedDatum> {
  let clean: String = text.chars().filter(|ch| *ch != '_').collect();
  match kind {
    NumKind::Int => {
      let value = clean
        .parse::<i64>()
        .map_err(|_| Error::raise("22003", "bigint out of range"))?;
      if let Ok(value) = i32::try_from(value) {
        Ok(OwnedDatum::Int4(value))
      } else {
        Ok(OwnedDatum::Int8(value))
      }
    }
    NumKind::Hex | NumKind::Oct | NumKind::Bin => {
      let (radix, digits) = match &clean[..2] {
        "0x" | "0X" => (16, &clean[2..]),
        "0o" | "0O" => (8, &clean[2..]),
        _ => (2, &clean[2..]),
      };
      let value = i64::from_str_radix(digits, radix)
        .map_err(|_| Error::raise("22003", "bigint out of range"))?;
      Ok(OwnedDatum::Int8(value))
    }
    NumKind::Float => {
      let value = clean
        .parse::<f64>()
        .map_err(|_| Error::raise("22P02", "invalid input syntax for type numeric"))?;
      Ok(OwnedDatum::Float8(value))
    }
  }
}

/// Whether a word names a built-in type, used to tell `arg int` from `int`.
fn is_type_word(word: &str) -> bool {
  matches!(
    word.to_ascii_lowercase().as_str(),
    "int"
      | "int2"
      | "int4"
      | "int8"
      | "integer"
      | "smallint"
      | "bigint"
      | "serial"
      | "bigserial"
      | "text"
      | "varchar"
      | "char"
      | "character"
      | "boolean"
      | "bool"
      | "numeric"
      | "decimal"
      | "real"
      | "float"
      | "float4"
      | "float8"
      | "double"
      | "date"
      | "time"
      | "timestamp"
      | "timestamptz"
      | "interval"
      | "uuid"
      | "json"
      | "jsonb"
      | "bytea"
      | "inet"
      | "cidr"
      | "oid"
      | "record"
      | "vector"
      | "void"
      | "anyelement"
      | "anyarray"
      | "anycompatible"
      | "anycompatiblearray"
  )
}

/// An empty embedded statement.
fn empty_sql() -> SqlAst {
  SqlAst {
    piece_li: Vec::new(),
    into: None,
  }
}
