//! Recursive-descent PL/SQL compiler.
//!
//! The compiler parses a bounded token stream and lowers each construct onto
//! the shared `anydb_sql_vm` statement model while parsing. Lexical scopes,
//! loop control and exception dispatch stay in the shared VM; this module owns
//! only Oracle grammar, name resolution and the host-expression escape hatch.

mod assign;
mod cursor;
mod decl;
mod expr;
mod package;
mod sql;
mod sqlstmt;
mod stmt;

use std::collections::{BTreeMap, BTreeSet};

use anydb_base::OwnedDatum;
use anydb_sql_vm::{DeclareStmt, RoutineBlock, RoutineExpr, SqlState, VarKind};

use crate::{
  Error, Result,
  compile::{CompiledBlock, CompiledRoutine, PackageProgram, Program, RoutineKind},
  lex::{Token, TokenKind, decode_quoted, tokenize},
  package::{PackageBody, PackageSpec},
};

/// Default maximum recursion budget for nested blocks and expressions.
pub const MAX_PARSE_DEPTH: u16 = 100;

/// Maximum lowered statement and expression node count.
pub(crate) const MAX_NODE_CNT: u32 = 1 << 16;

/// Prefix reserved for compiler-generated names.
pub(crate) const HIDDEN: char = '\u{1}';

/// One lexical binding visible to the compiler.
pub(crate) enum Bind {
  /// Variable, parameter or package member.
  Var(VarInfo),
  /// Declared cursor.
  Cursor(CursorDef),
  /// Exception name mapped to its SQLSTATE.
  Exception(SqlState),
}

/// Compile-time shape of one variable.
#[derive(Debug, Clone)]
pub(crate) struct VarInfo {
  /// Name bound in the VM scope.
  pub(crate) vm_name: String,
  /// Whether a record's field list is known at compile time.
  pub(crate) record_known: bool,
  /// Whether indexing and `COUNT` are host-evaluated collection operations.
  pub(crate) collection: bool,
}

/// Compile-time shape of one user-defined type.
#[derive(Debug, Clone)]
pub(crate) struct TypeShape {
  /// Storage shape of a variable declared with this type.
  pub(crate) kind: VarKind,
  /// Whether a record field list is known.
  pub(crate) record_known: bool,
  /// Whether the value is a host-evaluated collection.
  pub(crate) collection: bool,
}

/// One declared cursor.
#[derive(Debug, Clone)]
pub(crate) struct CursorDef {
  /// Folded cursor name.
  pub(crate) name: String,
  /// Rendered query text with `$n` placeholders.
  pub(crate) sql: String,
  /// Bound query arguments evaluated when the cursor opens.
  pub(crate) arg_li: Vec<RoutineExpr>,
  /// Derived result column names.
  pub(crate) col_name_li: Vec<String>,
}

/// One recursive-descent PL/SQL compiler.
pub(crate) struct Compiler<'a> {
  pub(crate) src: &'a str,
  pub(crate) tok_li: Vec<Token<'a>>,
  pub(crate) pos: usize,
  pub(crate) depth: u16,
  pub(crate) max_depth: u16,
  pub(crate) node_cnt: u32,
  pub(crate) scope_li: Vec<BTreeMap<String, Bind>>,
  pub(crate) temp_cnt: u32,
  pub(crate) autonomous: bool,
  pub(crate) package_name: Option<String>,
  pub(crate) package_public_li: BTreeSet<String>,
  pub(crate) type_li: BTreeMap<String, TypeShape>,
}

impl<'a> Compiler<'a> {
  /// Tokenizes `src` and creates one empty compiler.
  pub(crate) fn new(src: &'a str) -> Result<Self> {
    Ok(Self {
      src,
      tok_li: tokenize(src)?,
      pos: 0,
      depth: 0,
      max_depth: MAX_PARSE_DEPTH,
      node_cnt: 0,
      scope_li: Vec::new(),
      temp_cnt: 0,
      autonomous: false,
      package_name: None,
      package_public_li: BTreeSet::new(),
      type_li: BTreeMap::new(),
    })
  }

  // ---- token cursor -----------------------------------------------------

  #[inline]
  pub(crate) fn cur(&self) -> Token<'a> {
    self
      .tok_li
      .get(self.pos)
      .copied()
      .unwrap_or_else(|| self.eof_token())
  }

  #[inline]
  pub(crate) fn peek(&self, ahead: usize) -> Token<'a> {
    self
      .tok_li
      .get(self.pos.saturating_add(ahead))
      .copied()
      .unwrap_or_else(|| self.eof_token())
  }

  fn eof_token(&self) -> Token<'a> {
    let end = self.src.len();
    Token {
      kind: TokenKind::Eof,
      text: "",
      pos: end,
      end,
    }
  }

  #[inline]
  pub(crate) fn eof(&self) -> bool {
    self.cur().kind == TokenKind::Eof
  }

  #[inline]
  pub(crate) fn bump(&mut self) -> Token<'a> {
    let token = self.cur();
    if token.kind != TokenKind::Eof {
      self.pos += 1;
    }
    token
  }

  pub(crate) fn at_word(&self, word: &str) -> bool {
    let token = self.cur();
    token.kind == TokenKind::Word && token.text.eq_ignore_ascii_case(word)
  }

  pub(crate) fn peek_word(&self, ahead: usize, word: &str) -> bool {
    let token = self.peek(ahead);
    token.kind == TokenKind::Word && token.text.eq_ignore_ascii_case(word)
  }

  pub(crate) fn at_any_word(&self, word_li: &[&str]) -> bool {
    word_li.iter().any(|word| self.at_word(word))
  }

  pub(crate) fn at_symbol(&self, symbol: &str) -> bool {
    let token = self.cur();
    token.kind == TokenKind::Symbol && token.text == symbol
  }

  pub(crate) fn eat_word(&mut self, word: &str) -> bool {
    if self.at_word(word) {
      self.bump();
      true
    } else {
      false
    }
  }

  pub(crate) fn eat_symbol(&mut self, symbol: &str) -> bool {
    if self.at_symbol(symbol) {
      self.bump();
      true
    } else {
      false
    }
  }

  pub(crate) fn expect_word(&mut self, word: &str) -> Result<()> {
    if self.eat_word(word) {
      Ok(())
    } else {
      Err(self.syntax(&format!("expected `{word}`")))
    }
  }

  pub(crate) fn expect_symbol(&mut self, symbol: &str) -> Result<()> {
    if self.eat_symbol(symbol) {
      Ok(())
    } else {
      Err(self.syntax(&format!("expected `{symbol}`")))
    }
  }

  /// Reads one identifier-like token and folds it for lookup.
  pub(crate) fn expect_name(&mut self) -> Result<String> {
    let token = self.cur();
    match token.kind {
      TokenKind::Word => {
        self.bump();
        Ok(token.text.to_ascii_uppercase())
      }
      TokenKind::Quoted => {
        self.bump();
        Ok(decode_quoted(token.text))
      }
      _ => Err(self.syntax("expected an identifier")),
    }
  }

  /// Reads one identifier-like token without consuming it.
  pub(crate) fn peek_name(&self) -> Option<String> {
    let token = self.cur();
    match token.kind {
      TokenKind::Word => Some(token.text.to_ascii_uppercase()),
      TokenKind::Quoted => Some(decode_quoted(token.text)),
      _ => None,
    }
  }

  pub(crate) fn raw(&self, token: Token<'a>) -> &'a str {
    self.src.get(token.pos..token.end).unwrap_or(token.text)
  }

  pub(crate) fn syntax(&self, message: &str) -> Error {
    Error::Parse {
      offset: self.cur().pos,
      message: message.to_owned(),
    }
  }

  pub(crate) fn expect_eof(&mut self) -> Result<()> {
    self.eat_symbol("/");
    if self.eof() {
      Ok(())
    } else {
      Err(self.syntax("unexpected trailing input"))
    }
  }

  // ---- bounds -----------------------------------------------------------

  pub(crate) fn enter(&mut self) -> Result<()> {
    self.depth = self.depth.saturating_add(1);
    if self.depth > self.max_depth {
      return Err(Error::DepthLimit);
    }
    Ok(())
  }

  pub(crate) fn leave(&mut self) {
    self.depth = self.depth.saturating_sub(1);
  }

  pub(crate) fn node(&mut self) -> Result<()> {
    self.node_cnt = self.node_cnt.saturating_add(1);
    if self.node_cnt > MAX_NODE_CNT {
      return Err(Error::Limit { kind: "node" });
    }
    Ok(())
  }

  /// Runs `body` under one recursion guard.
  pub(crate) fn guarded<T>(&mut self, body: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
    self.enter()?;
    let result = body(self);
    self.leave();
    result
  }

  // ---- lexical scopes ---------------------------------------------------

  pub(crate) fn push_scope(&mut self) {
    self.scope_li.push(BTreeMap::new());
  }

  pub(crate) fn pop_scope(&mut self) {
    self.scope_li.pop();
  }

  pub(crate) fn bind(&mut self, name: String, bind: Bind) -> Result<()> {
    let Some(scope) = self.scope_li.last_mut() else {
      return Err(Error::UndefinedName(name));
    };
    if scope.contains_key(&name) {
      return Err(Error::DuplicateName(name));
    }
    scope.insert(name, bind);
    Ok(())
  }

  /// Replaces a binding in the innermost scope that declares `name`.
  pub(crate) fn rebind(&mut self, name: &str, bind: Bind) -> bool {
    for scope in self.scope_li.iter_mut().rev() {
      if let Some(slot) = scope.get_mut(name) {
        *slot = bind;
        return true;
      }
    }
    false
  }

  pub(crate) fn lookup(&self, name: &str) -> Option<&Bind> {
    self.scope_li.iter().rev().find_map(|scope| scope.get(name))
  }

  /// Marks the variable bound as `vm_name` as a host-evaluated collection.
  pub(crate) fn mark_collection(&mut self, vm_name: &str) {
    for scope in self.scope_li.iter_mut().rev() {
      for bind in scope.values_mut() {
        if let Bind::Var(info) = bind
          && info.vm_name == vm_name
        {
          info.collection = true;
          return;
        }
      }
    }
  }

  pub(crate) fn lookup_var(&self, name: &str) -> Option<&VarInfo> {
    match self.lookup(name) {
      Some(Bind::Var(info)) => Some(info),
      Some(Bind::Cursor(_) | Bind::Exception(_)) | None => None,
    }
  }

  pub(crate) fn lookup_cursor(&self, name: &str) -> Option<&CursorDef> {
    match self.lookup(name) {
      Some(Bind::Cursor(def)) => Some(def),
      Some(Bind::Var(_) | Bind::Exception(_)) | None => None,
    }
  }

  pub(crate) fn fresh_temp(&mut self) -> String {
    self.temp_cnt = self.temp_cnt.saturating_add(1);
    format!("{HIDDEN}t:{}", self.temp_cnt)
  }

  // ---- top-level units --------------------------------------------------

  pub(crate) fn skip_create(&mut self) -> bool {
    if !self.eat_word("CREATE") {
      return false;
    }
    self.eat_word("OR");
    self.eat_word("REPLACE");
    self.eat_word("EDITIONABLE");
    self.eat_word("NONEDITIONABLE");
    true
  }

  fn compile_top_block(&mut self) -> Result<CompiledBlock> {
    let declare_section = self.eat_word("DECLARE");
    let block = self.compile_block_inner(true, declare_section)?;
    self.expect_eof()?;
    Ok(CompiledBlock {
      block,
      autonomous: self.autonomous,
    })
  }

  pub(crate) fn compile_anon(&mut self) -> Result<CompiledBlock> {
    if self.at_word("CREATE")
      || self.at_word("PACKAGE")
      || self.at_word("PROCEDURE")
      || self.at_word("FUNCTION")
    {
      return Err(self.syntax("expected an anonymous PL/SQL block"));
    }
    self.compile_top_block()
  }

  pub(crate) fn compile_routine(&mut self) -> Result<CompiledRoutine> {
    self.skip_create();
    let routine = self.parse_routine()?;
    self.expect_eof()?;
    Ok(routine)
  }

  /// Parses a routine header and body from the current token.
  pub(crate) fn parse_routine(&mut self) -> Result<CompiledRoutine> {
    let kind = if self.eat_word("PROCEDURE") {
      RoutineKind::Procedure
    } else if self.eat_word("FUNCTION") {
      RoutineKind::Function
    } else {
      return Err(self.syntax("expected PROCEDURE or FUNCTION"));
    };
    let name = self.expect_name()?;
    self.push_scope();
    let mut param_li = Vec::new();
    if self.eat_symbol("(") {
      param_li = self.parse_param_li()?;
    }
    let return_type = if kind.is_function() {
      self.expect_word("RETURN")?;
      Some(self.parse_type_text()?)
    } else {
      None
    };
    self.skip_routine_modifier();
    if !self.eat_word("IS") {
      self.expect_word("AS")?;
    }
    for param in &param_li {
      let info = VarInfo {
        vm_name: param.vm_name.clone(),
        record_known: false,
        collection: false,
      };
      self.bind(param.name.clone(), Bind::Var(info))?;
    }
    let block = self.compile_block_inner(true, true)?;
    self.pop_scope();
    Ok(CompiledRoutine {
      name,
      kind,
      param_li,
      block,
      autonomous: self.autonomous,
      return_type,
    })
  }

  pub(crate) fn compile_package(&mut self) -> Result<PackageProgram> {
    self.skip_create();
    self.expect_word("PACKAGE")?;
    if self.eat_word("BODY") {
      self.parse_package_body().map(PackageProgram::Body)
    } else {
      self.parse_package_spec().map(PackageProgram::Spec)
    }
  }

  /// Compiles one block with optional declarations.
  pub(crate) fn compile_block_inner(
    &mut self,
    top: bool,
    declare_section: bool,
  ) -> Result<RoutineBlock> {
    self.guarded(|this| {
      this.push_scope();
      let mut decl_li = Vec::new();
      if declare_section {
        this.parse_decl_li(&mut decl_li)?;
      }
      if top {
        this.push_rowcount_decl(&mut decl_li);
      }
      this.expect_word("BEGIN")?;
      let mut body_li = Vec::new();
      while !this.at_word("EXCEPTION") && !this.at_word("END") {
        if this.eof() {
          return Err(this.syntax("unexpected end of block"));
        }
        this.compile_stmt(&mut body_li, &mut decl_li)?;
      }
      let handler_li = if this.eat_word("EXCEPTION") {
        this.parse_handler_li()?
      } else {
        Vec::new()
      };
      this.expect_word("END")?;
      if matches!(this.cur().kind, TokenKind::Word | TokenKind::Quoted) {
        this.bump();
      }
      this.expect_symbol(";")?;
      this.pop_scope();
      Ok(RoutineBlock {
        label: None,
        decl_li,
        body_li,
        handler_li,
      })
    })
  }

  pub(crate) fn push_rowcount_decl(&mut self, decl_li: &mut Vec<DeclareStmt>) {
    decl_li.push(DeclareStmt {
      name: sql_rowcount_name().into(),
      kind: VarKind::Scalar,
      value: Some(RoutineExpr::Constant(OwnedDatum::Int8(0))),
      constant: false,
      not_null: false,
    });
  }

  pub(crate) fn compile_nested_block(&mut self) -> Result<RoutineBlock> {
    let declare_section = self.eat_word("DECLARE");
    self.compile_block_inner(false, declare_section)
  }

  // ---- helpers used across submodules ----------------------------------
}

/// Hidden variable holding `SQL%ROWCOUNT`.
pub(crate) fn sql_rowcount_name() -> String {
  format!("{HIDDEN}sql:rowcount")
}

/// Hidden cursor state variable name.
pub(crate) fn cursor_state_name(name: &str, part: &str) -> String {
  format!("{HIDDEN}c:{name}:{part}")
}

/// Hidden package variable name.
pub(crate) fn package_var_name(name: &str) -> String {
  format!("{HIDDEN}pkg:{name}")
}

/// Hidden routine parameter name.
pub(crate) fn param_var_name(name: &str) -> String {
  format!("{HIDDEN}p:{name}")
}

/// Compiles one PL/SQL unit, dispatching on its leading keyword.
pub(crate) fn compile_program(src: &str) -> Result<Program> {
  let mut compiler = Compiler::new(src)?;
  if compiler.at_word("PACKAGE") {
    return compiler.compile_package().map(Program::Package);
  }
  let created = compiler.skip_create();
  if compiler.at_word("PACKAGE") {
    return compiler.compile_package().map(Program::Package);
  }
  if compiler.at_word("PROCEDURE") || compiler.at_word("FUNCTION") {
    compiler.pos = 0;
    return compiler.compile_routine().map(Program::Routine);
  }
  if created {
    return Err(compiler.syntax("expected PACKAGE, PROCEDURE or FUNCTION"));
  }
  compiler.compile_anon().map(Program::Block)
}

/// Compiles one anonymous block.
pub(crate) fn compile_anon(src: &str) -> Result<CompiledBlock> {
  let mut compiler = Compiler::new(src)?;
  compiler.compile_anon()
}

/// Compiles one stored routine.
pub(crate) fn compile_routine_source(src: &str) -> Result<CompiledRoutine> {
  let mut compiler = Compiler::new(src)?;
  compiler.compile_routine()
}

/// Compiles one package specification or body.
pub(crate) fn compile_package_source(src: &str) -> Result<PackageProgram> {
  let mut compiler = Compiler::new(src)?;
  compiler.compile_package()
}

/// Compiles one package body seeded with `spec`'s public declarations.
pub(crate) fn compile_package_body_source(spec: &PackageSpec, src: &str) -> Result<PackageBody> {
  let mut compiler = Compiler::new(src)?;
  compiler.skip_create();
  compiler.expect_word("PACKAGE")?;
  compiler.expect_word("BODY")?;
  compiler.parse_package_body_with_spec(Some(spec))
}
