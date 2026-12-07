//! Compiles the PL/pgSQL syntax tree into indexed IR.
//!
//! Scope resolution, label targets and savepoint placement all happen here.
//! The interpreter then only follows jumps and indexes slots.
//!
//! [`compile_function`] is the frozen Stage 6A compilation entry. It is the only
//! path from a parsed [`FunctionAst`] to an executable artifact, so the shared
//! VM seal can replace the indexed IR with `anydb_sql_vm::{RoutineBlock,
//! RoutineStmt, RoutineExpr}` inside this module without changing any caller.
//! Every statement that reaches the shared VM keeps its handler conditions in
//! `HandlerAst::cond_li` order.

use anydb_base::OwnedDatum;

use crate::{
  ast::{
    AliasAst, BlockAst, CaseBranch, DeclAst, DiagItem, ExprAst, ExprKind, FunctionAst,
    FunctionKind, HandlerAst, IntoAst, ParamMode, QueryAst, RaiseAst, RaiseLevel, ReturnAst,
    SqlAst, SqlPiece, Stmt, Target,
  },
  error::{Error, Result, condition_sqlstate},
  ir::{
    CompiledFunction, ExprId, ExprNode, HandlerCond, Instr, OutCol, ParamDef, Place, RaiseInstr,
    RetKind, SlotDef, SlotId, SlotKind, SqlSpec,
  },
  value::{BinOp, UnOp},
};

/// One visible binding in the current block.
struct VarBind {
  name: String,
  slot: SlotId,
  kind: SlotKind,
}

/// One block scope.
#[derive(Default)]
struct Scope {
  bind_li: Vec<VarBind>,
}

/// Label target kind.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LabelKind {
  Loop,
  Block,
}

/// One compiled label awaiting backpatch.
struct Label {
  name: Option<String>,
  kind: LabelKind,
  frame_keep: u16,
  handler_keep: u16,
  exit_pc_li: Vec<u32>,
  cont_pc_li: Vec<u32>,
}

/// One declaration that needs block-entry code.
struct DeclInit<'d> {
  slot: SlotId,
  default: Option<&'d ExprAst>,
}

struct ForRangeSpec<'a> {
  label: Option<&'a str>,
  var: &'a str,
  reverse: bool,
  lo: &'a ExprAst,
  hi: &'a ExprAst,
  step: Option<&'a ExprAst>,
  body: &'a [Stmt],
}

/// Compiler state.
/// Hard cap on compiler recursion; matches the parser and evaluator.
const MAX_RECURSION_DEPTH: u16 = 256;

struct Compiler {
  slot_li: Vec<SlotDef>,
  scope_li: Vec<Scope>,
  instr_li: Vec<Instr>,
  expr_li: Vec<ExprNode>,
  sql_li: Vec<SqlSpec>,
  label_li: Vec<Label>,
  param_slot_li: Vec<SlotId>,
  cursor_cnt: u16,
  frame_depth: u16,
  handler_depth: u16,
  kind: FunctionKind,
  ret: RetKind,
  out_col_li: Vec<OutCol>,
  depth: u16,
}

/// Compiles one parsed function header and body.
///
/// This is the frozen lowering entry: callers pass the parsed AST and receive
/// the executable artifact, while the representation inside evolves toward the
/// shared `anydb_sql_vm` routine model.
pub fn compile_function(ast: &FunctionAst, source: &str) -> Result<CompiledFunction> {
  let ret = ret_kind(ast);
  let mut compiler = Compiler {
    slot_li: Vec::new(),
    scope_li: Vec::new(),
    instr_li: Vec::new(),
    expr_li: Vec::new(),
    sql_li: Vec::new(),
    label_li: Vec::new(),
    param_slot_li: Vec::new(),
    cursor_cnt: 0,
    frame_depth: 0,
    handler_depth: 0,
    kind: ast.kind,
    ret,
    out_col_li: Vec::new(),
    depth: 0,
  };
  compiler.scope_li.push(Scope::default());
  let last_param = ast.param_li.len().saturating_sub(1);
  for (idx, param) in ast.param_li.iter().enumerate() {
    if param.mode == ParamMode::Variadic && idx != last_param {
      return Err(Error::InvalidParam(
        "VARIADIC parameter must be last".to_owned(),
      ));
    }
  }
  let mut param_li = Vec::with_capacity(ast.param_li.len());
  for param in &ast.param_li {
    let kind = if param.mode == ParamMode::Variadic {
      SlotKind::Array
    } else if is_record_type(&param.type_name) {
      SlotKind::Record
    } else {
      SlotKind::Scalar
    };
    let slot = compiler.alloc_slot(param.name.clone(), kind, false, false)?;
    if param.mode.is_input() {
      compiler.param_slot_li.push(slot);
    }
    if let Some(name) = &param.name {
      compiler.bind(name, slot, kind)?;
    }
    if param.mode.is_output() {
      compiler.out_col_li.push(OutCol {
        name: param
          .name
          .clone()
          .unwrap_or_else(|| format!("column{}", compiler.out_col_li.len() + 1)),
        slot,
      });
    }
    param_li.push(ParamDef {
      name: param.name.clone(),
      mode: param.mode,
      type_name: param.type_name.clone(),
      slot,
      default: None,
    });
  }
  if let ReturnAst::Table(col_li) = &ast.ret {
    for col in col_li {
      let slot = compiler.alloc_slot(Some(col.name.clone()), SlotKind::Scalar, false, false)?;
      compiler.bind(&col.name, slot, SlotKind::Scalar)?;
      compiler.out_col_li.push(OutCol {
        name: col.name.clone(),
        slot,
      });
    }
  }
  for (idx, param) in ast.param_li.iter().enumerate() {
    if let Some(default) = &param.default {
      let expr = compiler.compile_expr(default)?;
      if let Some(def) = param_li.get_mut(idx) {
        def.default = Some(expr);
      }
    }
  }
  let (trigger_new_slot, trigger_old_slot) = if ret == RetKind::Trigger {
    let new_slot =
      compiler.alloc_slot(Some(String::from("new")), SlotKind::Record, false, false)?;
    compiler.bind("new", new_slot, SlotKind::Record)?;
    let old_slot =
      compiler.alloc_slot(Some(String::from("old")), SlotKind::Record, false, false)?;
    compiler.bind("old", old_slot, SlotKind::Record)?;
    (Some(new_slot), Some(old_slot))
  } else {
    (None, None)
  };
  compiler.compile_block(&ast.body)?;
  compiler.scope_li.pop();
  Ok(CompiledFunction {
    name: ast.name.clone(),
    kind: ast.kind,
    volatility: ast.volatility,
    strict: ast.strict,
    security_definer: ast.security_definer,
    set_guc: ast.set_guc,
    param_li,
    ret: compiler.ret,
    out_col_li: compiler.out_col_li,
    slot_li: compiler.slot_li,
    instr_li: compiler.instr_li,
    expr_li: compiler.expr_li,
    sql_li: compiler.sql_li,
    cursor_cnt: compiler.cursor_cnt,
    trigger_new_slot,
    trigger_old_slot,
    source: source.to_owned(),
    body_src: ast.body_src.clone(),
  })
}

impl Compiler {
  // ------------------------------------------------------------- primitives

  fn emit(&mut self, instr: Instr) -> u32 {
    let pc = self.instr_li.len() as u32;
    self.instr_li.push(instr);
    pc
  }

  fn push_expr(&mut self, node: ExprNode) -> ExprId {
    let id = self.expr_li.len() as u32;
    self.expr_li.push(node);
    id
  }

  fn patch(&mut self, pc: u32, target: u32) -> Result<()> {
    let idx = usize::try_from(pc).map_err(|_| Error::Internal("patch pc overflow"))?;
    match self.instr_li.get_mut(idx) {
      Some(Instr::Jump(slot)) => *slot = target,
      Some(Instr::JumpIf { target: slot, .. }) => *slot = target,
      Some(Instr::JumpFrame { target: slot, .. }) => *slot = target,
      Some(Instr::JumpFrameIf { target: slot, .. }) => *slot = target,
      Some(Instr::ForRangeCheck { target: slot, .. }) => *slot = target,
      Some(Instr::CursorNext { target: slot, .. }) => *slot = target,
      Some(Instr::HandlerMatch { target: slot, .. }) => *slot = target,
      Some(Instr::BlockEnter { handler, .. }) => *handler = Some(target),
      _ => return Err(Error::Internal("patch targets a non-jump instruction")),
    }
    Ok(())
  }

  fn jump(&mut self) -> u32 {
    self.emit(Instr::Jump(u32::MAX))
  }

  fn jump_if(&mut self, expr: ExprId, when_true: bool) -> u32 {
    self.emit(Instr::JumpIf {
      expr,
      target: u32::MAX,
      when_true,
    })
  }

  fn alloc_slot(
    &mut self,
    name: Option<String>,
    kind: SlotKind,
    constant: bool,
    not_null: bool,
  ) -> Result<SlotId> {
    let slot = u16::try_from(self.slot_li.len())
      .map_err(|_| Error::ProgramLimit("too many PL/pgSQL variables"))?;
    self.slot_li.push(SlotDef {
      name,
      kind,
      constant,
      not_null,
    });
    Ok(slot)
  }

  fn temp_slot(&mut self) -> Result<SlotId> {
    self.alloc_slot(None, SlotKind::Scalar, false, false)
  }

  fn alloc_cursor(&mut self) -> Result<u16> {
    let id = self.cursor_cnt;
    self.cursor_cnt = self
      .cursor_cnt
      .checked_add(1)
      .ok_or(Error::ProgramLimit("too many PL/pgSQL cursors"))?;
    Ok(id)
  }

  fn push_scope(&mut self) {
    self.scope_li.push(Scope::default());
  }

  fn pop_scope(&mut self) {
    self.scope_li.pop();
  }

  fn bind(&mut self, name: &str, slot: SlotId, kind: SlotKind) -> Result<()> {
    if let Some(scope) = self.scope_li.last_mut() {
      if scope
        .bind_li
        .iter()
        .any(|bind| bind.name.eq_ignore_ascii_case(name))
      {
        return Err(Error::DuplicateVar(name.to_owned()));
      }
      scope.bind_li.push(VarBind {
        name: name.to_owned(),
        slot,
        kind,
      });
    }
    Ok(())
  }

  fn lookup(&self, name: &str) -> Option<(SlotId, SlotKind)> {
    for scope in self.scope_li.iter().rev() {
      for bind in scope.bind_li.iter().rev() {
        if bind.name.eq_ignore_ascii_case(name) {
          return Some((bind.slot, bind.kind));
        }
      }
    }
    None
  }

  // ---------------------------------------------------------------- blocks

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

  fn compile_block(&mut self, block: &BlockAst) -> Result<()> {
    self.guard(|compiler| compiler.compile_block_inner(block))
  }

  fn compile_block_inner(&mut self, block: &BlockAst) -> Result<()> {
    self.push_scope();
    let mut decl_li = Vec::new();
    for decl in &block.decl_li {
      if let Some(init) = self.declare_decl(decl)? {
        decl_li.push(init);
      }
    }
    let cursor_base = self.cursor_cnt;
    let has_handler = !block.handler_li.is_empty();
    let outer_depth = self.frame_depth;
    let enter_pc = self.emit(Instr::BlockEnter {
      handler: None,
      savepoint: has_handler,
      cursor_base,
    });
    self.frame_depth = outer_depth.saturating_add(1);
    // Block entry resets every local slot, so loop re-entry starts fresh.
    for decl in decl_li {
      self.emit(Instr::SlotReset(decl.slot));
      if let Some(default) = decl.default {
        let expr = self.compile_expr(default)?;
        self.emit(Instr::Assign {
          target: Place::Slot(decl.slot),
          expr,
        });
      } else if self
        .slot_li
        .get(decl.slot as usize)
        .is_some_and(|def| def.not_null)
      {
        // Entering the block assigns the implicit NULL, which must be checked.
        let expr = self.push_expr(ExprNode::Const(OwnedDatum::Null));
        self.emit(Instr::Assign {
          target: Place::Slot(decl.slot),
          expr,
        });
      }
    }
    if let Some(label) = &block.label {
      self.label_li.push(Label {
        name: Some(label.clone()),
        kind: LabelKind::Block,
        frame_keep: outer_depth.saturating_add(1),
        handler_keep: self.handler_depth,
        exit_pc_li: Vec::new(),
        cont_pc_li: Vec::new(),
      });
    }
    for stmt in &block.stmt_li {
      self.compile_stmt(stmt)?;
    }
    let leave_pc = self.emit(Instr::BlockLeave);
    if block.label.is_some() {
      self.patch_label(leave_pc, leave_pc, false)?;
    }
    if has_handler {
      let jump_end = self.jump();
      let handler_pc = self.instr_li.len() as u32;
      self.patch(enter_pc, handler_pc)?;
      // The catching frame is popped before its handler runs.
      self.frame_depth = outer_depth;
      // Keep the block label visible so `EXIT block` works inside a handler.
      // The handler already popped the block frame, so it targets the end.
      if let Some(label) = &block.label {
        self.label_li.push(Label {
          name: Some(label.clone()),
          kind: LabelKind::Block,
          frame_keep: outer_depth,
          handler_keep: self.handler_depth,
          exit_pc_li: Vec::new(),
          cont_pc_li: Vec::new(),
        });
      }
      let mut end_jump_li = Vec::with_capacity(block.handler_li.len());
      for handler in &block.handler_li {
        self.compile_handler(handler)?;
        end_jump_li.push(self.jump());
      }
      self.emit(Instr::Raise(RaiseInstr {
        level: RaiseLevel::Exception,
        rethrow: true,
        sqlstate: None,
        format: None,
        arg_li: Vec::new(),
        option_li: Vec::new(),
      }));
      let end = self.instr_li.len() as u32;
      if block.label.is_some() {
        self.patch_label(end, end, false)?;
      }
      self.patch(jump_end, end)?;
      for pc in end_jump_li {
        self.patch(pc, end)?;
      }
    }
    self.frame_depth = outer_depth;
    self.pop_scope();
    Ok(())
  }

  fn declare_decl<'d>(&mut self, decl: &'d DeclAst) -> Result<Option<DeclInit<'d>>> {
    if let Some(alias) = &decl.alias {
      let (slot, kind) = match alias {
        AliasAst::Param(index) => {
          let slot = self.param_slot(*index)?;
          (slot, self.slot_kind(slot))
        }
        AliasAst::Var(name) => self
          .lookup(name)
          .ok_or_else(|| Error::UndefinedVar(name.clone()))?,
      };
      self.bind(&decl.name, slot, kind)?;
      return Ok(None);
    }
    if decl.constant && decl.default.is_none() {
      return Err(Error::raise(
        "42601",
        format!("variable \"{}\" must have an initial value", decl.name),
      ));
    }
    let kind = if is_record_type(&decl.type_name) {
      SlotKind::Record
    } else {
      SlotKind::Scalar
    };
    let slot = self.alloc_slot(Some(decl.name.clone()), kind, decl.constant, decl.not_null)?;
    self.bind(&decl.name, slot, kind)?;
    Ok(Some(DeclInit {
      slot,
      default: decl.default.as_ref(),
    }))
  }

  fn compile_handler(&mut self, handler: &HandlerAst) -> Result<()> {
    let cond_li = handler
      .cond_li
      .iter()
      .map(|name| handler_cond(name))
      .collect::<Result<Vec<_>>>()?;
    let match_pc = self.emit(Instr::HandlerMatch {
      cond_li,
      target: u32::MAX,
    });
    self.handler_depth = self.handler_depth.saturating_add(1);
    for stmt in &handler.body {
      self.compile_stmt(stmt)?;
    }
    self.handler_depth = self.handler_depth.saturating_sub(1);
    self.emit(Instr::HandlerLeave);
    let next = self.instr_li.len() as u32;
    self.patch(match_pc, next)?;
    Ok(())
  }

  fn slot_kind(&self, slot: SlotId) -> SlotKind {
    self
      .slot_li
      .get(slot as usize)
      .map_or(SlotKind::Scalar, |def| def.kind)
  }

  fn param_slot(&self, index: u32) -> Result<SlotId> {
    let idx = index
      .checked_sub(1)
      .ok_or_else(|| Error::InvalidParam("parameter index starts at 1".to_owned()))?;
    self
      .param_slot_li
      .get(idx as usize)
      .copied()
      .ok_or_else(|| Error::InvalidParam(format!("there is no parameter ${index}")))
  }

  // ------------------------------------------------------------- statements

  fn compile_stmt(&mut self, stmt: &Stmt) -> Result<()> {
    self.guard(|compiler| compiler.compile_stmt_inner(stmt))
  }

  fn compile_stmt_inner(&mut self, stmt: &Stmt) -> Result<()> {
    match stmt {
      Stmt::Assign { target, expr } => {
        let place = self.compile_place(target)?;
        let expr = self.compile_expr(expr)?;
        self.emit(Instr::Assign {
          target: place,
          expr,
        });
        Ok(())
      }
      Stmt::Block(block) => self.compile_block(block),
      Stmt::If { branch_li, else_li } => self.compile_if(branch_li, else_li),
      Stmt::Case {
        operand,
        when_li,
        else_li,
      } => self.compile_case(operand.as_ref(), when_li, else_li),
      Stmt::Loop { label, body } => self.compile_loop(label.as_deref(), body),
      Stmt::While { label, cond, body } => self.compile_while(label.as_deref(), cond, body),
      Stmt::ForRange {
        label,
        var,
        reverse,
        lo,
        hi,
        step,
        body,
      } => self.compile_for_range(ForRangeSpec {
        label: label.as_deref(),
        var,
        reverse: *reverse,
        lo,
        hi,
        step: step.as_ref(),
        body,
      }),
      Stmt::ForQuery {
        label,
        rec,
        query,
        using_li,
        body,
      } => self.compile_for_query(label.as_deref(), rec, query, using_li, body),
      Stmt::Exit { label, when } => self.compile_exit(label.as_deref(), when.as_ref()),
      Stmt::Continue { label, when } => self.compile_continue(label.as_deref(), when.as_ref()),
      Stmt::Return(expr) => self.compile_return(expr.as_ref()),
      Stmt::ReturnNext(expr) => self.compile_return_next(expr.as_ref()),
      Stmt::ReturnQuery(query) => self.compile_return_query(query),
      Stmt::ReturnQueryExecute { sql, using_li } => {
        self.ensure_set("RETURN QUERY EXECUTE")?;
        let sql = self.compile_expr(sql)?;
        let using_li = self.compile_expr_li(using_li)?;
        self.emit(Instr::ReturnQueryExecute { sql, using_li });
        Ok(())
      }
      Stmt::Raise(raise) => self.compile_raise(raise),
      Stmt::Execute {
        sql,
        into,
        using_li,
      } => {
        let sql = self.compile_expr(sql)?;
        let using_li = self.compile_expr_li(using_li)?;
        let (into, strict) = self.compile_into(into.as_ref())?;
        self.emit(Instr::ExecDynamic {
          sql,
          using_li,
          into,
          strict,
        });
        Ok(())
      }
      Stmt::GetDiag { stacked, assign_li } => {
        let mut compiled = Vec::with_capacity(assign_li.len());
        for (target, item) in assign_li {
          if *stacked {
            if *item == DiagItem::RowCount {
              return Err(Error::raise(
                "42601",
                "ROW_COUNT is not allowed in GET STACKED DIAGNOSTICS",
              ));
            }
          } else if *item != DiagItem::RowCount {
            return Err(Error::raise(
              "42601",
              "exception details are only available in GET STACKED DIAGNOSTICS",
            ));
          }
          compiled.push((self.compile_place(target)?, *item));
        }
        self.emit(Instr::GetDiag {
          stacked: *stacked,
          assign_li: compiled,
        });
        Ok(())
      }
      Stmt::Commit => {
        self.emit(Instr::Commit);
        Ok(())
      }
      Stmt::Rollback => {
        self.emit(Instr::Rollback);
        Ok(())
      }
      Stmt::Perform(query) => {
        let spec = self.compile_query_spec(query)?;
        self.emit(Instr::Perform { spec });
        Ok(())
      }
      Stmt::Sql(sql) => {
        let spec = self.compile_sql(sql)?;
        let (into, strict) = self.compile_into(sql.into.as_ref())?;
        self.emit(Instr::ExecSql { spec, into, strict });
        Ok(())
      }
      Stmt::Null => Ok(()),
    }
  }

  fn compile_if(&mut self, branch_li: &[(ExprAst, Vec<Stmt>)], else_li: &[Stmt]) -> Result<()> {
    let mut end_jump_li = Vec::new();
    for (cond, body) in branch_li {
      let cond = self.compile_expr(cond)?;
      let next = self.jump_if(cond, false);
      for stmt in body {
        self.compile_stmt(stmt)?;
      }
      end_jump_li.push(self.jump());
      let here = self.instr_li.len() as u32;
      self.patch(next, here)?;
    }
    for stmt in else_li {
      self.compile_stmt(stmt)?;
    }
    let end = self.instr_li.len() as u32;
    for pc in end_jump_li {
      self.patch(pc, end)?;
    }
    Ok(())
  }

  fn compile_case(
    &mut self,
    operand: Option<&ExprAst>,
    when_li: &[CaseBranch],
    else_li: &[Stmt],
  ) -> Result<()> {
    let operand_slot = if let Some(operand) = operand {
      let slot = self.temp_slot()?;
      let expr = self.compile_expr(operand)?;
      self.emit(Instr::Assign {
        target: Place::Slot(slot),
        expr,
      });
      Some(slot)
    } else {
      None
    };
    let mut end_jump_li = Vec::new();
    for (cond_li, body) in when_li {
      let mut cond_expr = None;
      for cond in cond_li {
        let rhs = self.compile_expr(cond)?;
        let node = if let Some(slot) = operand_slot {
          let lhs = self.push_expr(ExprNode::Slot(slot));
          self.push_expr(ExprNode::Binary(BinOp::Eq, lhs, rhs))
        } else {
          rhs
        };
        cond_expr = Some(match cond_expr {
          Some(previous) => self.push_expr(ExprNode::Binary(BinOp::Or, previous, node)),
          None => node,
        });
      }
      let Some(cond_expr) = cond_expr else {
        continue;
      };
      let next = self.jump_if(cond_expr, false);
      for stmt in body {
        self.compile_stmt(stmt)?;
      }
      end_jump_li.push(self.jump());
      let here = self.instr_li.len() as u32;
      self.patch(next, here)?;
    }
    if else_li.is_empty() {
      let format = self.push_expr(ExprNode::Const(OwnedDatum::Text(
        "case not found".to_owned().into(),
      )));
      self.emit(Instr::Raise(RaiseInstr {
        level: RaiseLevel::Exception,
        rethrow: false,
        sqlstate: Some("20000".to_owned()),
        format: Some(format),
        arg_li: Vec::new(),
        option_li: Vec::new(),
      }));
    } else {
      for stmt in else_li {
        self.compile_stmt(stmt)?;
      }
    }
    let end = self.instr_li.len() as u32;
    for pc in end_jump_li {
      self.patch(pc, end)?;
    }
    Ok(())
  }

  fn compile_loop(&mut self, label: Option<&str>, body: &[Stmt]) -> Result<()> {
    let start = self.instr_li.len() as u32;
    self.label_li.push(Label {
      name: label.map(str::to_owned),
      kind: LabelKind::Loop,
      frame_keep: self.frame_depth,
      handler_keep: self.handler_depth,
      exit_pc_li: Vec::new(),
      cont_pc_li: Vec::new(),
    });
    for stmt in body {
      self.compile_stmt(stmt)?;
    }
    let cont = self.instr_li.len() as u32;
    self.emit(Instr::Jump(start));
    let end = self.instr_li.len() as u32;
    self.patch_label(end, cont, true)
  }

  fn compile_while(&mut self, label: Option<&str>, cond: &ExprAst, body: &[Stmt]) -> Result<()> {
    let cond_pc = self.instr_li.len() as u32;
    let cond = self.compile_expr(cond)?;
    let exit_jump = self.jump_if(cond, false);
    self.label_li.push(Label {
      name: label.map(str::to_owned),
      kind: LabelKind::Loop,
      frame_keep: self.frame_depth,
      handler_keep: self.handler_depth,
      exit_pc_li: Vec::new(),
      cont_pc_li: Vec::new(),
    });
    for stmt in body {
      self.compile_stmt(stmt)?;
    }
    let cont = self.instr_li.len() as u32;
    self.emit(Instr::Jump(cond_pc));
    let end = self.instr_li.len() as u32;
    self.patch(exit_jump, end)?;
    self.patch_label(end, cont, true)
  }

  fn compile_for_range(&mut self, spec: ForRangeSpec<'_>) -> Result<()> {
    let ForRangeSpec {
      label,
      var,
      reverse,
      lo,
      hi,
      step,
      body,
    } = spec;
    self.push_scope();
    let slot = self.alloc_slot(Some(var.to_owned()), SlotKind::Scalar, false, false)?;
    self.bind(var, slot, SlotKind::Scalar)?;
    let lo = self.compile_expr(lo)?;
    let hi_expr = self.compile_expr(hi)?;
    let step_expr = if let Some(step) = step {
      self.compile_expr(step)?
    } else {
      self.push_expr(ExprNode::Const(OwnedDatum::Int4(1)))
    };
    let hi_slot = self.temp_slot()?;
    let step_slot = self.temp_slot()?;
    self.emit(Instr::Assign {
      target: Place::Slot(hi_slot),
      expr: hi_expr,
    });
    self.emit(Instr::Assign {
      target: Place::Slot(step_slot),
      expr: step_expr,
    });
    self.emit(Instr::ForRangeInit {
      slot,
      lo,
      hi: hi_slot,
      step: step_slot,
      reverse,
    });
    let cond_pc = self.instr_li.len() as u32;
    let check = self.emit(Instr::ForRangeCheck {
      slot,
      hi: hi_slot,
      step: step_slot,
      target: u32::MAX,
    });
    self.label_li.push(Label {
      name: label.map(str::to_owned),
      kind: LabelKind::Loop,
      frame_keep: self.frame_depth,
      handler_keep: self.handler_depth,
      exit_pc_li: Vec::new(),
      cont_pc_li: Vec::new(),
    });
    for stmt in body {
      self.compile_stmt(stmt)?;
    }
    let cont = self.instr_li.len() as u32;
    self.emit(Instr::ForRangeNext {
      slot,
      step: step_slot,
    });
    self.emit(Instr::Jump(cond_pc));
    let end = self.instr_li.len() as u32;
    self.patch(check, end)?;
    self.patch_label(end, cont, true)?;
    self.pop_scope();
    Ok(())
  }

  fn compile_for_query(
    &mut self,
    label: Option<&str>,
    rec: &str,
    query: &QueryAst,
    using_li: &[ExprAst],
    body: &[Stmt],
  ) -> Result<()> {
    self.push_scope();
    let rec_slot = self.alloc_slot(Some(rec.to_owned()), SlotKind::Record, false, false)?;
    self.bind(rec, rec_slot, SlotKind::Record)?;
    let cursor = self.alloc_cursor()?;
    match &query.sql {
      Some(sql) => {
        let sql = self.compile_expr(sql)?;
        let using_li = self.compile_expr_li(using_li)?;
        self.emit(Instr::CursorOpenExecute {
          id: cursor,
          rec: rec_slot,
          sql,
          using_li,
        });
      }
      None => {
        let spec = self.compile_sql(&query.stmt)?;
        self.emit(Instr::CursorOpen {
          id: cursor,
          rec: rec_slot,
          spec,
        });
      }
    }
    let next_pc = self.instr_li.len() as u32;
    let next = self.emit(Instr::CursorNext {
      id: cursor,
      rec: rec_slot,
      target: u32::MAX,
    });
    self.label_li.push(Label {
      name: label.map(str::to_owned),
      kind: LabelKind::Loop,
      frame_keep: self.frame_depth,
      handler_keep: self.handler_depth,
      exit_pc_li: Vec::new(),
      cont_pc_li: Vec::new(),
    });
    for stmt in body {
      self.compile_stmt(stmt)?;
    }
    self.emit(Instr::Jump(next_pc));
    let close_pc = self.instr_li.len() as u32;
    self.emit(Instr::CursorClose { id: cursor });
    self.patch(next, close_pc)?;
    self.patch_label(close_pc, next_pc, true)?;
    self.pop_scope();
    Ok(())
  }

  fn compile_exit(&mut self, label: Option<&str>, when: Option<&ExprAst>) -> Result<()> {
    let idx = self.find_label(label, false)?;
    let (frame_keep, handler_keep) = self
      .label_li
      .get(idx)
      .map_or((self.frame_depth, self.handler_depth), |ctx| {
        (ctx.frame_keep, ctx.handler_keep)
      });
    let pc = if let Some(when) = when {
      let expr = self.compile_expr(when)?;
      self.emit(Instr::JumpFrameIf {
        expr,
        target: u32::MAX,
        frame_keep,
        handler_keep,
        when_true: true,
      })
    } else {
      self.emit(Instr::JumpFrame {
        target: u32::MAX,
        frame_keep,
        handler_keep,
      })
    };
    if let Some(ctx) = self.label_li.get_mut(idx) {
      ctx.exit_pc_li.push(pc);
    }
    Ok(())
  }

  fn compile_continue(&mut self, label: Option<&str>, when: Option<&ExprAst>) -> Result<()> {
    let idx = self.find_label(label, true)?;
    let (frame_keep, handler_keep) = self
      .label_li
      .get(idx)
      .map_or((self.frame_depth, self.handler_depth), |ctx| {
        (ctx.frame_keep, ctx.handler_keep)
      });
    let pc = if let Some(when) = when {
      let expr = self.compile_expr(when)?;
      self.emit(Instr::JumpFrameIf {
        expr,
        target: u32::MAX,
        frame_keep,
        handler_keep,
        when_true: true,
      })
    } else {
      self.emit(Instr::JumpFrame {
        target: u32::MAX,
        frame_keep,
        handler_keep,
      })
    };
    if let Some(ctx) = self.label_li.get_mut(idx) {
      ctx.cont_pc_li.push(pc);
    }
    Ok(())
  }

  fn find_label(&self, name: Option<&str>, continue_: bool) -> Result<usize> {
    if let Some(name) = name {
      for (idx, label) in self.label_li.iter().enumerate().rev() {
        if label.name.as_deref().is_some_and(|item| item == name) {
          if continue_ && label.kind != LabelKind::Loop {
            return Err(Error::UndefinedLabel(name.to_owned()));
          }
          return Ok(idx);
        }
      }
      return Err(Error::UndefinedLabel(name.to_owned()));
    }
    for (idx, label) in self.label_li.iter().enumerate().rev() {
      if label.kind == LabelKind::Loop {
        return Ok(idx);
      }
    }
    Err(Error::UndefinedLabel("loop".to_owned()))
  }

  fn patch_label(&mut self, exit: u32, cont: u32, is_loop: bool) -> Result<()> {
    let Some(label) = self.label_li.pop() else {
      return Err(Error::Internal("EXIT/CONTINUE without an open label"));
    };
    for pc in label.exit_pc_li {
      self.patch(pc, exit)?;
    }
    if is_loop {
      for pc in label.cont_pc_li {
        self.patch(pc, cont)?;
      }
    }
    Ok(())
  }

  fn compile_return(&mut self, expr: Option<&ExprAst>) -> Result<()> {
    if let Some(expr) = expr {
      if (self.kind, self.ret) == (FunctionKind::Function, RetKind::Trigger) {
        match &expr.kind {
          ExprKind::Const(OwnedDatum::Null) => {
            self.emit(Instr::ReturnRecord { slot: None });
            return Ok(());
          }
          ExprKind::Var(name) => {
            if let Some((slot, SlotKind::Record)) = self.lookup(name) {
              self.emit(Instr::ReturnRecord { slot: Some(slot) });
              return Ok(());
            }
          }
          _ => {}
        }
        return Err(Error::raise(
          "42804",
          "RETURN must specify a record or NULL in a trigger function",
        ));
      }
      match (self.kind, self.ret) {
        (FunctionKind::Function, RetKind::Scalar) => {}
        _ => {
          return Err(Error::raise(
            "42804",
            "RETURN cannot have a parameter in this function",
          ));
        }
      }
      let expr = self.compile_expr(expr)?;
      self.emit(Instr::ReturnValue { expr: Some(expr) });
    } else if (self.kind, self.ret) == (FunctionKind::Function, RetKind::Trigger) {
      return Err(Error::raise(
        "42804",
        "RETURN cannot have no expression in a trigger function",
      ));
    } else {
      self.emit(Instr::ReturnValue { expr: None });
    }
    Ok(())
  }

  fn compile_return_next(&mut self, expr: Option<&ExprAst>) -> Result<()> {
    self.ensure_set("RETURN NEXT")?;
    let expr = match (self.ret, expr) {
      (RetKind::SetOfScalar, Some(expr)) => Some(self.compile_expr(expr)?),
      (RetKind::Table | RetKind::Record, None) => None,
      (RetKind::SetOfScalar, None) => {
        return Err(Error::raise("42804", "RETURN NEXT requires a value"));
      }
      (RetKind::Table | RetKind::Record, Some(_)) => {
        return Err(Error::raise(
          "42804",
          "RETURN NEXT cannot specify a value in this function",
        ));
      }
      _ => {
        return Err(Error::raise(
          "42804",
          "RETURN NEXT cannot be used in this function",
        ));
      }
    };
    self.emit(Instr::ReturnNext { expr });
    Ok(())
  }

  fn compile_return_query(&mut self, query: &QueryAst) -> Result<()> {
    self.ensure_set("RETURN QUERY")?;
    if query.sql.is_some() {
      return Err(Error::Internal("dynamic RETURN QUERY not lowered"));
    }
    let spec = self.compile_sql(&query.stmt)?;
    self.emit(Instr::ReturnQuery { spec });
    Ok(())
  }

  fn ensure_set(&self, what: &str) -> Result<()> {
    if matches!(self.ret, RetKind::SetOfScalar | RetKind::Table) || self.ret == RetKind::Record {
      Ok(())
    } else {
      Err(Error::raise(
        "42804",
        format!("{what} cannot be used in a non-set-returning function"),
      ))
    }
  }

  fn compile_raise(&mut self, raise: &RaiseAst) -> Result<()> {
    if let Some(sqlstate) = &raise.sqlstate
      && (sqlstate.len() != 5 || !sqlstate.bytes().all(|byte| byte.is_ascii_alphanumeric()))
    {
      return Err(Error::InvalidParam(format!(
        "invalid SQLSTATE \"{sqlstate}\""
      )));
    }
    let format = match &raise.format {
      Some(format) => Some(self.compile_expr(format)?),
      None => None,
    };
    let arg_li = self.compile_expr_li(&raise.arg_li)?;
    let mut option_li = Vec::with_capacity(raise.option_li.len());
    for (option, expr) in &raise.option_li {
      option_li.push((*option, self.compile_expr(expr)?));
    }
    self.emit(Instr::Raise(RaiseInstr {
      level: raise.level,
      rethrow: raise.rethrow,
      sqlstate: raise.sqlstate.clone(),
      format,
      arg_li,
      option_li,
    }));
    Ok(())
  }

  fn compile_expr_li(&mut self, expr_li: &[ExprAst]) -> Result<Vec<ExprId>> {
    expr_li.iter().map(|expr| self.compile_expr(expr)).collect()
  }

  // ------------------------------------------------------------- expressions

  fn compile_expr(&mut self, expr: &ExprAst) -> Result<ExprId> {
    self.guard(|compiler| compiler.compile_expr_inner(expr))
  }

  fn compile_expr_inner(&mut self, expr: &ExprAst) -> Result<ExprId> {
    let node = match &expr.kind {
      ExprKind::Const(value) => ExprNode::Const(value.clone()),
      ExprKind::Arg(index) => ExprNode::Slot(self.param_slot(*index)?),
      ExprKind::Var(name) => {
        let Some((slot, _kind)) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        ExprNode::Slot(slot)
      }
      ExprKind::Field(base, field) => {
        let ExprKind::Var(name) = &base.kind else {
          return Err(Error::Unsupported("composite expression field access"));
        };
        let Some((slot, kind)) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        if kind != SlotKind::Record {
          return Err(Error::TypeMismatch(format!(
            "\"{name}\" is not a record variable"
          )));
        }
        ExprNode::Field {
          slot,
          field: field.clone().into_boxed_str(),
        }
      }
      ExprKind::Index(base, index) => {
        let ExprKind::Var(name) = &base.kind else {
          return Err(Error::Unsupported("nested array subscript"));
        };
        let Some((slot, kind)) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        if kind != SlotKind::Array {
          return Err(Error::TypeMismatch(format!(
            "\"{name}\" is not an array variable"
          )));
        }
        let index = self.compile_expr(index)?;
        ExprNode::Index { slot, index }
      }
      ExprKind::Call(name, arg_li) => {
        let arg_li = self.compile_expr_li(arg_li)?;
        let sql = host_call_sql(name, arg_li.len());
        ExprNode::Host {
          sql,
          param_li: arg_li,
        }
      }
      ExprKind::Query(query) => {
        let (sql, param_li) = self.compile_sql_text(query)?;
        ExprNode::Host { sql, param_li }
      }
      ExprKind::Unary(op, inner) => {
        let inner = self.compile_expr(inner)?;
        match op {
          UnOp::Plus | UnOp::Neg | UnOp::Not => ExprNode::Unary(*op, inner),
        }
      }
      ExprKind::Binary(op, lhs, rhs) => {
        let lhs = self.compile_expr(lhs)?;
        let rhs = self.compile_expr(rhs)?;
        ExprNode::Binary(*op, lhs, rhs)
      }
      ExprKind::IsNull(inner, negated) => ExprNode::IsNull(self.compile_expr(inner)?, *negated),
      ExprKind::IsTruth(inner, value, negated) => {
        ExprNode::IsTruth(self.compile_expr(inner)?, *value, *negated)
      }
      ExprKind::InList(inner, list, negated) => {
        let expr = self.compile_expr(inner)?;
        let list = self.compile_expr_li(list)?;
        ExprNode::InList {
          expr,
          list,
          negated: *negated,
        }
      }
      ExprKind::Between(inner, lo, hi, negated) => {
        let expr = self.compile_expr(inner)?;
        let lo = self.compile_expr(lo)?;
        let hi = self.compile_expr(hi)?;
        ExprNode::Between {
          expr,
          lo,
          hi,
          negated: *negated,
        }
      }
      ExprKind::Like {
        expr,
        pattern,
        negated,
        case_insensitive,
      } => {
        let expr = self.compile_expr(expr)?;
        let pattern = self.compile_expr(pattern)?;
        ExprNode::Like {
          expr,
          pattern,
          negated: *negated,
          case_insensitive: *case_insensitive,
        }
      }
      ExprKind::Cast(inner, type_name) => {
        let inner = self.compile_expr(inner)?;
        ExprNode::Host {
          sql: format!("$1::{type_name}"),
          param_li: vec![inner],
        }
      }
      ExprKind::Case {
        operand,
        when_li,
        else_expr,
      } => {
        let operand = match operand {
          Some(operand) => Some(self.compile_expr(operand)?),
          None => None,
        };
        let mut compiled = Vec::with_capacity(when_li.len());
        for (cond, result) in when_li {
          let cond = self.compile_expr(cond)?;
          let result = self.compile_expr(result)?;
          compiled.push((cond, result));
        }
        let else_expr = match else_expr {
          Some(else_expr) => Some(self.compile_expr(else_expr)?),
          None => None,
        };
        ExprNode::Case {
          operand,
          when_li: compiled,
          else_expr,
        }
      }
    };
    Ok(self.push_expr(node))
  }

  fn compile_place(&mut self, target: &Target) -> Result<Place> {
    match target {
      Target::Var(name) => {
        let Some((slot, kind)) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        self.check_writable(slot, name)?;
        match kind {
          SlotKind::Scalar => Ok(Place::Slot(slot)),
          SlotKind::Record => Ok(Place::Record(slot)),
          SlotKind::Array => Err(Error::Unsupported("whole-array assignment")),
        }
      }
      Target::Field { base, field } => {
        let Some((slot, kind)) = self.lookup(base) else {
          return Err(Error::UndefinedVar(base.clone()));
        };
        self.check_writable(slot, base)?;
        if kind != SlotKind::Record {
          return Err(Error::TypeMismatch(format!(
            "\"{base}\" is not a record variable"
          )));
        }
        Ok(Place::Field {
          slot,
          field: field.clone().into_boxed_str(),
        })
      }
      Target::Index { base, index } => {
        let Some((slot, kind)) = self.lookup(base) else {
          return Err(Error::UndefinedVar(base.clone()));
        };
        self.check_writable(slot, base)?;
        if kind != SlotKind::Array {
          return Err(Error::TypeMismatch(format!(
            "\"{base}\" is not an array variable"
          )));
        }
        let index = self.compile_expr(index)?;
        Ok(Place::Index { slot, index })
      }
    }
  }

  /// Rejects assignment to a `CONSTANT` variable.
  fn check_writable(&self, slot: SlotId, name: &str) -> Result<()> {
    if self
      .slot_li
      .get(slot as usize)
      .is_some_and(|def| def.constant)
    {
      return Err(Error::raise(
        "42601",
        format!("variable \"{name}\" is declared CONSTANT"),
      ));
    }
    Ok(())
  }

  fn compile_into(&mut self, into: Option<&IntoAst>) -> Result<(Vec<Place>, bool)> {
    let Some(into) = into else {
      return Ok((Vec::new(), false));
    };
    let mut place_li = Vec::with_capacity(into.target_li.len());
    for target in &into.target_li {
      place_li.push(self.compile_place(target)?);
    }
    if place_li.len() > 1
      && place_li
        .iter()
        .any(|place| matches!(place, Place::Record(_)))
    {
      return Err(Error::TypeMismatch(
        "a record target must be the only INTO target".to_owned(),
      ));
    }
    Ok((place_li, into.strict))
  }

  // ------------------------------------------------------------------- SQL

  fn compile_query_spec(&mut self, query: &QueryAst) -> Result<u16> {
    if query.sql.is_some() {
      return Err(Error::Unsupported("dynamic query in this statement"));
    }
    self.compile_sql(&query.stmt)
  }

  fn compile_sql(&mut self, sql: &SqlAst) -> Result<u16> {
    let (text, param_li) = self.compile_sql_text(sql)?;
    let spec = SqlSpec {
      sql: text,
      param_li,
    };
    let id = u16::try_from(self.sql_li.len())
      .map_err(|_| Error::ProgramLimit("too many PL/pgSQL statements"))?;
    self.sql_li.push(spec);
    Ok(id)
  }

  /// Renders one embedded SQL fragment with `$n` placeholders and its
  /// parameter expressions.
  fn compile_sql_text(&mut self, sql: &SqlAst) -> Result<(String, Vec<ExprId>)> {
    let mut text = String::new();
    let mut param_li = Vec::new();
    for piece in &sql.piece_li {
      match piece {
        SqlPiece::Raw(raw) => append_sql(&mut text, raw),
        SqlPiece::Var {
          text: raw,
          name,
          field,
        } => {
          let expr = self.sql_param(name, field.as_deref())?;
          let Some(expr) = expr else {
            append_sql(&mut text, raw);
            continue;
          };
          let number = param_li.len() + 1;
          if !text.is_empty() {
            text.push(' ');
          }
          text.push('$');
          text.push_str(&number.to_string());
          param_li.push(expr);
        }
      }
    }
    Ok((text, param_li))
  }

  fn sql_param(&mut self, name: &str, field: Option<&str>) -> Result<Option<ExprId>> {
    if let Some(index) = name.strip_prefix('$') {
      let Ok(index) = index.parse::<u32>() else {
        return Ok(None);
      };
      let slot = self.param_slot(index)?;
      if field.is_some() {
        return Err(Error::Unsupported("field access on a positional parameter"));
      }
      let expr = self.push_expr(ExprNode::Slot(slot));
      return Ok(Some(expr));
    }
    let Some((slot, kind)) = self.lookup(name) else {
      return Ok(None);
    };
    match (kind, field) {
      (SlotKind::Scalar, None) => Ok(Some(self.push_expr(ExprNode::Slot(slot)))),
      (SlotKind::Record, Some(field)) => Ok(Some(self.push_expr(ExprNode::Field {
        slot,
        field: field.to_owned().into_boxed_str(),
      }))),
      (SlotKind::Scalar, Some(_)) => Err(Error::TypeMismatch(format!(
        "\"{name}\" is not a record variable"
      ))),
      (SlotKind::Record, None) => Err(Error::Unsupported(
        "a whole record cannot be passed as an SQL parameter",
      )),
      (SlotKind::Array, _) => Err(Error::Unsupported(
        "arrays cannot be passed as SQL parameters",
      )),
    }
  }
}

/// Maps a declared return shape to the runtime result form.
fn ret_kind(ast: &FunctionAst) -> RetKind {
  if ast.kind != FunctionKind::Function {
    return RetKind::Void;
  }
  match &ast.ret {
    ReturnAst::Void => RetKind::Void,
    ReturnAst::One(type_name) => {
      if type_name.trim().eq_ignore_ascii_case("trigger") {
        RetKind::Trigger
      } else if is_record_type(type_name) {
        RetKind::Record
      } else {
        RetKind::Scalar
      }
    }
    ReturnAst::SetOf(type_name) => {
      if is_record_type(type_name) || ast.param_li.iter().any(|param| param.mode.is_output()) {
        RetKind::Table
      } else {
        RetKind::SetOfScalar
      }
    }
    ReturnAst::Table(_) => RetKind::Table,
  }
}

/// Whether a type text declares a record.
fn is_record_type(type_name: &str) -> bool {
  let lower = type_name.to_ascii_lowercase();
  lower.contains("record") || lower.contains("%rowtype")
}

/// Builds `<name>($1, $2, ...)` for a host-evaluated call.
fn host_call_sql(name: &str, arg_cnt: usize) -> String {
  let mut sql = String::with_capacity(name.len() + arg_cnt * 3 + 2);
  sql.push_str(name);
  sql.push('(');
  for index in 1..=arg_cnt {
    if index != 1 {
      sql.push(',');
    }
    sql.push('$');
    sql.push_str(&index.to_string());
  }
  sql.push(')');
  sql
}

/// Appends SQL text with one separating space.
fn append_sql(text: &mut String, raw: &str) {
  if raw.is_empty() {
    return;
  }
  if !text.is_empty() {
    text.push(' ');
  }
  text.push_str(raw);
}

/// Compiles one handler condition.
fn handler_cond(name: &str) -> Result<HandlerCond> {
  if name.eq_ignore_ascii_case("others") {
    return Ok(HandlerCond::Others);
  }
  if name.len() == 5 && name.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
    let upper = name.to_ascii_uppercase();
    // A category code such as `22000` matches its whole class.
    if upper != "00000" && upper.ends_with("000") {
      return Ok(HandlerCond::Class(upper[..2].to_owned()));
    }
    return Ok(HandlerCond::Sqlstate(upper));
  }
  if name.len() == 2 && name.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
    return Ok(HandlerCond::Class(name.to_ascii_uppercase()));
  }
  match condition_sqlstate(name) {
    Some(sqlstate) if sqlstate != "00000" && sqlstate.ends_with("000") => {
      Ok(HandlerCond::Class(sqlstate[..2].to_owned()))
    }
    Some(sqlstate) => Ok(HandlerCond::Sqlstate(sqlstate.to_owned())),
    None => Err(Error::raise(
      "42704",
      format!("unrecognized exception condition \"{name}\""),
    )),
  }
}
