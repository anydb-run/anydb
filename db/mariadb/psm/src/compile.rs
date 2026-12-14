//! Single-pass lowering of the shared PSM tree onto the shared routine VM.
//!
//! Every construct is translated exactly once: declarations become VM
//! declarations, cursor declarations are bound to the `OpenCursor` they feed,
//! handlers become `ExceptionHandler`s and statements become `RoutineStmt`s.
//! No construct is re-parsed and no routine body keeps raw SQL text.

use anydb_base::OwnedDatum;
use anydb_sql_ir::{
  BinaryOp, IrExpr, IrStmt, PsmBlock, PsmBranch, PsmCondition, PsmDecl, PsmDiagField,
  PsmHandlerKind, PsmStmt, RoutineDef, RoutineKind as IrRoutineKind, TriggerDef, UnaryOp,
  WhenClause,
};
use anydb_sql_vm::{
  ArithOp, AssignStmt, CaseWhen, CompareOp, DeclareStmt, DiagField as VmDiagField, Diagnostic,
  ExceptionHandler, ExceptionWhen, ExecuteStmt, FetchCursorStmt, GetDiagStmt, HandlerKind,
  IfBranch, IfStmt, LogicalOp, LoopStmt, OpenCursorStmt, RaiseFormat, RaiseLevel, RaiseStmt,
  RepeatStmt, RoutineBlock, RoutineExpr, RoutinePlace, RoutineStmt, SqlClass, SqlSource, SqlState,
  VarKind, WhileStmt,
};
use hipstr::LocalHipStr;

use crate::{Error, Result, sql};

/// Compiles a routine or trigger definition into a VM block.
///
/// # Errors
///
/// Returns [`Error::NotStoredProgram`] for any other statement and
/// [`Error::Unsupported`] for a construct with no VM lowering.
pub fn compile(stmt: &IrStmt) -> Result<RoutineBlock> {
  match stmt {
    IrStmt::CreateRoutine(def) => compile_routine(def),
    IrStmt::CreateTrigger(def) => compile_trigger(def),
    _ => Err(Error::NotStoredProgram),
  }
}

/// Compiles a procedure or function body.
pub fn compile_routine(def: &RoutineDef) -> Result<RoutineBlock> {
  let mut compiler = Compiler::default();
  let mut decl_li = Vec::with_capacity(def.param_li.len());
  for param in &def.param_li {
    decl_li.push(DeclareStmt {
      name: LocalHipStr::from(param.name.as_str().to_owned()),
      kind: VarKind::Scalar,
      value: None,
      constant: false,
      not_null: false,
    });
  }
  let mut body = compiler.block(&def.body)?;
  decl_li.append(&mut body.decl_li);
  body.decl_li = decl_li;
  if def.kind == IrRoutineKind::Function && def.returns.is_none() {
    return Err(Error::Unsupported("function without a return type"));
  }
  Ok(body)
}

/// Compiles a trigger body.
pub fn compile_trigger(def: &TriggerDef) -> Result<RoutineBlock> {
  Compiler::default().block(&def.body)
}

/// Compile-time symbol state of one routine.
#[derive(Default)]
struct Compiler {
  cursor_li: Vec<(LocalHipStr<'static>, SqlSource)>,
  condition_li: Vec<(LocalHipStr<'static>, SqlState)>,
  synthetic_cnt: u32,
}

impl Compiler {
  fn block(&mut self, block: &PsmBlock) -> Result<RoutineBlock> {
    let cursor_mark = self.cursor_li.len();
    let condition_mark = self.condition_li.len();
    let mut decl_li = Vec::new();
    let mut handler_li = Vec::new();
    for decl in &block.decl_li {
      match decl {
        PsmDecl::Var {
          name,
          default,
          constant,
          not_null,
          ..
        } => decl_li.push(DeclareStmt {
          name: name_of(name),
          kind: VarKind::Scalar,
          value: default.as_ref().map(|expr| self.expr(expr)).transpose()?,
          constant: *constant,
          not_null: *not_null,
        }),
        PsmDecl::Condition { name, sqlstate } => {
          let state = SqlState::new(sqlstate).ok_or(Error::InvalidSqlState)?;
          self.condition_li.push((name_of(name), state));
        }
        PsmDecl::Cursor { name, query } => {
          let sql = sql::render_stmt(&IrStmt::Select(query.clone()))?;
          self
            .cursor_li
            .push((name_of(name), SqlSource::Static(sql.into())));
        }
        PsmDecl::Handler {
          kind,
          condition_li,
          body,
        } => {
          let when = self.when(condition_li)?;
          handler_li.push(ExceptionHandler {
            kind: match kind {
              PsmHandlerKind::Continue => HandlerKind::Continue,
              PsmHandlerKind::Exit => HandlerKind::Exit,
            },
            when,
            body: Box::new(self.block(body)?),
          });
        }
      }
    }
    let mut body_li = Vec::with_capacity(block.stmt_li.len());
    for stmt in &block.stmt_li {
      self.stmt(stmt, &mut body_li)?;
    }
    self.cursor_li.truncate(cursor_mark);
    self.condition_li.truncate(condition_mark);
    // MariaDB consults handlers in declaration order, so a `SQLEXCEPTION`
    // catch-all is lowered after every specific condition of the block.
    handler_li.sort_by_key(|handler| matches!(&handler.when, ExceptionWhen::CatchAll));
    Ok(RoutineBlock {
      label: block.label.as_ref().map(label_of),
      decl_li,
      body_li,
      handler_li,
    })
  }

  fn when(&self, condition_li: &[PsmCondition]) -> Result<ExceptionWhen> {
    let mut item_li = Vec::with_capacity(condition_li.len());
    for condition in condition_li {
      item_li.push(match condition {
        PsmCondition::NotFound => ExceptionWhen::SqlState(SqlState::NO_DATA_FOUND),
        PsmCondition::SqlWarning => {
          let class = SqlClass::new("01").ok_or(Error::InvalidSqlState)?;
          ExceptionWhen::Class(class)
        }
        PsmCondition::SqlException => ExceptionWhen::CatchAll,
        PsmCondition::SqlState(code) => {
          ExceptionWhen::SqlState(SqlState::new(code).ok_or(Error::InvalidSqlState)?)
        }
        PsmCondition::Name(name) => ExceptionWhen::SqlState(self.condition(name)?),
      });
    }
    Ok(ExceptionWhen::any_of(item_li))
  }

  fn condition(&self, name: &anydb_sql_ir::Ident) -> Result<SqlState> {
    self
      .condition_li
      .iter()
      .rev()
      .find(|(decl, _)| decl.as_str() == name.as_str())
      .map(|(_, state)| *state)
      .ok_or(Error::MissingCondition)
  }

  fn cursor(&self, name: &anydb_sql_ir::Ident) -> Result<SqlSource> {
    self
      .cursor_li
      .iter()
      .rev()
      .find(|(decl, _)| decl.as_str() == name.as_str())
      .map(|(_, source)| source.clone())
      .ok_or(Error::MissingCursor)
  }

  fn stmt(&mut self, stmt: &PsmStmt, out: &mut Vec<RoutineStmt>) -> Result<()> {
    match stmt {
      PsmStmt::Assign { name, value } => out.push(RoutineStmt::Assign(Box::new(AssignStmt {
        place: RoutinePlace::Variable(name_of(name)),
        value: self.expr(value)?,
      }))),
      PsmStmt::If { branch_li, else_li } => {
        let if_stmt = self.if_stmt(branch_li, else_li)?;
        out.push(RoutineStmt::If(Box::new(if_stmt)));
      }
      PsmStmt::Case {
        operand,
        branch_li,
        else_li,
      } => {
        let operand = operand.as_ref().map(|expr| self.expr(expr)).transpose()?;
        out.push(RoutineStmt::If(Box::new(
          self.case_stmt(operand, branch_li, else_li)?,
        )));
      }
      PsmStmt::While {
        label,
        condition,
        body,
      } => out.push(RoutineStmt::While(Box::new(WhileStmt {
        label: label.as_ref().map(label_of),
        condition: self.expr(condition)?,
        body: Box::new(self.block(body)?),
      }))),
      PsmStmt::Repeat { label, body, until } => {
        out.push(RoutineStmt::Repeat(Box::new(RepeatStmt {
          label: label.as_ref().map(label_of),
          body: Box::new(self.block(body)?),
          until: self.expr(until)?,
        })));
      }
      PsmStmt::Loop { label, body } => out.push(RoutineStmt::Loop(Box::new(LoopStmt {
        label: label.as_ref().map(label_of),
        body: Box::new(self.block(body)?),
      }))),
      PsmStmt::Leave(label) => out.push(RoutineStmt::Exit {
        label: label.as_ref().map(label_of),
      }),
      PsmStmt::Iterate(label) => out.push(RoutineStmt::Continue {
        label: label.as_ref().map(label_of),
      }),
      PsmStmt::Block(block) => {
        out.push(RoutineStmt::Block(Box::new(self.block(block)?)));
      }
      PsmStmt::Return(expr) => {
        let value = expr.as_ref().map(|expr| self.expr(expr)).transpose()?;
        out.push(RoutineStmt::Return(value.map(Box::new)));
      }
      PsmStmt::SelectInto { query, target_li } => {
        self.select_into(query, target_li, out)?;
      }
      PsmStmt::Call { name, arg_li } => {
        let text = sql::render_call(name, arg_li)?;
        out.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
          source: SqlSource::Static(text.into()),
          arg_li: Vec::new(),
          into_li: Vec::new(),
          strict: false,
        })));
      }
      PsmStmt::Open(name) => {
        let source = self.cursor(name)?;
        out.push(RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
          name: name_of(name),
          source,
          arg_li: Vec::new(),
        })));
      }
      PsmStmt::Fetch { name, target_li } => {
        out.push(RoutineStmt::FetchCursor(Box::new(FetchCursorStmt {
          name: name_of(name),
          into_li: target_li
            .iter()
            .map(|target| RoutinePlace::Variable(name_of(target)))
            .collect(),
        })));
      }
      PsmStmt::Close(name) => out.push(RoutineStmt::CloseCursor {
        name: name_of(name),
      }),
      PsmStmt::Signal {
        resignal,
        condition,
        message,
      } => out.push(self.signal(*resignal, condition, message.as_deref())?),
      PsmStmt::GetDiagnostics { stacked, item_li } => {
        let mut vm_item_li = Vec::with_capacity(item_li.len());
        for (target, field) in item_li {
          vm_item_li.push((
            match field {
              PsmDiagField::RowCount => VmDiagField::RowCount,
              PsmDiagField::MessageText => VmDiagField::MessageText,
              PsmDiagField::SqlState => VmDiagField::SqlState,
            },
            RoutinePlace::Variable(name_of(target)),
          ));
        }
        out.push(RoutineStmt::GetDiag(Box::new(GetDiagStmt {
          stacked: *stacked,
          item_li: vm_item_li,
        })));
      }
      PsmStmt::Dml(stmt) => {
        let text = sql::render_stmt(stmt)?;
        out.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
          source: SqlSource::Static(text.into()),
          arg_li: Vec::new(),
          into_li: Vec::new(),
          strict: false,
        })));
      }
    }
    Ok(())
  }

  fn select_into(
    &mut self,
    query: &anydb_sql_ir::QueryStmt,
    target_li: &[anydb_sql_ir::Ident],
    out: &mut Vec<RoutineStmt>,
  ) -> Result<()> {
    self.synthetic_cnt += 1;
    let name = LocalHipStr::from(format!("\u{1}select_into_{}", self.synthetic_cnt));
    let text = sql::render_stmt(&IrStmt::Select(Box::new(query.clone())))?;
    out.push(RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
      name: name.clone(),
      source: SqlSource::Static(text.into()),
      arg_li: Vec::new(),
    })));
    out.push(RoutineStmt::FetchCursor(Box::new(FetchCursorStmt {
      name: name.clone(),
      into_li: target_li
        .iter()
        .map(|target| RoutinePlace::Variable(name_of(target)))
        .collect(),
    })));
    out.push(RoutineStmt::CloseCursor { name });
    Ok(())
  }

  fn signal(
    &self,
    resignal: bool,
    condition: &Option<PsmCondition>,
    message: Option<&str>,
  ) -> Result<RoutineStmt> {
    if resignal && condition.is_none() && message.is_none() {
      return Ok(RoutineStmt::Rethrow);
    }
    let state = match condition {
      Some(PsmCondition::SqlState(code)) => SqlState::new(code).ok_or(Error::InvalidSqlState)?,
      Some(PsmCondition::Name(name)) => self.condition(name)?,
      Some(PsmCondition::NotFound) => SqlState::NO_DATA_FOUND,
      Some(PsmCondition::SqlWarning | PsmCondition::SqlException) | None => {
        return Err(Error::Unsupported("SIGNAL without an explicit SQLSTATE"));
      }
    };
    let diagnostic = Diagnostic::new(
      state,
      LocalHipStr::from(message.unwrap_or("signal raised").to_owned()),
    );
    Ok(RoutineStmt::Raise(Box::new(RaiseStmt {
      level: RaiseLevel::Exception,
      format: RaiseFormat::Condition,
      condition: Some(diagnostic),
      message: None,
      arg_li: Vec::new(),
      using_li: Vec::new(),
    })))
  }

  fn if_stmt(&mut self, branch_li: &[PsmBranch], else_li: &[PsmStmt]) -> Result<IfStmt> {
    let mut vm_branch_li = Vec::with_capacity(branch_li.len());
    for branch in branch_li {
      vm_branch_li.push(IfBranch {
        condition: self.expr(&branch.when)?,
        body: Box::new(self.block_of(&branch.body)?),
      });
    }
    let else_block = if else_li.is_empty() {
      None
    } else {
      Some(Box::new(self.block_of(else_li)?))
    };
    Ok(IfStmt {
      branch_li: vm_branch_li,
      else_block,
    })
  }

  fn case_stmt(
    &mut self,
    operand: Option<RoutineExpr>,
    branch_li: &[PsmBranch],
    else_li: &[PsmStmt],
  ) -> Result<IfStmt> {
    let mut fallback = if else_li.is_empty() {
      None
    } else {
      Some(Box::new(self.block_of(else_li)?))
    };
    for branch in branch_li.iter().rev() {
      let when = self.expr(&branch.when)?;
      let condition = match &operand {
        Some(operand) => RoutineExpr::Compare {
          op: CompareOp::Eq,
          left: Box::new(operand.clone()),
          right: Box::new(when),
        },
        None => when,
      };
      fallback = Some(Box::new(RoutineBlock {
        label: None,
        decl_li: Vec::new(),
        body_li: vec![RoutineStmt::If(Box::new(IfStmt {
          branch_li: vec![IfBranch {
            condition,
            body: Box::new(self.block_of(&branch.body)?),
          }],
          else_block: fallback.take(),
        }))],
        handler_li: Vec::new(),
      }));
    }
    match fallback {
      Some(block) => Ok(IfStmt {
        branch_li: vec![IfBranch {
          condition: RoutineExpr::Constant(OwnedDatum::Bool(true)),
          body: block,
        }],
        else_block: None,
      }),
      None => Ok(IfStmt {
        branch_li: Vec::new(),
        else_block: None,
      }),
    }
  }

  fn block_of(&mut self, stmt_li: &[PsmStmt]) -> Result<RoutineBlock> {
    let mut body_li = Vec::with_capacity(stmt_li.len());
    for stmt in stmt_li {
      self.stmt(stmt, &mut body_li)?;
    }
    Ok(RoutineBlock {
      label: None,
      decl_li: Vec::new(),
      body_li,
      handler_li: Vec::new(),
    })
  }

  fn expr(&mut self, expr: &IrExpr) -> Result<RoutineExpr> {
    match expr {
      IrExpr::Null => Ok(RoutineExpr::Constant(OwnedDatum::Null)),
      IrExpr::Bool(value) => Ok(RoutineExpr::Constant(OwnedDatum::Bool(*value))),
      IrExpr::Int(value) => Ok(RoutineExpr::Constant(int_datum(*value))),
      IrExpr::Uint(value) => Ok(RoutineExpr::Constant(uint_datum(*value))),
      IrExpr::Float(value) => Ok(RoutineExpr::Constant(OwnedDatum::Float8(*value))),
      IrExpr::Numeric(text) => Ok(RoutineExpr::Constant(OwnedDatum::Numeric(
        text
          .parse()
          .map_err(|_| Error::Unsupported("numeric literal"))?,
      ))),
      IrExpr::Text(text) => Ok(RoutineExpr::Constant(OwnedDatum::Text(text.clone()))),
      IrExpr::Column { qualifier_li, name } => {
        if !qualifier_li.is_empty() {
          return Err(Error::Unsupported(
            "qualified column in a routine expression",
          ));
        }
        Ok(RoutineExpr::Variable(name_of(name)))
      }
      IrExpr::Unary { op, expr } => {
        let inner = self.expr(expr)?;
        Ok(match op {
          UnaryOp::Plus => inner,
          UnaryOp::Minus => RoutineExpr::Negate(Box::new(inner)),
          UnaryOp::Not => RoutineExpr::Not(Box::new(inner)),
          UnaryOp::BitNot => return Err(Error::Unsupported("bitwise negation")),
        })
      }
      IrExpr::Binary { op, left, right } => {
        let left = self.expr(left)?;
        let right = self.expr(right)?;
        Ok(match op {
          BinaryOp::Add => arith(ArithOp::Add, left, right),
          BinaryOp::Sub => arith(ArithOp::Sub, left, right),
          BinaryOp::Mul => arith(ArithOp::Mul, left, right),
          BinaryOp::Div => arith(ArithOp::Div, left, right),
          BinaryOp::Rem => arith(ArithOp::Rem, left, right),
          BinaryOp::Concat => RoutineExpr::Concat {
            left: Box::new(left),
            right: Box::new(right),
          },
          BinaryOp::Eq => compare(CompareOp::Eq, left, right),
          BinaryOp::NotEq => compare(CompareOp::Ne, left, right),
          BinaryOp::Lt => compare(CompareOp::Lt, left, right),
          BinaryOp::LtEq => compare(CompareOp::Le, left, right),
          BinaryOp::Gt => compare(CompareOp::Gt, left, right),
          BinaryOp::GtEq => compare(CompareOp::Ge, left, right),
          BinaryOp::And => RoutineExpr::Logical {
            op: LogicalOp::And,
            left: Box::new(left),
            right: Box::new(right),
          },
          BinaryOp::Or => RoutineExpr::Logical {
            op: LogicalOp::Or,
            left: Box::new(left),
            right: Box::new(right),
          },
          BinaryOp::BitAnd
          | BinaryOp::BitOr
          | BinaryOp::BitXor
          | BinaryOp::IsDistinctFrom
          | BinaryOp::IsNotDistinctFrom => return Err(Error::Unsupported("binary operator")),
        })
      }
      IrExpr::Case {
        operand,
        when_li,
        else_expr,
      } => {
        let operand = match operand {
          Some(operand) => Some(Box::new(self.expr(operand)?)),
          None => None,
        };
        let mut vm_when_li = Vec::with_capacity(when_li.len());
        for WhenClause { when, then } in when_li {
          vm_when_li.push(CaseWhen {
            when: self.expr(when)?,
            then: self.expr(then)?,
          });
        }
        let else_expr = match else_expr {
          Some(expr) => Some(Box::new(self.expr(expr)?)),
          None => None,
        };
        Ok(RoutineExpr::Case {
          operand,
          when_li: vm_when_li,
          else_expr,
        })
      }
      IrExpr::IsNull { expr, negated } => Ok(RoutineExpr::IsNull {
        expr: Box::new(self.expr(expr)?),
        negated: *negated,
      }),
      IrExpr::Between {
        expr,
        low,
        high,
        negated,
        ..
      } => {
        let expr = self.expr(expr)?;
        let low = self.expr(low)?;
        let high = self.expr(high)?;
        let lower = compare(CompareOp::Ge, expr.clone(), low);
        let upper = compare(CompareOp::Le, expr, high);
        let inside = RoutineExpr::Logical {
          op: LogicalOp::And,
          left: Box::new(lower),
          right: Box::new(upper),
        };
        Ok(if *negated {
          RoutineExpr::Not(Box::new(inside))
        } else {
          inside
        })
      }
      IrExpr::InList {
        expr,
        item_li,
        negated,
      } => {
        let left = self.expr(expr)?;
        let mut any = None;
        for item in item_li {
          let item = self.expr(item)?;
          let eq = compare(CompareOp::Eq, left.clone(), item);
          any = Some(match any {
            Some(prev) => RoutineExpr::Logical {
              op: LogicalOp::Or,
              left: Box::new(prev),
              right: Box::new(eq),
            },
            None => eq,
          });
        }
        let inside = any.ok_or(Error::Unsupported("empty IN list"))?;
        Ok(if *negated {
          RoutineExpr::Not(Box::new(inside))
        } else {
          inside
        })
      }
      _ => Err(Error::Unsupported("expression in a routine")),
    }
  }
}

fn name_of(name: &anydb_sql_ir::Ident) -> LocalHipStr<'static> {
  LocalHipStr::from(name.as_str().to_owned())
}

fn label_of(name: &anydb_sql_ir::Ident) -> LocalHipStr<'static> {
  name_of(name)
}

fn arith(op: ArithOp, left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Arithmetic {
    op,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn compare(op: CompareOp, left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Compare {
    op,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn int_datum(value: i128) -> OwnedDatum {
  match i64::try_from(value) {
    Ok(value) => OwnedDatum::Int8(value),
    Err(_) => OwnedDatum::Int128(value.into()),
  }
}

fn uint_datum(value: u128) -> OwnedDatum {
  match u64::try_from(value) {
    Ok(value) => OwnedDatum::Uint8(value),
    Err(_) => OwnedDatum::Uint128(value.into()),
  }
}
