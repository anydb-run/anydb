//! Integer and query `FOR` loop lowering.

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  CompareOp, DeclareStmt, ExceptionWhen, FetchCursorStmt, HandlerKind, IfBranch, IfStmt, LogicalOp,
  LoopStmt, OpenCursorStmt, RoutineBlock, RoutineExpr, RoutinePlace, RoutineStmt, SqlSource,
  SqlState, VarKind,
};
use hipstr::LocalHipStr;

use super::{Compiler, assign, assign_stmt, raise_diag, scope::Ty};
use crate::{
  ast::{ExprAst, QueryAst, Stmt},
  error::Result,
};

/// One integer `FOR` loop awaiting lowering.
pub(super) struct ForRangeSpec<'a> {
  /// Optional loop label.
  pub(super) label: Option<&'a str>,
  /// Loop variable.
  pub(super) var: &'a str,
  /// `REVERSE`.
  pub(super) reverse: bool,
  /// Lower bound.
  pub(super) lo: &'a ExprAst,
  /// Upper bound.
  pub(super) hi: &'a ExprAst,
  /// `BY` step.
  pub(super) step: Option<&'a ExprAst>,
  /// Loop body.
  pub(super) stmt_li: &'a [Stmt],
}

/// One query `FOR` loop awaiting lowering.
pub(super) struct ForQuerySpec<'a> {
  /// Optional loop label.
  pub(super) label: Option<&'a str>,
  /// Loop record variable.
  pub(super) rec: &'a str,
  /// Query or dynamic `EXECUTE`.
  pub(super) query: &'a QueryAst,
  /// `USING` arguments.
  pub(super) using_li: &'a [ExprAst],
  /// Loop body.
  pub(super) stmt_li: &'a [Stmt],
}

impl Compiler {
  pub(super) fn lower_for_range(
    &mut self,
    spec: ForRangeSpec<'_>,
    body: &mut Vec<RoutineStmt>,
  ) -> Result<()> {
    let ForRangeSpec {
      label,
      var,
      reverse,
      lo,
      hi,
      step,
      stmt_li,
    } = spec;
    self.push_scope();
    let mut temp_li = Vec::new();
    let mut outer_body = Vec::new();
    let lo_var = self.fresh_temp(&mut temp_li);
    let hi_var = self.fresh_temp(&mut temp_li);
    let step_var = self.fresh_temp(&mut temp_li);
    let start_var = self.fresh_temp(&mut temp_li);
    let bound_var = self.fresh_temp(&mut temp_li);
    let started_var = self.fresh_temp(&mut temp_li);
    let loop_var = super::scope::vm_name(var);
    temp_li.push(DeclareStmt {
      name: loop_var.clone(),
      kind: VarKind::Scalar,
      value: None,
      constant: false,
      not_null: false,
    });
    self.bind(var, loop_var.clone(), Ty::Numeric, false)?;

    let lo_expr = self.lower_expr(lo, &mut outer_body, &mut temp_li)?;
    assign(&mut outer_body, &lo_var, lo_expr);
    let hi_expr = self.lower_expr(hi, &mut outer_body, &mut temp_li)?;
    assign(&mut outer_body, &hi_var, hi_expr);
    let step_expr = match step {
      Some(step) => self.lower_expr(step, &mut outer_body, &mut temp_li)?,
      None => RoutineExpr::Constant(OwnedDatum::Int4(1)),
    };
    assign(&mut outer_body, &step_var, step_expr);
    outer_body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: RoutineExpr::IsNull {
          expr: Box::new(RoutineExpr::Variable(step_var.clone())),
          negated: false,
        },
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![assign_stmt(
            &step_var,
            RoutineExpr::Constant(OwnedDatum::Int4(1)),
          )],
          handler_li: Vec::new(),
        }),
      }],
      else_block: None,
    })));
    outer_body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: RoutineExpr::Compare {
          op: CompareOp::Le,
          left: Box::new(RoutineExpr::Variable(step_var.clone())),
          right: Box::new(RoutineExpr::Constant(OwnedDatum::Int4(0))),
        },
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![raise_diag(
            "22012",
            LocalHipStr::from("BY value of FOR loop must be greater than zero"),
          )],
          handler_li: Vec::new(),
        }),
      }],
      else_block: None,
    })));
    if reverse {
      assign(
        &mut outer_body,
        &step_var,
        RoutineExpr::Negate(Box::new(RoutineExpr::Variable(step_var.clone()))),
      );
      assign(&mut outer_body, &start_var, RoutineExpr::Variable(hi_var));
      assign(&mut outer_body, &bound_var, RoutineExpr::Variable(lo_var));
    } else {
      assign(&mut outer_body, &start_var, RoutineExpr::Variable(lo_var));
      assign(&mut outer_body, &bound_var, RoutineExpr::Variable(hi_var));
    }
    assign(
      &mut outer_body,
      &loop_var,
      RoutineExpr::Variable(start_var.clone()),
    );
    assign(
      &mut outer_body,
      &started_var,
      RoutineExpr::Constant(OwnedDatum::Bool(false)),
    );

    let mut loop_body = Vec::new();
    loop_body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: RoutineExpr::Variable(started_var.clone()),
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![assign_stmt(
            &loop_var,
            RoutineExpr::Arithmetic {
              op: anydb_sql_vm::ArithOp::Add,
              left: Box::new(RoutineExpr::Variable(loop_var.clone())),
              right: Box::new(RoutineExpr::Variable(step_var.clone())),
            },
          )],
          handler_li: Vec::new(),
        }),
      }],
      else_block: Some(Box::new(RoutineBlock {
        label: None,
        decl_li: Vec::new(),
        body_li: vec![assign_stmt(
          &started_var,
          RoutineExpr::Constant(OwnedDatum::Bool(true)),
        )],
        handler_li: Vec::new(),
      })),
    })));
    let done = done_expr(&loop_var, &bound_var, &step_var);
    loop_body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: done,
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![RoutineStmt::Exit { label: None }],
          handler_li: Vec::new(),
        }),
      }],
      else_block: None,
    })));
    for stmt in stmt_li {
      self.lower_stmt(stmt, &mut loop_body, &mut temp_li)?;
    }
    let guard = RoutineExpr::Logical {
      op: LogicalOp::And,
      left: Box::new(RoutineExpr::IsNull {
        expr: Box::new(RoutineExpr::Variable(start_var)),
        negated: true,
      }),
      right: Box::new(RoutineExpr::IsNull {
        expr: Box::new(RoutineExpr::Variable(bound_var)),
        negated: true,
      }),
    };
    outer_body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: guard,
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![RoutineStmt::Loop(Box::new(LoopStmt {
            label: label.map(LocalHipStr::from),
            body: Box::new(RoutineBlock {
              label: None,
              decl_li: Vec::new(),
              body_li: loop_body,
              handler_li: Vec::new(),
            }),
          }))],
          handler_li: Vec::new(),
        }),
      }],
      else_block: None,
    })));
    self.pop_scope();
    body.push(RoutineStmt::Block(Box::new(RoutineBlock {
      label: None,
      decl_li: temp_li,
      body_li: outer_body,
      handler_li: Vec::new(),
    })));
    Ok(())
  }

  pub(super) fn lower_for_query(
    &mut self,
    spec: ForQuerySpec<'_>,
    body: &mut Vec<RoutineStmt>,
  ) -> Result<()> {
    let ForQuerySpec {
      label,
      rec,
      query,
      using_li,
      stmt_li,
    } = spec;
    self.push_scope();
    let rec_var = super::scope::vm_name(rec);
    let mut temp_li = Vec::new();
    temp_li.push(DeclareStmt {
      name: rec_var.clone(),
      kind: VarKind::Record {
        field_li: self.record_decl_field_li(rec),
      },
      value: None,
      constant: false,
      not_null: false,
    });
    self.bind(rec, rec_var.clone(), Ty::Record, false)?;
    let rec_flag = self.fresh_temp(&mut temp_li);
    self
      .record_flag_li
      .insert(rec_var.as_str().to_owned(), rec_flag.clone());
    let cursor = self.fresh_cursor();
    let generated_label = self.fresh_label();
    let exit_label = label.map(LocalHipStr::from).unwrap_or(generated_label);
    let mut block_body = Vec::new();
    let (source, arg_li) = match &query.sql {
      Some(sql) => (
        SqlSource::Dynamic(Box::new(self.lower_expr(
          sql,
          &mut block_body,
          &mut temp_li,
        )?)),
        self.lower_expr_li(using_li, &mut block_body, &mut temp_li)?,
      ),
      None => {
        let (text, arg_li) = self.sql_spec(&query.stmt, &mut block_body, &mut temp_li)?;
        (SqlSource::Static(text), arg_li)
      }
    };
    let field_li = if query.stmt.out_col_li.is_empty() {
      self.record_decl_field_li(rec)
    } else {
      query
        .stmt
        .out_col_li
        .iter()
        .map(|col| LocalHipStr::from(col.to_ascii_lowercase()))
        .collect()
    };
    let into_li = field_li
      .iter()
      .map(|field| RoutinePlace::Field {
        base: Box::new(RoutinePlace::Variable(rec_var.clone())),
        field: field.clone(),
      })
      .collect::<Vec<_>>();
    block_body.push(assign_stmt(
      &rec_flag,
      RoutineExpr::Constant(OwnedDatum::Bool(false)),
    ));
    block_body.push(RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
      name: cursor.clone(),
      source,
      arg_li,
    })));
    let user_block = self.lower_stmt_li_block(stmt_li, None)?;
    let handler = anydb_sql_vm::ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::SqlState(SqlState::NO_DATA_FOUND),
      body: Box::new(RoutineBlock {
        label: None,
        decl_li: Vec::new(),
        body_li: vec![RoutineStmt::Exit {
          label: Some(exit_label.clone()),
        }],
        handler_li: Vec::new(),
      }),
    };
    let loop_block = RoutineBlock {
      label: None,
      decl_li: user_block.decl_li,
      body_li: {
        let mut body_li = vec![
          RoutineStmt::FetchCursor(Box::new(FetchCursorStmt {
            name: cursor.clone(),
            into_li,
          })),
          assign_stmt(&rec_flag, RoutineExpr::Constant(OwnedDatum::Bool(true))),
        ];
        body_li.extend(user_block.body_li);
        body_li
      },
      handler_li: vec![handler],
    };
    block_body.push(RoutineStmt::Loop(Box::new(LoopStmt {
      label: Some(exit_label),
      body: Box::new(loop_block),
    })));
    block_body.push(RoutineStmt::CloseCursor { name: cursor });
    self.pop_scope();
    let block = RoutineBlock {
      label: None,
      decl_li: temp_li,
      body_li: block_body,
      handler_li: Vec::new(),
    };
    body.push(RoutineStmt::Block(Box::new(block)));
    Ok(())
  }
}

fn done_expr(
  loop_var: &LocalHipStr<'static>,
  bound_var: &LocalHipStr<'static>,
  step_var: &LocalHipStr<'static>,
) -> RoutineExpr {
  let forward = RoutineExpr::Logical {
    op: LogicalOp::And,
    left: Box::new(RoutineExpr::Compare {
      op: CompareOp::Gt,
      left: Box::new(RoutineExpr::Variable(step_var.clone())),
      right: Box::new(RoutineExpr::Constant(OwnedDatum::Int4(0))),
    }),
    right: Box::new(RoutineExpr::Compare {
      op: CompareOp::Gt,
      left: Box::new(RoutineExpr::Variable(loop_var.clone())),
      right: Box::new(RoutineExpr::Variable(bound_var.clone())),
    }),
  };
  let backward = RoutineExpr::Logical {
    op: LogicalOp::And,
    left: Box::new(RoutineExpr::Compare {
      op: CompareOp::Lt,
      left: Box::new(RoutineExpr::Variable(step_var.clone())),
      right: Box::new(RoutineExpr::Constant(OwnedDatum::Int4(0))),
    }),
    right: Box::new(RoutineExpr::Compare {
      op: CompareOp::Lt,
      left: Box::new(RoutineExpr::Variable(loop_var.clone())),
      right: Box::new(RoutineExpr::Variable(bound_var.clone())),
    }),
  };
  RoutineExpr::Logical {
    op: LogicalOp::Or,
    left: Box::new(forward),
    right: Box::new(backward),
  }
}
