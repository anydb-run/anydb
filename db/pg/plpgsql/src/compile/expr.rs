//! Expression lowering into shared VM operators with a host escape hatch.
//!
//! The VM cannot evaluate a `HostExpr` that carries unevaluated arguments, so
//! this module lowers such expressions into a temporary assignment driven by a
//! synthetic `Execute` statement. The synchronous host adapter recognises the
//! marker and evaluates the scalar through the real `PlSqlHost::eval_expr`.

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  ArithOp, CaseWhen, CompareOp, DeclareStmt, ExecuteStmt, LogicalOp, RoutineExpr, RoutinePlace,
  RoutineStmt, SqlSource, TruthValue,
};
use hipstr::LocalHipStr;

use super::{Compiler, and_expr, equal_expr, host_call_sql, or_expr, scope::Ty};
use crate::{
  ast::{ExprAst, ExprKind},
  error::{Error, Result},
  ir::{concat_marker, host_marker, like_marker},
  value::{BinOp, UnOp},
};

impl Compiler {
  /// Lowers one expression, emitting any host-evaluation prelude statements.
  pub(super) fn lower_expr(
    &mut self,
    expr: &ExprAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    self.guard(|compiler| compiler.lower_expr_inner(expr, body, temp_li))
  }

  fn lower_expr_inner(
    &mut self,
    expr: &ExprAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    match &expr.kind {
      ExprKind::Const(value) => Ok(RoutineExpr::Constant(value.clone())),
      ExprKind::Arg(index) => Ok(RoutineExpr::Variable(
        self.param_var(u16::try_from(*index).unwrap_or(u16::MAX)),
      )),
      ExprKind::Var(name) => {
        let Some(bind) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        Ok(RoutineExpr::Variable(bind.vm_name.clone()))
      }
      ExprKind::Field(base, field) => {
        let ExprKind::Var(name) = &base.kind else {
          return Err(Error::Unsupported("composite expression field access"));
        };
        let Some(bind) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        if bind.ty != Ty::Record {
          return Err(Error::TypeMismatch(format!(
            "\"{name}\" is not a record variable"
          )));
        }
        let vm_name = bind.vm_name.clone();
        self.record_field_expr(vm_name, field, body, temp_li)
      }
      ExprKind::Index(base, index) => {
        let ExprKind::Var(name) = &base.kind else {
          return Err(Error::Unsupported("nested array subscript"));
        };
        let Some(bind) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        if bind.ty != Ty::Array {
          return Err(Error::TypeMismatch(format!(
            "\"{name}\" is not an array variable"
          )));
        }
        let vm_name = bind.vm_name.clone();
        let index = self.lower_expr(index, body, temp_li)?;
        let len_var = LocalHipStr::from(format!("__len_{}", vm_name.as_str()));
        let in_range = and_expr(
          RoutineExpr::Compare {
            op: CompareOp::Ge,
            left: Box::new(index.clone()),
            right: Box::new(RoutineExpr::Constant(OwnedDatum::Int4(1))),
          },
          RoutineExpr::Compare {
            op: CompareOp::Le,
            left: Box::new(index.clone()),
            right: Box::new(RoutineExpr::Variable(len_var)),
          },
        );
        Ok(RoutineExpr::Case {
          operand: None,
          when_li: vec![CaseWhen {
            when: in_range,
            then: RoutineExpr::Index {
              base: Box::new(RoutineExpr::Variable(vm_name)),
              index: Box::new(index),
            },
          }],
          else_expr: Some(Box::new(RoutineExpr::Constant(OwnedDatum::Null))),
        })
      }
      ExprKind::Call(name, arg_li) => {
        let mut lowered = Vec::with_capacity(arg_li.len());
        for arg in arg_li {
          lowered.push(self.lower_expr(arg, body, temp_li)?);
        }
        let sql = host_call_sql(name, lowered.len());
        self.host_eval(sql, lowered, body, temp_li)
      }
      ExprKind::Query(sql) => {
        let (text, param_li) = self.sql_spec(sql, body, temp_li)?;
        self.host_eval(text.as_str().to_owned(), param_li, body, temp_li)
      }
      ExprKind::Unary(op, inner) => {
        let inner = self.lower_expr(inner, body, temp_li)?;
        match op {
          UnOp::Plus => Ok(inner),
          UnOp::Neg => Ok(RoutineExpr::Negate(Box::new(inner))),
          UnOp::Not => Ok(RoutineExpr::Not(Box::new(inner))),
        }
      }
      ExprKind::Binary(op, lhs, rhs) => self.lower_binary(*op, lhs, rhs, body, temp_li),
      ExprKind::IsNull(inner, negated) => Ok(RoutineExpr::IsNull {
        expr: Box::new(self.lower_expr(inner, body, temp_li)?),
        negated: *negated,
      }),
      ExprKind::IsTruth(inner, expected, negated) => Ok(RoutineExpr::IsTruth {
        expr: Box::new(self.lower_expr(inner, body, temp_li)?),
        expected: if *expected {
          TruthValue::True
        } else {
          TruthValue::False
        },
        negated: *negated,
      }),
      ExprKind::InList(inner, list, negated) => {
        let value = self.lower_expr(inner, body, temp_li)?;
        let mut combined = None;
        for item in list {
          let item = self.lower_expr(item, body, temp_li)?;
          let test = equal_expr(value.clone(), item);
          combined = Some(match combined {
            Some(prev) => or_expr(prev, test),
            None => test,
          });
        }
        let Some(combined) = combined else {
          return Ok(RoutineExpr::Constant(OwnedDatum::Bool(*negated)));
        };
        Ok(if *negated {
          RoutineExpr::Not(Box::new(combined))
        } else {
          combined
        })
      }
      ExprKind::Between(inner, lo, hi, negated) => {
        let value = self.lower_expr(inner, body, temp_li)?;
        let low = self.lower_expr(lo, body, temp_li)?;
        let high = self.lower_expr(hi, body, temp_li)?;
        let inside = and_expr(ge_expr(value.clone(), low), le_expr(value, high));
        Ok(if *negated {
          RoutineExpr::Not(Box::new(inside))
        } else {
          inside
        })
      }
      ExprKind::Like {
        expr: inner,
        pattern,
        negated,
        case_insensitive,
      } => {
        let value = self.lower_expr(inner, body, temp_li)?;
        let pattern = self.lower_expr(pattern, body, temp_li)?;
        let marker = like_marker(*case_insensitive, *negated);
        self.host_eval_marker(marker, vec![value, pattern], body, temp_li)
      }
      ExprKind::Cast(inner, type_name) => {
        let inner = self.lower_expr(inner, body, temp_li)?;
        self.host_eval(format!("$1::{type_name}"), vec![inner], body, temp_li)
      }
      ExprKind::Case {
        operand,
        when_li,
        else_expr,
      } => {
        let operand = match operand {
          Some(operand) => Some(Box::new(self.lower_expr(operand, body, temp_li)?)),
          None => None,
        };
        let mut compiled = Vec::with_capacity(when_li.len());
        for (cond, result) in when_li {
          let cond = self.lower_expr(cond, body, temp_li)?;
          let result = self.lower_expr(result, body, temp_li)?;
          compiled.push(CaseWhen {
            when: cond,
            then: result,
          });
        }
        let else_expr = match else_expr {
          Some(else_expr) => Some(Box::new(self.lower_expr(else_expr, body, temp_li)?)),
          None => None,
        };
        Ok(RoutineExpr::Case {
          operand,
          when_li: compiled,
          else_expr,
        })
      }
    }
  }

  fn lower_binary(
    &mut self,
    op: BinOp,
    lhs: &ExprAst,
    rhs: &ExprAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    let left_ty = self.ty_of(lhs);
    let right_ty = self.ty_of(rhs);
    let left = self.lower_expr(lhs, body, temp_li)?;
    let right = self.lower_expr(rhs, body, temp_li)?;
    match op {
      BinOp::And => Ok(RoutineExpr::Logical {
        op: LogicalOp::And,
        left: Box::new(left),
        right: Box::new(right),
      }),
      BinOp::Or => Ok(RoutineExpr::Logical {
        op: LogicalOp::Or,
        left: Box::new(left),
        right: Box::new(right),
      }),
      BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
        Ok(RoutineExpr::Compare {
          op: compare_op(op),
          left: Box::new(left),
          right: Box::new(right),
        })
      }
      BinOp::Concat => self.host_eval_marker(concat_marker(), vec![left, right], body, temp_li),
      BinOp::Pow => self.host_eval("$1 ^ $2".to_owned(), vec![left, right], body, temp_li),
      BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Rem => {
        if left_ty.blocks_local_arith() || right_ty.blocks_local_arith() {
          let sql = format!("$1 {} $2", op.sql_text());
          return self.host_eval(sql, vec![left, right], body, temp_li);
        }
        Ok(RoutineExpr::Arithmetic {
          op: arith_op(op),
          left: Box::new(left),
          right: Box::new(right),
        })
      }
    }
  }

  fn ty_of(&self, expr: &ExprAst) -> Ty {
    match &expr.kind {
      ExprKind::Const(value) => ty_of_datum(value),
      ExprKind::Var(name) => self.lookup(name).map_or(Ty::Unknown, |bind| bind.ty),
      ExprKind::Unary(UnOp::Neg | UnOp::Plus, inner) => self.ty_of(inner),
      ExprKind::Unary(UnOp::Not, _) => Ty::Bool,
      ExprKind::Binary(op, lhs, rhs) => match op {
        BinOp::And | BinOp::Or => Ty::Bool,
        BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => Ty::Bool,
        BinOp::Concat => Ty::Text,
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Rem | BinOp::Pow => {
          let left = self.ty_of(lhs);
          let right = self.ty_of(rhs);
          if left.is_numeric() && right.is_numeric() {
            Ty::Numeric
          } else {
            Ty::Unknown
          }
        }
      },
      ExprKind::IsNull(..) | ExprKind::IsTruth(..) => Ty::Bool,
      ExprKind::InList { .. } | ExprKind::Between { .. } | ExprKind::Like { .. } => Ty::Bool,
      ExprKind::Case { when_li, .. } => {
        let mut ty = None;
        for (_, result) in when_li {
          let item = self.ty_of(result);
          ty = Some(match ty {
            None => item,
            Some(prev) if prev == item => prev,
            Some(_) => Ty::Unknown,
          });
        }
        ty.unwrap_or(Ty::Unknown)
      }
      ExprKind::Arg(_)
      | ExprKind::Field(..)
      | ExprKind::Index(..)
      | ExprKind::Call(..)
      | ExprKind::Query(_)
      | ExprKind::Cast(..) => Ty::Unknown,
    }
  }

  /// Emits one host-evaluated scalar into a temporary and returns its read.
  fn host_eval(
    &mut self,
    sql: String,
    arg_li: Vec<RoutineExpr>,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    self.host_eval_marker(host_marker(&sql), arg_li, body, temp_li)
  }

  /// Emits one synthetic-marker evaluation into a temporary.
  pub(super) fn host_eval_marker(
    &mut self,
    marker: String,
    arg_li: Vec<RoutineExpr>,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    let temp = self.fresh_temp(temp_li);
    let source = LocalHipStr::from(marker);
    body.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
      source: SqlSource::Static(source),
      arg_li,
      into_li: vec![RoutinePlace::Variable(temp.clone())],
      strict: false,
    })));
    Ok(RoutineExpr::Variable(temp))
  }
}

fn ty_of_datum(value: &OwnedDatum) -> Ty {
  match value {
    OwnedDatum::Bool(_) => Ty::Bool,
    OwnedDatum::Int1(_)
    | OwnedDatum::Int2(_)
    | OwnedDatum::Int4(_)
    | OwnedDatum::Int8(_)
    | OwnedDatum::Int128(_)
    | OwnedDatum::Uint1(_)
    | OwnedDatum::Uint2(_)
    | OwnedDatum::Uint4(_)
    | OwnedDatum::Uint8(_)
    | OwnedDatum::Uint128(_)
    | OwnedDatum::Float4(_)
    | OwnedDatum::Float8(_)
    | OwnedDatum::Numeric(_)
    | OwnedDatum::Oid(_) => Ty::Numeric,
    OwnedDatum::Text(_) => Ty::Text,
    _ => Ty::Unknown,
  }
}

fn compare_op(op: BinOp) -> CompareOp {
  match op {
    BinOp::Eq => CompareOp::Eq,
    BinOp::Ne => CompareOp::Ne,
    BinOp::Lt => CompareOp::Lt,
    BinOp::Le => CompareOp::Le,
    BinOp::Gt => CompareOp::Gt,
    BinOp::Ge => CompareOp::Ge,
    _ => CompareOp::Eq,
  }
}

fn arith_op(op: BinOp) -> ArithOp {
  match op {
    BinOp::Add => ArithOp::Add,
    BinOp::Sub => ArithOp::Sub,
    BinOp::Mul => ArithOp::Mul,
    BinOp::Div => ArithOp::Div,
    BinOp::Rem => ArithOp::Rem,
    _ => ArithOp::Add,
  }
}

fn ge_expr(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Compare {
    op: CompareOp::Ge,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn le_expr(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Compare {
    op: CompareOp::Le,
    left: Box::new(left),
    right: Box::new(right),
  }
}
