use anydb_base::OwnedDatum;
use anydb_sql_dialect::SqlDialect;

use super::RoutineVm;
use crate::{
  Error, Result,
  expr::{
    CaseWhen, CompareOp, HostExpr, LogicalOp, MAX_EXPR_DEPTH, RoutineExpr, TruthValue, arithmetic,
    as_i64, bool_operand, compare, field_of, index_of, negate, text_of,
  },
  host::RoutineHostSpi,
  scope::VarValue,
};

/// One pending task of the explicit expression evaluation stack.
enum EvalTask<'a> {
  Eval {
    expr: &'a RoutineExpr,
    depth: u16,
  },
  Combine {
    expr: &'a RoutineExpr,
  },
  HostInvoke {
    expr: &'a HostExpr,
  },
  LogicalRight {
    op: LogicalOp,
    right: &'a RoutineExpr,
    depth: u16,
  },
  LogicalCombine {
    op: LogicalOp,
    left: Option<bool>,
  },
  CaseOperand {
    when_li: &'a [CaseWhen],
    else_expr: Option<&'a RoutineExpr>,
    depth: u16,
  },
  CaseArm {
    when_li: &'a [CaseWhen],
    else_expr: Option<&'a RoutineExpr>,
    arm_index: usize,
    operand: Option<OwnedDatum>,
    depth: u16,
  },
  CaseCheck {
    when_li: &'a [CaseWhen],
    else_expr: Option<&'a RoutineExpr>,
    arm_index: usize,
    operand: Option<OwnedDatum>,
    depth: u16,
  },
}

impl<H: RoutineHostSpi, D: SqlDialect> RoutineVm<H, D> {
  /// Evaluates one scalar expression, awaiting the host for embedded SQL.
  ///
  /// Evaluation uses an explicit task stack so a deeply nested expression
  /// never consumes native stack and host expressions may appear anywhere.
  pub(super) async fn eval_value(&mut self, expr: &RoutineExpr) -> Result<OwnedDatum> {
    let mut task_li = Vec::new();
    task_li.push(EvalTask::Eval { expr, depth: 0 });
    let mut value_li = Vec::new();
    while let Some(task) = task_li.pop() {
      match task {
        EvalTask::Eval { expr, depth } => {
          if depth > MAX_EXPR_DEPTH {
            return Err(Error::DepthLimit);
          }
          let next = depth.saturating_add(1);
          match expr {
            RoutineExpr::Constant(value) => value_li.push(value.clone()),
            RoutineExpr::Variable(name) => {
              let Some(value) = self.scope.lookup(name) else {
                return Err(Error::UndefinedVar(name.clone()));
              };
              let scalar = match value {
                VarValue::Null => OwnedDatum::Null,
                other => other.as_scalar().cloned().ok_or(Error::NotScalar)?,
              };
              value_li.push(scalar);
            }
            RoutineExpr::HostExpr(host_expr) => {
              if host_expr.arg_li.is_empty() {
                let value = self.host.eval_host_op(&host_expr.op, &[]).await?;
                value_li.push(value);
              } else {
                // Evaluate every argument on the explicit stack before the
                // host runs, so nested host expressions never recurse natively.
                task_li.push(EvalTask::HostInvoke { expr: host_expr });
                for arg in host_expr.arg_li.iter().rev() {
                  task_li.push(EvalTask::Eval {
                    expr: arg,
                    depth: next,
                  });
                }
              }
            }
            RoutineExpr::Found => value_li.push(OwnedDatum::Bool(self.found)),
            RoutineExpr::Field { base, field } => {
              value_li.push(field_of(&self.scope, base, field)?);
            }
            RoutineExpr::Index { index, .. } => {
              task_li.push(EvalTask::Combine { expr });
              task_li.push(EvalTask::Eval {
                expr: index,
                depth: next,
              });
            }
            RoutineExpr::IsNull { expr: inner, .. }
            | RoutineExpr::IsTruth { expr: inner, .. }
            | RoutineExpr::Negate(inner)
            | RoutineExpr::Not(inner) => {
              task_li.push(EvalTask::Combine { expr });
              task_li.push(EvalTask::Eval {
                expr: inner,
                depth: next,
              });
            }
            RoutineExpr::Concat { left, right }
            | RoutineExpr::Arithmetic { left, right, .. }
            | RoutineExpr::Compare { left, right, .. } => {
              task_li.push(EvalTask::Combine { expr });
              task_li.push(EvalTask::Eval {
                expr: right,
                depth: next,
              });
              task_li.push(EvalTask::Eval {
                expr: left,
                depth: next,
              });
            }
            RoutineExpr::Logical { op, left, right } => {
              task_li.push(EvalTask::LogicalRight {
                op: *op,
                right,
                depth: next,
              });
              task_li.push(EvalTask::Eval {
                expr: left,
                depth: next,
              });
            }
            RoutineExpr::Case {
              operand,
              when_li,
              else_expr,
            } => {
              let else_expr = else_expr.as_deref();
              match operand {
                Some(operand) => {
                  task_li.push(EvalTask::CaseOperand {
                    when_li,
                    else_expr,
                    depth: next,
                  });
                  task_li.push(EvalTask::Eval {
                    expr: operand,
                    depth: next,
                  });
                }
                None => task_li.push(EvalTask::CaseArm {
                  when_li,
                  else_expr,
                  arm_index: 0,
                  operand: None,
                  depth: next,
                }),
              }
            }
          }
        }
        EvalTask::HostInvoke { expr } => {
          let arg_cnt = expr.arg_li.len();
          let mut arg_li = Vec::with_capacity(arg_cnt);
          for _ in 0..arg_cnt {
            arg_li.push(pop_value(&mut value_li)?);
          }
          arg_li.reverse();
          let value = self.host.eval_host_op(&expr.op, &arg_li).await?;
          value_li.push(value);
        }
        EvalTask::Combine { expr } => {
          let value = match expr {
            RoutineExpr::Index { base, .. } => {
              let position = as_i64(&pop_value(&mut value_li)?)?;
              index_of(&self.scope, base, position)?
            }
            RoutineExpr::IsNull { negated, .. } => {
              OwnedDatum::Bool(self.policy.is_null(&pop_value(&mut value_li)?) != *negated)
            }
            RoutineExpr::IsTruth {
              expected, negated, ..
            } => {
              let value = pop_value(&mut value_li)?;
              let actual = if self.policy.is_null(&value) {
                TruthValue::Unknown
              } else {
                match value {
                  OwnedDatum::Bool(flag) => {
                    if flag {
                      TruthValue::True
                    } else {
                      TruthValue::False
                    }
                  }
                  _ => return Err(Error::NotBoolean),
                }
              };
              OwnedDatum::Bool((actual == *expected) != *negated)
            }
            RoutineExpr::Negate(_) => negate(&pop_value(&mut value_li)?, self.policy)?,
            RoutineExpr::Not(_) => {
              let value = pop_value(&mut value_li)?;
              if self.policy.is_null(&value) {
                OwnedDatum::Null
              } else {
                match value {
                  OwnedDatum::Bool(flag) => OwnedDatum::Bool(!flag),
                  _ => return Err(Error::NotBoolean),
                }
              }
            }
            RoutineExpr::Concat { .. } => {
              let right = pop_value(&mut value_li)?;
              let left = pop_value(&mut value_li)?;
              if self.policy.is_null(&left) || self.policy.is_null(&right) {
                OwnedDatum::Null
              } else {
                let (Some(left), Some(right)) = (text_of(&left), text_of(&right)) else {
                  return Err(Error::TypeMismatch);
                };
                let mut out = left;
                out.push_str(right.as_str());
                OwnedDatum::Text(out)
              }
            }
            RoutineExpr::Arithmetic { op, .. } => {
              let right = pop_value(&mut value_li)?;
              let left = pop_value(&mut value_li)?;
              arithmetic(*op, left, right, self.policy)?
            }
            RoutineExpr::Compare { op, .. } => {
              let right = pop_value(&mut value_li)?;
              let left = pop_value(&mut value_li)?;
              compare(*op, &left, &right, self.policy)?
            }
            _ => return Err(Error::TypeMismatch),
          };
          value_li.push(value);
        }
        EvalTask::LogicalRight { op, right, depth } => {
          let left = bool_operand(&pop_value(&mut value_li)?, self.policy)?;
          match (op, left) {
            (LogicalOp::And, Some(false)) => value_li.push(OwnedDatum::Bool(false)),
            (LogicalOp::Or, Some(true)) => value_li.push(OwnedDatum::Bool(true)),
            _ => {
              task_li.push(EvalTask::LogicalCombine { op, left });
              task_li.push(EvalTask::Eval { expr: right, depth });
            }
          }
        }
        EvalTask::LogicalCombine { op, left } => {
          let right = bool_operand(&pop_value(&mut value_li)?, self.policy)?;
          let value = match (op, left, right) {
            (LogicalOp::And, Some(false), _) => OwnedDatum::Bool(false),
            (LogicalOp::Or, Some(true), _) => OwnedDatum::Bool(true),
            (LogicalOp::And, Some(true), Some(flag)) => OwnedDatum::Bool(flag),
            (LogicalOp::Or, Some(false), Some(flag)) => OwnedDatum::Bool(flag),
            (LogicalOp::And, None, Some(false)) | (LogicalOp::Or, None, Some(true)) => {
              OwnedDatum::Bool(op == LogicalOp::Or)
            }
            _ => OwnedDatum::Null,
          };
          value_li.push(value);
        }
        EvalTask::CaseOperand {
          when_li,
          else_expr,
          depth,
        } => {
          let operand = Some(pop_value(&mut value_li)?);
          task_li.push(EvalTask::CaseArm {
            when_li,
            else_expr,
            arm_index: 0,
            operand,
            depth,
          });
        }
        EvalTask::CaseArm {
          when_li,
          else_expr,
          arm_index,
          operand,
          depth,
        } => {
          if arm_index >= when_li.len() {
            match else_expr {
              Some(expr) => task_li.push(EvalTask::Eval { expr, depth }),
              None => value_li.push(OwnedDatum::Null),
            }
          } else {
            task_li.push(EvalTask::CaseCheck {
              when_li,
              else_expr,
              arm_index,
              operand,
              depth,
            });
            task_li.push(EvalTask::Eval {
              expr: &when_li[arm_index].when,
              depth,
            });
          }
        }
        EvalTask::CaseCheck {
          when_li,
          else_expr,
          arm_index,
          operand,
          depth,
        } => {
          let when = pop_value(&mut value_li)?;
          let matched = match &operand {
            Some(operand) => {
              compare(CompareOp::Eq, operand, &when, self.policy)? == OwnedDatum::Bool(true)
            }
            None => !self.policy.is_null(&when) && matches!(when, OwnedDatum::Bool(true)),
          };
          if matched {
            task_li.push(EvalTask::Eval {
              expr: &when_li[arm_index].then,
              depth,
            });
          } else {
            task_li.push(EvalTask::CaseArm {
              when_li,
              else_expr,
              arm_index: arm_index + 1,
              operand,
              depth,
            });
          }
        }
      }
    }
    pop_value(&mut value_li)
  }

  pub(super) async fn eval_arg_li(&mut self, arg_li: &[RoutineExpr]) -> Result<Vec<OwnedDatum>> {
    let mut out = Vec::with_capacity(arg_li.len());
    for expr in arg_li {
      out.push(self.eval_value(expr).await?);
    }
    Ok(out)
  }

  pub(super) async fn eval_condition(&mut self, condition: &RoutineExpr) -> Result<bool> {
    let value = self.eval_value(condition).await?;
    if self.policy.is_null(&value) {
      return Ok(false);
    }
    match value {
      OwnedDatum::Bool(flag) => Ok(flag),
      _ => Err(Error::NotBoolean),
    }
  }
}

fn pop_value(value_li: &mut Vec<OwnedDatum>) -> Result<OwnedDatum> {
  value_li.pop().ok_or(Error::TypeMismatch)
}
