use anydb_base::OwnedDatum;

use super::{
  CaseWhen, CompareOp, EvalPolicy, HostExpr, LogicalOp, MAX_EXPR_DEPTH, RoutineExpr, TruthValue,
  arithmetic, as_i64, bool_operand, compare, field_of, index_of, negate, text_of,
};
use crate::{
  Error, Result,
  scope::{VarScope, VarValue},
};

/// One pending task of the explicit expression evaluation stack.
enum Task<'a> {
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

/// Outcome of one [`ExprInterp::step`] round.
pub(crate) enum Step<'a> {
  /// The whole expression evaluated to this value.
  Done(OwnedDatum),
  /// The engine needs the host to run one operation over evaluated arguments.
  HostNeeded {
    /// Typed operation the host must perform.
    op: &'a super::HostOp,
    /// Arguments evaluated by the engine, in source order.
    arg_li: Vec<OwnedDatum>,
  },
}

/// The crate's single expression evaluation path.
///
/// An explicit task stack interprets one [`RoutineExpr`] tree, so a deeply
/// nested expression never consumes native stack. The pure driver behind
/// [`RoutineExpr::eval_with`](super::RoutineExpr::eval_with) runs this engine
/// until it would need the async host; the routine VM drives the same engine
/// and awaits the host whenever a step reports [`Step::HostNeeded`].
pub(crate) struct ExprInterp<'a> {
  scope: &'a VarScope,
  policy: EvalPolicy,
  host_capable: bool,
  found: bool,
  task_li: Vec<Task<'a>>,
  value_li: Vec<OwnedDatum>,
}

impl<'a> ExprInterp<'a> {
  /// Builds the pure interpreter used by [`RoutineExpr::eval_with`].
  ///
  /// Host expressions and `FOUND` have no meaning without the async host, so
  /// [`Step::HostNeeded`] can never surface on this path.
  pub(crate) fn pure(
    expr: &'a RoutineExpr,
    scope: &'a VarScope,
    policy: EvalPolicy,
    depth: u16,
  ) -> Self {
    Self::new(expr, scope, policy, false, false, depth)
  }

  /// Builds the host-aware interpreter driven by the routine VM.
  pub(crate) fn hosted(
    expr: &'a RoutineExpr,
    scope: &'a VarScope,
    policy: EvalPolicy,
    found: bool,
    depth: u16,
  ) -> Self {
    Self::new(expr, scope, policy, true, found, depth)
  }

  fn new(
    expr: &'a RoutineExpr,
    scope: &'a VarScope,
    policy: EvalPolicy,
    host_capable: bool,
    found: bool,
    depth: u16,
  ) -> Self {
    Self {
      scope,
      policy,
      host_capable,
      found,
      task_li: vec![Task::Eval { expr, depth }],
      value_li: Vec::new(),
    }
  }

  /// Supplies the value of the last pending host operation.
  pub(crate) fn supply(&mut self, value: OwnedDatum) {
    self.value_li.push(value);
  }

  /// Runs pending tasks until a value is ready or the host is needed.
  pub(crate) fn step(&mut self) -> Result<Step<'a>> {
    loop {
      let Some(task) = self.task_li.pop() else {
        return pop_value(&mut self.value_li).map(Step::Done);
      };
      match task {
        Task::Eval { expr, depth } => {
          if depth > MAX_EXPR_DEPTH {
            return Err(Error::DepthLimit);
          }
          let next = depth.saturating_add(1);
          match expr {
            RoutineExpr::Constant(value) => self.value_li.push(value.clone()),
            RoutineExpr::Variable(name) => {
              let value = self
                .scope
                .lookup(name)
                .ok_or_else(|| Error::UndefinedVar(name.clone()))?;
              let scalar = match value {
                VarValue::Null => OwnedDatum::Null,
                other => other.as_scalar().cloned().ok_or(Error::NotScalar)?,
              };
              self.value_li.push(scalar);
            }
            RoutineExpr::HostExpr(host_expr) => {
              if !self.host_capable {
                return Err(Error::HostExprNeedsHost);
              }
              if host_expr.arg_li.is_empty() {
                return Ok(Step::HostNeeded {
                  op: &host_expr.op,
                  arg_li: Vec::new(),
                });
              }
              // Evaluate every argument on the explicit stack before the host
              // runs, so nested host expressions never recurse natively.
              self.task_li.push(Task::HostInvoke { expr: host_expr });
              for arg in host_expr.arg_li.iter().rev() {
                self.task_li.push(Task::Eval {
                  expr: arg,
                  depth: next,
                });
              }
            }
            RoutineExpr::Found => {
              if !self.host_capable {
                return Err(Error::HostExprNeedsHost);
              }
              self.value_li.push(OwnedDatum::Bool(self.found));
            }
            RoutineExpr::Field { base, field } => {
              let value = field_of(self.scope, base, field)?;
              self.value_li.push(value);
            }
            RoutineExpr::Index { index, .. } => {
              self.task_li.push(Task::Combine { expr });
              self.task_li.push(Task::Eval {
                expr: index,
                depth: next,
              });
            }
            RoutineExpr::IsNull { expr: inner, .. }
            | RoutineExpr::IsTruth { expr: inner, .. }
            | RoutineExpr::Negate(inner)
            | RoutineExpr::Not(inner) => {
              self.task_li.push(Task::Combine { expr });
              self.task_li.push(Task::Eval {
                expr: inner,
                depth: next,
              });
            }
            RoutineExpr::Concat { left, right }
            | RoutineExpr::Arithmetic { left, right, .. }
            | RoutineExpr::Compare { left, right, .. } => {
              self.task_li.push(Task::Combine { expr });
              self.task_li.push(Task::Eval {
                expr: right,
                depth: next,
              });
              self.task_li.push(Task::Eval {
                expr: left,
                depth: next,
              });
            }
            RoutineExpr::Logical { op, left, right } => {
              self.task_li.push(Task::LogicalRight {
                op: *op,
                right,
                depth: next,
              });
              self.task_li.push(Task::Eval {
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
                  self.task_li.push(Task::CaseOperand {
                    when_li,
                    else_expr,
                    depth: next,
                  });
                  self.task_li.push(Task::Eval {
                    expr: operand,
                    depth: next,
                  });
                }
                None => self.task_li.push(Task::CaseArm {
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
        Task::HostInvoke { expr } => {
          let arg_cnt = expr.arg_li.len();
          let mut arg_li = Vec::with_capacity(arg_cnt);
          for _ in 0..arg_cnt {
            arg_li.push(pop_value(&mut self.value_li)?);
          }
          arg_li.reverse();
          return Ok(Step::HostNeeded {
            op: &expr.op,
            arg_li,
          });
        }
        Task::Combine { expr } => {
          let value = self.combine(expr)?;
          self.value_li.push(value);
        }
        Task::LogicalRight { op, right, depth } => {
          let left = bool_operand(&pop_value(&mut self.value_li)?, self.policy)?;
          match (op, left) {
            (LogicalOp::And, Some(false)) => self.value_li.push(OwnedDatum::Bool(false)),
            (LogicalOp::Or, Some(true)) => self.value_li.push(OwnedDatum::Bool(true)),
            _ => {
              self.task_li.push(Task::LogicalCombine { op, left });
              self.task_li.push(Task::Eval { expr: right, depth });
            }
          }
        }
        Task::LogicalCombine { op, left } => {
          let right = bool_operand(&pop_value(&mut self.value_li)?, self.policy)?;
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
          self.value_li.push(value);
        }
        Task::CaseOperand {
          when_li,
          else_expr,
          depth,
        } => {
          let operand = Some(pop_value(&mut self.value_li)?);
          self.task_li.push(Task::CaseArm {
            when_li,
            else_expr,
            arm_index: 0,
            operand,
            depth,
          });
        }
        Task::CaseArm {
          when_li,
          else_expr,
          arm_index,
          operand,
          depth,
        } => {
          if arm_index >= when_li.len() {
            match else_expr {
              Some(expr) => self.task_li.push(Task::Eval { expr, depth }),
              None => self.value_li.push(OwnedDatum::Null),
            }
          } else {
            self.task_li.push(Task::CaseCheck {
              when_li,
              else_expr,
              arm_index,
              operand,
              depth,
            });
            self.task_li.push(Task::Eval {
              expr: &when_li[arm_index].when,
              depth,
            });
          }
        }
        Task::CaseCheck {
          when_li,
          else_expr,
          arm_index,
          operand,
          depth,
        } => {
          let when = pop_value(&mut self.value_li)?;
          let matched = match &operand {
            Some(operand) => {
              compare(CompareOp::Eq, operand, &when, self.policy)? == OwnedDatum::Bool(true)
            }
            None => !self.policy.is_null(&when) && matches!(when, OwnedDatum::Bool(true)),
          };
          if matched {
            self.task_li.push(Task::Eval {
              expr: &when_li[arm_index].then,
              depth,
            });
          } else {
            self.task_li.push(Task::CaseArm {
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
  }

  /// Folds the operand values of one unary or binary task.
  fn combine(&mut self, expr: &'a RoutineExpr) -> Result<OwnedDatum> {
    match expr {
      RoutineExpr::Index { base, .. } => {
        let position = as_i64(&pop_value(&mut self.value_li)?)?;
        index_of(self.scope, base, position)
      }
      RoutineExpr::IsNull { negated, .. } => {
        let value = pop_value(&mut self.value_li)?;
        Ok(OwnedDatum::Bool(self.policy.is_null(&value) != *negated))
      }
      RoutineExpr::IsTruth {
        expected, negated, ..
      } => {
        let value = pop_value(&mut self.value_li)?;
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
        Ok(OwnedDatum::Bool((actual == *expected) != *negated))
      }
      RoutineExpr::Negate(_) => negate(&pop_value(&mut self.value_li)?, self.policy),
      RoutineExpr::Not(_) => {
        let value = pop_value(&mut self.value_li)?;
        if self.policy.is_null(&value) {
          Ok(OwnedDatum::Null)
        } else {
          match value {
            OwnedDatum::Bool(flag) => Ok(OwnedDatum::Bool(!flag)),
            _ => Err(Error::NotBoolean),
          }
        }
      }
      RoutineExpr::Concat { .. } => {
        let right = pop_value(&mut self.value_li)?;
        let left = pop_value(&mut self.value_li)?;
        if self.policy.is_null(&left) || self.policy.is_null(&right) {
          return Ok(OwnedDatum::Null);
        }
        let (Some(left), Some(right)) = (text_of(&left), text_of(&right)) else {
          return Err(Error::TypeMismatch);
        };
        let mut out = left;
        out.push_str(right.as_str());
        Ok(OwnedDatum::Text(out))
      }
      RoutineExpr::Arithmetic { op, .. } => {
        let right = pop_value(&mut self.value_li)?;
        let left = pop_value(&mut self.value_li)?;
        arithmetic(*op, left, right, self.policy)
      }
      RoutineExpr::Compare { op, .. } => {
        let right = pop_value(&mut self.value_li)?;
        let left = pop_value(&mut self.value_li)?;
        compare(*op, &left, &right, self.policy)
      }
      // `Combine` is only scheduled for the shapes matched above.
      _ => Err(Error::TypeMismatch),
    }
  }
}

fn pop_value(value_li: &mut Vec<OwnedDatum>) -> Result<OwnedDatum> {
  value_li.pop().ok_or(Error::TypeMismatch)
}
