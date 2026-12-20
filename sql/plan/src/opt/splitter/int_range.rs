//! Conservative integer interval proofs for pushdown arithmetic guards.

use core::result::Result as CoreResult;

use anydb_expr::FuncId;

use super::{guard::int_domain, *};

/// Inclusive range of one non-null integer value.
#[derive(Clone, Copy)]
struct IntRange {
  min: i128,
  max: i128,
}

/// What is known about the integer value produced by one expression node.
#[derive(Clone, Copy)]
enum IntFacts {
  /// The node can produce any value inside this range.
  Range(IntRange),
  /// The node always yields `NULL`, so no arithmetic can overflow.
  Empty,
  /// The node is not a proven integer range but contains no unsafe arithmetic.
  Other,
  /// The node contains integer arithmetic the guard could not prove safe.
  Bad,
}

fn type_int_range(ty: SqlType) -> Option<IntRange> {
  let domain = int_domain(ty)?;
  let max = i128::try_from(domain.max).ok()?;
  Some(IntRange {
    min: domain.min,
    max,
  })
}

fn range_fits(ty: SqlType, range: IntRange) -> bool {
  type_int_range(ty).is_some_and(|domain| domain.min <= range.min && domain.max >= range.max)
}

fn is_arithmetic_func(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::Abs
      | FuncId::Mod
      | FuncId::Ceil
      | FuncId::Ceiling
      | FuncId::Floor
      | FuncId::Round
      | FuncId::Trunc
      | FuncId::Sqrt
      | FuncId::Exp
      | FuncId::Log10
      | FuncId::Sign
      | FuncId::Power
      | FuncId::Pow
      | FuncId::Ln
      | FuncId::Log
      | FuncId::WidthBucket
  )
}

fn child_facts(memo: &[Option<IntFacts>], id: ExprId) -> IntFacts {
  match memo.get(id.index()).copied().flatten() {
    Some(facts) => facts,
    None => IntFacts::Bad,
  }
}

fn push_expr_children(plan: &PlanRef<'_>, node: &ExprNode, out: &mut Vec<ExprId>) {
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      out.push(*arg);
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      out.push(*left);
      out.push(*right);
    }
    ExprNode::Case { when_li, default } => {
      push_range(out, plan, when_li.clone());
      out.push(*default);
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      push_range(out, plan, range.clone());
    }
    _ => {}
  }
}

/// Result of proving both operand intervals against a binary operator.
///
/// `Err(())` marks an operand whose range cannot be proven; `Ok(None)` marks an
/// empty range that makes the comparison constant.
type RangeProof = CoreResult<Option<(IntRange, IntRange)>, ()>;

fn binary_int_ranges(left: IntFacts, right: IntFacts) -> RangeProof {
  if matches!(left, IntFacts::Bad) || matches!(right, IntFacts::Bad) {
    return Err(());
  }
  if matches!(left, IntFacts::Empty) || matches!(right, IntFacts::Empty) {
    return Ok(None);
  }
  match (left, right) {
    (IntFacts::Range(left), IntFacts::Range(right)) => Ok(Some((left, right))),
    _ => Err(()),
  }
}

/// Proves every integer arithmetic node in `root` cannot overflow, divide by
/// zero or lose a narrow result width before the expression crosses into TiKV.
pub(super) fn integer_ranges_safe(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint: &SchemaHint<'_>,
  allow_arith: bool,
  allow_div: bool,
) -> bool {
  let node_len = plan.expr.node_li().len();
  if !root.is_valid(node_len) {
    return false;
  }
  let mut memo: Vec<Option<IntFacts>> = vec![None; node_len];
  let mut state = vec![0u8; node_len];
  let mut stack = vec![(root, false)];
  let mut child_li = Vec::new();
  while let Some((id, expanded)) = stack.pop() {
    if !id.is_valid(node_len) {
      return false;
    }
    let index = id.index();
    if state[index] == 2 {
      continue;
    }
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    if !expanded {
      if state[index] == 1 {
        return false;
      }
      state[index] = 1;
      stack.push((id, true));
      child_li.clear();
      push_expr_children(plan, node, &mut child_li);
      for &child in child_li.iter().rev() {
        if !child.is_valid(node_len) || state[child.index()] == 1 {
          return false;
        }
        if state[child.index()] == 0 {
          stack.push((child, false));
        }
      }
      continue;
    }
    let facts = match node {
      ExprNode::Null => IntFacts::Empty,
      ExprNode::Int1(value) => IntFacts::Range(IntRange {
        min: *value as i128,
        max: *value as i128,
      }),
      ExprNode::Int2(value) => IntFacts::Range(IntRange {
        min: *value as i128,
        max: *value as i128,
      }),
      ExprNode::Int4(value) => IntFacts::Range(IntRange {
        min: *value as i128,
        max: *value as i128,
      }),
      ExprNode::Int8(value) => IntFacts::Range(IntRange {
        min: *value as i128,
        max: *value as i128,
      }),
      ExprNode::Int128(value) => IntFacts::Range(IntRange {
        min: value.get(),
        max: value.get(),
      }),
      ExprNode::Uint1(value) => IntFacts::Range(IntRange {
        min: *value as i128,
        max: *value as i128,
      }),
      ExprNode::Uint2(value) => IntFacts::Range(IntRange {
        min: *value as i128,
        max: *value as i128,
      }),
      ExprNode::Uint4(value) => IntFacts::Range(IntRange {
        min: *value as i128,
        max: *value as i128,
      }),
      ExprNode::Uint8(value) => IntFacts::Range(IntRange {
        min: i128::from(*value),
        max: i128::from(*value),
      }),
      ExprNode::Uint128(_) => IntFacts::Other,
      ExprNode::Column(slot) => {
        let kind = hint
          .column(*slot)
          .map(|column| column.kind)
          .unwrap_or_else(|| plan.expr_ty(id).sql_type);
        match type_int_range(kind) {
          Some(range) => IntFacts::Range(range),
          None => IntFacts::Other,
        }
      }
      ExprNode::Param(slot) => match hint.param_value(*slot) {
        Some(ParamValue::Int(value)) => IntFacts::Range(IntRange {
          min: value as i128,
          max: value as i128,
        }),
        Some(ParamValue::Uint(value)) => IntFacts::Range(IntRange {
          min: i128::from(value),
          max: i128::from(value),
        }),
        _ => IntFacts::Other,
      },
      ExprNode::Unary { op, arg } => {
        let child = child_facts(&memo, *arg);
        if matches!(child, IntFacts::Bad) {
          IntFacts::Bad
        } else {
          match op {
            UnaryOp::Neg | UnaryOp::Abs => {
              if !allow_arith {
                IntFacts::Bad
              } else if matches!(child, IntFacts::Empty) {
                IntFacts::Empty
              } else if let IntFacts::Range(range) = child {
                let result = match op {
                  UnaryOp::Neg => range
                    .max
                    .checked_neg()
                    .zip(range.min.checked_neg())
                    .map(|(min, max)| IntRange { min, max }),
                  UnaryOp::Abs if range.min == i128::MIN => None,
                  UnaryOp::Abs if range.min >= 0 => Some(range),
                  UnaryOp::Abs if range.max <= 0 => range
                    .max
                    .checked_neg()
                    .zip(range.min.checked_neg())
                    .map(|(min, max)| IntRange { min, max }),
                  UnaryOp::Abs => Some(IntRange {
                    min: 0,
                    max: range.max.max(range.min.checked_neg().unwrap_or(i128::MAX)),
                  }),
                  _ => None,
                };
                match result {
                  Some(result) if range_fits(plan.expr_ty(id).sql_type, result) => {
                    IntFacts::Range(result)
                  }
                  _ => IntFacts::Bad,
                }
              } else {
                IntFacts::Bad
              }
            }
            UnaryOp::BitNot => IntFacts::Bad,
            _ => IntFacts::Other,
          }
        }
      }
      ExprNode::Binary { op, left, right } => {
        let left = child_facts(&memo, *left);
        let right = child_facts(&memo, *right);
        match op {
          BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul => {
            if !allow_arith {
              IntFacts::Bad
            } else {
              match binary_int_ranges(left, right) {
                Err(()) => IntFacts::Bad,
                Ok(None) => IntFacts::Empty,
                Ok(Some((left, right))) => {
                  let range = match op {
                    BinaryOp::Add => left
                      .min
                      .checked_add(right.min)
                      .zip(left.max.checked_add(right.max)),
                    BinaryOp::Sub => left
                      .min
                      .checked_sub(right.max)
                      .zip(left.max.checked_sub(right.min)),
                    BinaryOp::Mul => {
                      let candidates = [
                        left.min.checked_mul(right.min),
                        left.min.checked_mul(right.max),
                        left.max.checked_mul(right.min),
                        left.max.checked_mul(right.max),
                      ];
                      let mut min = i128::MAX;
                      let mut max = i128::MIN;
                      for value in candidates {
                        match value {
                          Some(value) => {
                            min = min.min(value);
                            max = max.max(value);
                          }
                          None => {
                            min = i128::MAX;
                            max = i128::MIN;
                            break;
                          }
                        }
                      }
                      (min <= max).then_some((min, max))
                    }
                    _ => None,
                  };
                  match range {
                    Some((min, max)) => {
                      let range = IntRange { min, max };
                      if range_fits(plan.expr_ty(id).sql_type, range) {
                        IntFacts::Range(range)
                      } else {
                        IntFacts::Bad
                      }
                    }
                    None => IntFacts::Bad,
                  }
                }
              }
            }
          }
          BinaryOp::Div | BinaryOp::Mod => {
            if !allow_div {
              IntFacts::Bad
            } else {
              match binary_int_ranges(left, right) {
                Err(()) => IntFacts::Bad,
                Ok(None) => IntFacts::Empty,
                Ok(Some((left, right))) => {
                  let result = type_int_range(plan.expr_ty(id).sql_type);
                  match result {
                    Some(result_domain) => {
                      let divisor_zero = right.min <= 0 && right.max >= 0;
                      let min_neg_one =
                        left.min <= result_domain.min && right.min <= -1 && right.max >= -1;
                      if divisor_zero || min_neg_one {
                        IntFacts::Bad
                      } else {
                        IntFacts::Range(result_domain)
                      }
                    }
                    None => IntFacts::Bad,
                  }
                }
              }
            }
          }
          BinaryOp::Shl | BinaryOp::Shr => IntFacts::Bad,
          _ => {
            if matches!(left, IntFacts::Bad) || matches!(right, IntFacts::Bad) {
              IntFacts::Bad
            } else {
              IntFacts::Other
            }
          }
        }
      }
      ExprNode::Cast { arg, to, .. } => {
        let child = child_facts(&memo, *arg);
        if matches!(child, IntFacts::Bad) {
          IntFacts::Bad
        } else if type_int_range(*to).is_some() {
          if !allow_arith {
            IntFacts::Bad
          } else {
            match child {
              IntFacts::Empty => IntFacts::Empty,
              IntFacts::Range(range) if range_fits(*to, range) => IntFacts::Range(range),
              _ => IntFacts::Bad,
            }
          }
        } else {
          IntFacts::Other
        }
      }
      ExprNode::FuncCall { id: func, arg_li } => {
        let Some(arg_li) = plan.expr.arg_slice(arg_li.clone()) else {
          return false;
        };
        if arg_li
          .iter()
          .any(|arg| matches!(child_facts(&memo, *arg), IntFacts::Bad))
          || is_arithmetic_func(*func)
        {
          IntFacts::Bad
        } else {
          IntFacts::Other
        }
      }
      ExprNode::Case { when_li, default } => {
        let Some(when_li) = plan.expr.arg_slice(when_li.clone()) else {
          return false;
        };
        if when_li
          .iter()
          .any(|arg| matches!(child_facts(&memo, *arg), IntFacts::Bad))
          || matches!(child_facts(&memo, *default), IntFacts::Bad)
        {
          IntFacts::Bad
        } else {
          IntFacts::Other
        }
      }
      ExprNode::Coalesce(range) => {
        let Some(arg_li) = plan.expr.arg_slice(range.clone()) else {
          return false;
        };
        if arg_li
          .iter()
          .any(|arg| matches!(child_facts(&memo, *arg), IntFacts::Bad))
        {
          IntFacts::Bad
        } else {
          IntFacts::Other
        }
      }
      ExprNode::NullIf(left, right) | ExprNode::IsDistinct { left, right, .. } => {
        if matches!(child_facts(&memo, *left), IntFacts::Bad)
          || matches!(child_facts(&memo, *right), IntFacts::Bad)
        {
          IntFacts::Bad
        } else {
          IntFacts::Other
        }
      }
      ExprNode::And(left, right) | ExprNode::Or(left, right) => {
        if matches!(child_facts(&memo, *left), IntFacts::Bad)
          || matches!(child_facts(&memo, *right), IntFacts::Bad)
        {
          IntFacts::Bad
        } else {
          IntFacts::Other
        }
      }
      ExprNode::Not(arg) => {
        if matches!(child_facts(&memo, *arg), IntFacts::Bad) {
          IntFacts::Bad
        } else {
          IntFacts::Other
        }
      }
      ExprNode::Bool(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::SqlUdf(_) => IntFacts::Other,
    };
    memo[index] = Some(facts);
    state[index] = 2;
  }
  !matches!(memo[root.index()], Some(IntFacts::Bad) | None)
}

