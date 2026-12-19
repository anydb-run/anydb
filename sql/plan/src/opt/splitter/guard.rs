//! Leakproof and arithmetic-guard proofs for the row-security barrier.

use core::result::Result as CoreResult;

use anydb_expr::FuncId;

use super::*;

/// Whether one binary operator can be evaluated without raising an error.
///
/// This is the conservative `LEAKPROOF` whitelist used in front of a
/// row-security barrier: arithmetic that can overflow or divide by zero,
/// pattern matching, concatenation and every user function stay out.
pub(crate) const fn binary_leakproof(op: BinaryOp) -> bool {
  matches!(
    op,
    BinaryOp::Eq
      | BinaryOp::Ne
      | BinaryOp::Lt
      | BinaryOp::Le
      | BinaryOp::Gt
      | BinaryOp::Ge
      | BinaryOp::BitAnd
      | BinaryOp::BitOr
      | BinaryOp::BitXor
  )
}

/// Whether `expr` is safe to evaluate before a row-security predicate.
pub(crate) fn is_leakproof(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut safe = true;
  visit_expr(plan, root, &mut |_, node| match node {
    ExprNode::Null
    | ExprNode::Bool(_)
    | ExprNode::Int1(_)
    | ExprNode::Uint1(_)
    | ExprNode::Int2(_)
    | ExprNode::Uint2(_)
    | ExprNode::Int4(_)
    | ExprNode::Uint4(_)
    | ExprNode::Int8(_)
    | ExprNode::Uint8(_)
    | ExprNode::Int128(_)
    | ExprNode::Uint128(_)
    | ExprNode::Float4(_)
    | ExprNode::Float8(_)
    | ExprNode::Text(_)
    | ExprNode::Bytea(_)
    | ExprNode::Uuid(_)
    | ExprNode::Column(_) => {}
    ExprNode::SqlUdf(_) => safe = false,
    ExprNode::Param(slot) => {
      // A bound parameter or literal is a pure value, but a subquery or
      // outer reference executes plan or scope machinery that may raise.
      if matches!(
        plan.slot_li.get(*slot as usize),
        Some(Slot::Subquery(_) | Slot::OuterRef(_))
      ) {
        safe = false;
      }
    }
    ExprNode::Unary { op, .. } => {
      if !matches!(
        op,
        UnaryOp::Not
          | UnaryOp::IsNull
          | UnaryOp::IsNotNull
          | UnaryOp::IsTrue
          | UnaryOp::IsFalse
          | UnaryOp::IsUnknown
          | UnaryOp::BitNot
      ) {
        safe = false;
      }
    }
    ExprNode::Binary { op, .. } => safe &= binary_leakproof(*op),
    ExprNode::And(..) | ExprNode::Or(..) => {}
    ExprNode::Not(_) => {}
    ExprNode::IsDistinct { .. } => {}
    // Casts, `CASE`, `COALESCE`, `NULLIF` and every function call may raise.
    ExprNode::Cast { .. }
    | ExprNode::Case { .. }
    | ExprNode::Coalesce(_)
    | ExprNode::NullIf(..)
    | ExprNode::FuncCall { .. } => safe = false,
  });
  safe
}

/// Whether every guard bit is proven by declared types and precisions.
pub(crate) fn guard_satisfied(
  guard: anydb_expr::PushdownGuard,
  plan: &PlanRef<'_>,
  hint: &SchemaHint<'_>,
  root: ExprId,
) -> bool {
  let allowed = PushdownGuard::NON_NAN_FLOAT
    .union(PushdownGuard::SAFE_NUMERIC)
    .union(PushdownGuard::SAFE_INTEGER_ARITH)
    .union(PushdownGuard::SAFE_INTEGER_DIV)
    .union(PushdownGuard::SAFE_FLOAT_ARITH)
    .union(PushdownGuard::SAFE_FLOAT_DIV);
  if !allowed.contains(guard) {
    return false;
  }
  // A subtree folded to an integer constant cannot overflow at run time, so
  // the arithmetic guards only have to constrain column-backed work.
  let constant = plan.expr.fold_i64(root).is_some();
  if guard.contains(PushdownGuard::NON_NAN_FLOAT) && expr_has_float(plan, root, hint) {
    return false;
  }
  if guard.contains(PushdownGuard::SAFE_NUMERIC) && expr_has_unsafe_numeric(plan, root, hint) {
    return false;
  }
  let float_arith = guard.contains(PushdownGuard::SAFE_FLOAT_ARITH)
    || guard.contains(PushdownGuard::SAFE_FLOAT_DIV);
  let int_arith = guard.contains(PushdownGuard::SAFE_INTEGER_ARITH);
  let int_div = guard.contains(PushdownGuard::SAFE_INTEGER_DIV);
  if !constant && expr_has_arith(plan, root) {
    if float_arith {
      return false;
    }
    if (int_arith || int_div) && !integer_ranges_safe(plan, root, hint, int_arith, int_div) {
      return false;
    }
  }
  true
}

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
fn integer_ranges_safe(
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

pub(crate) fn expr_has_arith(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut hit = false;
  visit_expr(plan, root, &mut |_id, node| {
    let arithmetic = match node {
      ExprNode::Unary {
        op: UnaryOp::Neg | UnaryOp::BitNot | UnaryOp::Abs,
        ..
      }
      | ExprNode::Binary {
        op:
          BinaryOp::Add
          | BinaryOp::Sub
          | BinaryOp::Mul
          | BinaryOp::Div
          | BinaryOp::Mod
          | BinaryOp::Shl
          | BinaryOp::Shr,
        ..
      } => true,
      // A narrowing integer cast or any float cast can overflow its target,
      // while a widening integer cast cannot.
      ExprNode::Cast { arg, to, .. } => cast_may_overflow(plan, *arg, *to),
      // Arithmetic and floating-point built-ins can overflow or divide by
      // zero just like the operators above.
      ExprNode::FuncCall { id, .. } => matches!(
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
      ),
      _ => false,
    };
    if arithmetic {
      hit = true;
    }
  });
  hit
}

/// Whether a cast can raise an overflow for some operand value.
///
/// A cast is safe only when the target domain covers the source domain. Equal
/// widths but different signedness still overflow (`uint8 -> int8`), and any
/// float or non-numeric source may produce a non-finite or out-of-range value.
fn cast_may_overflow(plan: &PlanRef<'_>, arg: ExprId, to: SqlType) -> bool {
  let from = plan.expr_ty(arg).sql_type;
  if from == to {
    return false;
  }
  if matches!(to, SqlType::Float4 | SqlType::Float8) {
    return true;
  }
  match (int_domain(from), int_domain(to)) {
    (Some(from), Some(to)) => !domain_contains(to, from),
    // Text, numeric and float sources may be out of range for an integer
    // target, and text may not parse at all.
    (None, Some(_)) => true,
    // Every non-integer target except a total text rendering may raise:
    // numeric can exceed `MyDecimal`, date/time/uuid/etc. can fail to parse,
    // and structured targets validate their input.
    (_, None) => !(is_text_type(to) && (int_domain(from).is_some() || is_text_type(from))),
  }
}

/// Whether `ty` is one of the text storage classes.
const fn is_text_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Char | SqlType::Name
  )
}

/// Inclusive integer domain of one SQL type.
#[derive(Clone, Copy)]
struct IntDomain {
  min: i128,
  max: u128,
}

/// Integer domain of `ty`, or `None` for non-integer types.
const fn int_domain(ty: SqlType) -> Option<IntDomain> {
  Some(match ty {
    SqlType::Int1 => IntDomain {
      min: i8::MIN as i128,
      max: i8::MAX as u128,
    },
    SqlType::Int2 => IntDomain {
      min: i16::MIN as i128,
      max: i16::MAX as u128,
    },
    SqlType::Int4 => IntDomain {
      min: i32::MIN as i128,
      max: i32::MAX as u128,
    },
    SqlType::Int8 => IntDomain {
      min: i64::MIN as i128,
      max: i64::MAX as u128,
    },
    SqlType::Int128 => IntDomain {
      min: i128::MIN,
      max: i128::MAX as u128,
    },
    SqlType::Uint1 => IntDomain {
      min: 0,
      max: u8::MAX as u128,
    },
    SqlType::Uint2 => IntDomain {
      min: 0,
      max: u16::MAX as u128,
    },
    SqlType::Uint4 | SqlType::Oid => IntDomain {
      min: 0,
      max: u32::MAX as u128,
    },
    SqlType::Uint8 => IntDomain {
      min: 0,
      max: u64::MAX as u128,
    },
    SqlType::Uint128 => IntDomain {
      min: 0,
      max: u128::MAX,
    },
    _ => return None,
  })
}

/// Whether `target` can represent every value of `source`.
fn domain_contains(target: IntDomain, source: IntDomain) -> bool {
  target.min <= source.min && target.max >= source.max
}

pub(crate) fn expr_has_float(plan: &PlanRef<'_>, root: ExprId, hint: &SchemaHint<'_>) -> bool {
  let mut has_float = false;
  visit_expr(plan, root, &mut |id, node| {
    // A non-finite literal cannot become NULL inside TiKV, and a column or
    // parameter of a float type can carry a runtime NaN. A derived expression
    // whose output is float (a cast, arithmetic, or function call) can also
    // produce `NaN` or infinity at run time.
    let is_float_type = |ty: Option<SqlType>| matches!(ty, Some(SqlType::Float4 | SqlType::Float8));
    let float = match node {
      ExprNode::Column(slot) => {
        is_float_type(hint.column(*slot).map(|item| item.kind))
          || is_float_type(Some(plan.expr_ty(id).sql_type))
      }
      ExprNode::Param(slot) => {
        is_float_type(hint.param(*slot).map(|item| item.kind))
          || is_float_type(Some(plan.expr_ty(id).sql_type))
      }
      ExprNode::Float4(value) => !value.is_finite(),
      ExprNode::Float8(value) => !value.is_finite(),
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_) => false,
      _ => is_float_type(Some(plan.expr_ty(id).sql_type)),
    };
    if float {
      has_float = true;
    }
  });
  has_float
}

pub(crate) fn expr_has_locale(plan: &PlanRef<'_>, root: ExprId, hint: &SchemaHint<'_>) -> bool {
  let mut has_locale = false;
  visit_expr(plan, root, &mut |_, node| {
    let locale = match node {
      ExprNode::Column(slot) => hint
        .column(*slot)
        .is_some_and(|item| item.collation == CollationHint::Locale),
      ExprNode::Param(slot) => hint
        .param(*slot)
        .is_some_and(|item| item.collation == CollationHint::Locale),
      _ => false,
    };
    if locale {
      has_locale = true;
    }
  });
  has_locale
}

pub(crate) fn expr_has_unsafe_numeric(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint: &SchemaHint<'_>,
) -> bool {
  // Only leaves carry a declared precision, and the slot hints already prove
  // it: a bound decimal literal reaches the hint table through
  // `param_schema_hint`, so the same boundary check serves columns and
  // parameters. A computed `numeric` node has no declared precision, so it can
  // neither prove nor disprove the claim; the operator policy already vetted
  // its operands and product scale.
  let mut unsafe_numeric = false;
  visit_expr(plan, root, &mut |id, node| match node {
    ExprNode::Column(slot) => match hint.column(*slot) {
      Some(item) => unsafe_numeric |= !item.is_numeric_pushable(),
      None => unsafe_numeric |= plan.expr_ty(id).sql_type == SqlType::Numeric,
    },
    ExprNode::Param(slot) => match hint.param(*slot) {
      Some(item) => unsafe_numeric |= !item.is_numeric_pushable(),
      None => unsafe_numeric |= plan.expr_ty(id).sql_type == SqlType::Numeric,
    },
    // A cast to `numeric` carries no declared precision, so its result cannot
    // be proven inside the TiKV `MyDecimal` domain.
    ExprNode::Cast { .. } => {
      unsafe_numeric |= plan.expr_ty(id).sql_type == SqlType::Numeric;
    }
    // Binary arithmetic, unary negation/abs and branch merges propagate their
    // operand bounds, and the pushdown policy already rejects results that do
    // not fit `MyDecimal`.
    ExprNode::Binary {
      op: BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul,
      ..
    }
    | ExprNode::Unary {
      op: UnaryOp::Neg | UnaryOp::Abs,
      ..
    }
    | ExprNode::Case { .. }
    | ExprNode::Coalesce(_)
    | ExprNode::NullIf(..) => {}
    // Any other derived `numeric` value has no declared precision.
    ExprNode::FuncCall {
      id: FuncId::Abs | FuncId::Mod,
      ..
    } => {}
    // Any other derived `numeric` value has no declared precision.
    _ => unsafe_numeric |= plan.expr_ty(id).sql_type == SqlType::Numeric,
  });
  unsafe_numeric
}
