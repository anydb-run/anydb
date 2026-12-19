//! Predicate, arithmetic and cast classification.

use anydb_base::SqlType;

use super::{
  super::{
    CollationHint, PushdownGuard, TiKvPushdownPolicy,
    kind::{
      CompareClass, MAX_TIKV_NUMERIC_SCALE, class_compatible, comparison_class, integer_digits,
      integer_fits_f64, is_float, is_integer, is_text, is_unsigned_integer, merge_collation,
      merge_kind, numeric_result_safe, same_integer_sign,
    },
  },
  NodeInfo,
};
use crate::{eval::EvalPolicy, ir::BinaryOp};

/// Facts for a binary operator.
pub(super) fn binary_info(
  op: BinaryOp,
  left: NodeInfo,
  right: NodeInfo,
  eval_policy: EvalPolicy,
) -> NodeInfo {
  let base = left.policy.merge(right.policy);
  let mut info = NodeInfo {
    policy: base,
    kind: Some(op.result_kind(left.kind, right.kind)),
    collation: merge_collation(left.collation, right.collation),
    numeric_prec: None,
    numeric_scale: None,
    // A `||` result can end in an unescaped LIKE escape character even when
    // both operands are literals, so it is never assumed escape-free.
    tail_escape: matches!(op, BinaryOp::Concat),
  };
  if base == TiKvPushdownPolicy::LocalOnly {
    return info;
  }
  let (policy, kind) = match op {
    BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => (
      equality_policy(left, right, base, eval_policy),
      Some(SqlType::Bool),
    ),
    BinaryOp::Like => {
      let safe = is_text(left.kind)
        && is_text(right.kind)
        && info.collation == CollationHint::C
        && !right.tail_escape
        && !eval_policy.empty_str_is_null;
      let policy = if safe {
        base
      } else {
        TiKvPushdownPolicy::LocalOnly
      };
      (policy, Some(SqlType::Bool))
    }
    BinaryOp::LikeInsensitive
    | BinaryOp::SimilarTo
    | BinaryOp::RegexMatch
    | BinaryOp::RegexMatchInsensitive => (TiKvPushdownPolicy::LocalOnly, Some(SqlType::Bool)),
    BinaryOp::Concat => {
      let safe = is_text(left.kind)
        && is_text(right.kind)
        && !eval_policy.empty_str_is_null
        && eval_policy.concat_null_propagates;
      let policy = if safe {
        base
      } else {
        TiKvPushdownPolicy::LocalOnly
      };
      (policy, Some(SqlType::Text))
    }
    BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor => {
      // TiKV converts both sides to `u64`; signed operands therefore disagree.
      let policy = if is_unsigned_integer(left.kind) && is_unsigned_integer(right.kind) {
        base
      } else {
        TiKvPushdownPolicy::LocalOnly
      };
      (policy, Some(op.result_kind(left.kind, right.kind)))
    }
    // MySQL shifts truncate and shift unsigned, unlike PostgreSQL's
    // width-preserving, sign-extending shifts.
    BinaryOp::Shl | BinaryOp::Shr => (
      TiKvPushdownPolicy::LocalOnly,
      Some(op.result_kind(left.kind, right.kind)),
    ),
    BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul => {
      arithmetic_info(op, base, left, right, eval_policy)
    }
    BinaryOp::Mod if is_float(left.kind) || is_float(right.kind) => (
      TiKvPushdownPolicy::LocalOnly,
      Some(op.result_kind(left.kind, right.kind)),
    ),
    BinaryOp::Div | BinaryOp::Mod => {
      let policy = div_mod_policy(left, right, base, eval_policy);
      (policy, Some(op.result_kind(left.kind, right.kind)))
    }
  };
  info.policy = policy;
  info.kind = Some(kind.unwrap_or_else(|| op.result_kind(left.kind, right.kind)));
  if matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul)
    && info.kind == Some(SqlType::Numeric)
  {
    match numeric_arith_bounds(op, left, right) {
      Some((prec, scale)) => {
        info.numeric_prec = Some(prec);
        info.numeric_scale = Some(scale);
        if !numeric_result_safe(prec, scale) {
          info.policy = TiKvPushdownPolicy::LocalOnly;
        }
      }
      None => info.policy = TiKvPushdownPolicy::LocalOnly,
    }
  }
  info
}

impl BinaryOp {
  /// Inferred result type from operand types.
  #[inline]
  fn result_kind(self, left: Option<SqlType>, right: Option<SqlType>) -> SqlType {
    match self {
      Self::Eq
      | Self::Ne
      | Self::Lt
      | Self::Le
      | Self::Gt
      | Self::Ge
      | Self::Like
      | Self::LikeInsensitive
      | Self::SimilarTo
      | Self::RegexMatch
      | Self::RegexMatchInsensitive => SqlType::Bool,
      Self::Concat => SqlType::Text,
      _ => match (left, right) {
        (Some(left), Some(right)) => merge_kind(Some(left), Some(right)).unwrap_or(left),
        (Some(kind), None) | (None, Some(kind)) => kind,
        (None, None) => SqlType::Bool,
      },
    }
  }
}

/// Facts for `+`, `-` and `*`.
fn arithmetic_info(
  op: BinaryOp,
  base: TiKvPushdownPolicy,
  left: NodeInfo,
  right: NodeInfo,
  eval_policy: EvalPolicy,
) -> (TiKvPushdownPolicy, Option<SqlType>) {
  // A saturating overflow policy disagrees with TiKV's wrap/error behaviour,
  // so arithmetic must stay local.
  if eval_policy.overflow_saturate {
    return (TiKvPushdownPolicy::LocalOnly, None);
  }
  if is_float(left.kind) || is_float(right.kind) {
    // TiKV evaluates every `Real` operation as `f64`; PostgreSQL rounds a
    // `float4 op float4` result back to `float4` and reports overflow, so that
    // pair cannot be pushed. Any `float8` operand keeps the wider result.
    if left.kind == Some(SqlType::Float4) && right.kind == Some(SqlType::Float4) {
      return (TiKvPushdownPolicy::LocalOnly, None);
    }
    if !(widens_f64(left.kind) && widens_f64(right.kind)) {
      return (TiKvPushdownPolicy::LocalOnly, None);
    }
    return (
      base.merge(TiKvPushdownPolicy::GuardPushable(
        PushdownGuard::NON_NAN_FLOAT | PushdownGuard::SAFE_FLOAT_ARITH,
      )),
      Some(SqlType::Float8),
    );
  }
  if left.kind == Some(SqlType::Numeric) || right.kind == Some(SqlType::Numeric) {
    let policy = if widens_numeric(left.kind)
      && widens_numeric(right.kind)
      && left.numeric_safe()
      && right.numeric_safe()
      && (op != BinaryOp::Mul || mul_scale_safe(left, right))
    {
      base.merge(TiKvPushdownPolicy::GuardPushable(
        PushdownGuard::SAFE_NUMERIC,
      ))
    } else {
      TiKvPushdownPolicy::LocalOnly
    };
    return (policy, Some(SqlType::Numeric));
  }
  if is_integer(left.kind) && is_integer(right.kind) && same_integer_sign(left.kind, right.kind) {
    return (
      base.merge(TiKvPushdownPolicy::GuardPushable(
        PushdownGuard::SAFE_INTEGER_ARITH,
      )),
      Some(op.result_kind(left.kind, right.kind)),
    );
  }
  (TiKvPushdownPolicy::LocalOnly, None)
}

/// Whether a `numeric` product keeps its result scale inside the TiKV limit.
///
/// Integer and untyped operands contribute no fractional digits; a `numeric`
/// operand without a known scale is treated as unbounded and cannot pass.
fn mul_scale_safe(left: NodeInfo, right: NodeInfo) -> bool {
  let bound = |info: NodeInfo| match info.kind {
    Some(SqlType::Numeric) => info.numeric_scale.unwrap_or(u16::MAX),
    _ => 0,
  };
  bound(left).saturating_add(bound(right)) <= MAX_TIKV_NUMERIC_SCALE
}

/// Decimal bounds of one `numeric` arithmetic operand.
///
/// Integer operands carry no fractional digits and are bounded by the
/// decimal digits of their declared width. An untyped `NULL` contributes
/// zero digits and does not widen the other operand.
fn numeric_operand_bounds(info: NodeInfo) -> Option<(u16, u16)> {
  match info.kind {
    Some(SqlType::Numeric) => Some((info.numeric_prec?, info.numeric_scale?)),
    Some(kind) => integer_digits(kind).map(|digits| (digits, 0)),
    None => Some((0, 0)),
  }
}

/// Result precision and scale of `+`, `-` or `*` over bound operands.
fn numeric_arith_bounds(op: BinaryOp, left: NodeInfo, right: NodeInfo) -> Option<(u16, u16)> {
  let (left_prec, left_scale) = numeric_operand_bounds(left)?;
  let (right_prec, right_scale) = numeric_operand_bounds(right)?;
  let left_int = left_prec.checked_sub(left_scale)?;
  let right_int = right_prec.checked_sub(right_scale)?;
  let (int, scale) = match op {
    BinaryOp::Add | BinaryOp::Sub => (
      left_int.max(right_int).checked_add(1)?,
      left_scale.max(right_scale),
    ),
    BinaryOp::Mul => (
      left_int.checked_add(right_int)?,
      left_scale.checked_add(right_scale)?,
    ),
    _ => return None,
  };
  Some((int.checked_add(scale)?, scale))
}

/// Policy for `/` and `%`.
fn div_mod_policy(
  left: NodeInfo,
  right: NodeInfo,
  base: TiKvPushdownPolicy,
  eval_policy: EvalPolicy,
) -> TiKvPushdownPolicy {
  // Overflow and division by zero follow the host dialect policy, not TiKV's
  // NULL-mapping evaluator.
  if eval_policy.overflow_saturate {
    return TiKvPushdownPolicy::LocalOnly;
  }
  if is_float(left.kind) || is_float(right.kind) {
    let narrow_real = left.kind == Some(SqlType::Float4) && right.kind == Some(SqlType::Float4);
    if eval_policy.div_by_zero_null
      || narrow_real
      || !(widens_f64(left.kind) && widens_f64(right.kind))
    {
      return TiKvPushdownPolicy::LocalOnly;
    }
    return base.merge(TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::NON_NAN_FLOAT
        | PushdownGuard::SAFE_FLOAT_DIV
        | PushdownGuard::SAFE_FLOAT_ARITH,
    ));
  }
  if left.kind == Some(SqlType::Numeric) || right.kind == Some(SqlType::Numeric) {
    // TiKV raises a division-by-zero warning that yields NULL, so a `numeric`
    // quotient or remainder may only be pushed when the dialect expects NULL
    // and both operands stay inside `MyDecimal` precision.
    return if eval_policy.div_by_zero_null
      && widens_numeric(left.kind)
      && widens_numeric(right.kind)
      && left.numeric_safe()
      && right.numeric_safe()
    {
      base.merge(TiKvPushdownPolicy::GuardPushable(
        PushdownGuard::SAFE_NUMERIC,
      ))
    } else {
      TiKvPushdownPolicy::LocalOnly
    };
  }
  if eval_policy.div_by_zero_null {
    return TiKvPushdownPolicy::LocalOnly;
  }
  if is_integer(left.kind) && is_integer(right.kind) && same_integer_sign(left.kind, right.kind) {
    return base.merge(TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::SAFE_INTEGER_DIV | PushdownGuard::SAFE_INTEGER_ARITH,
    ));
  }
  TiKvPushdownPolicy::LocalOnly
}

/// Whether two values compare exactly after TiKV widens one to `f64`.
fn mixed_numeric_compatible(left: NodeInfo, right: NodeInfo) -> bool {
  match (left.kind, right.kind) {
    (Some(left), Some(right)) => {
      (is_integer(Some(left)) && integer_fits_f64(left) && is_float(Some(right)))
        || (is_float(Some(left)) && is_integer(Some(right)) && integer_fits_f64(right))
    }
    _ => false,
  }
}

/// Whether a value widens to `f64` without losing precision.
fn widens_f64(kind: Option<SqlType>) -> bool {
  match kind {
    None => true,
    Some(kind) if is_integer(Some(kind)) => integer_fits_f64(kind),
    Some(kind) => is_float(Some(kind)),
  }
}

/// Whether a value widens exactly into `numeric`.
fn widens_numeric(kind: Option<SqlType>) -> bool {
  kind.is_none() || kind == Some(SqlType::Numeric) || is_integer(kind)
}

/// Whether a cast target honours a PostgreSQL type modifier.
fn affects_cast_type_mod(to: SqlType) -> bool {
  matches!(
    to,
    SqlType::Varchar
      | SqlType::Char
      | SqlType::Bpchar
      | SqlType::Bit
      | SqlType::VarBit
      | SqlType::Numeric
  )
}

/// Facts for a cast.
///
/// TiPB scalar functions carry no PostgreSQL type modifier, so a cast whose
/// result depends on one can never be reproduced by the coprocessor.
pub(super) fn cast_policy(
  to: SqlType,
  type_mod: i32,
  child: NodeInfo,
  eval_policy: EvalPolicy,
) -> TiKvPushdownPolicy {
  let base = child.policy;
  if base == TiKvPushdownPolicy::LocalOnly {
    return base;
  }
  if type_mod >= 0 && affects_cast_type_mod(to) {
    return TiKvPushdownPolicy::LocalOnly;
  }
  // The saturating overflow policy changes integer cast results, which TiKV
  // cannot reproduce.
  if eval_policy.overflow_saturate {
    return TiKvPushdownPolicy::LocalOnly;
  }
  if child.kind == Some(to) {
    return base;
  }
  if is_text(Some(to)) {
    // Oracle turns an empty result into NULL, and only integer and string
    // sources render identically inside the coprocessor.
    if eval_policy.empty_str_is_null {
      return TiKvPushdownPolicy::LocalOnly;
    }
    return if is_integer(child.kind) || is_text(child.kind) {
      base
    } else {
      TiKvPushdownPolicy::LocalOnly
    };
  }
  if is_integer(Some(to)) {
    return if is_integer(child.kind) && same_integer_sign(child.kind, Some(to)) {
      base.merge(TiKvPushdownPolicy::GuardPushable(
        PushdownGuard::SAFE_INTEGER_ARITH,
      ))
    } else {
      // Float/numeric rounding, ties and overflow differ from TiKV.
      TiKvPushdownPolicy::LocalOnly
    };
  }
  if is_float(Some(to)) {
    // TiKV evaluates `Cast*AsReal` in `f64` and never rounds the result back
    // to `f32`; the identity cast was handled above, so every remaining
    // narrowing or widening cast into `float4` stays local.
    if to == SqlType::Float4 {
      return TiKvPushdownPolicy::LocalOnly;
    }
    return match child.kind {
      // A 32-bit-or-narrower integer is exact in `f64`; a 64-bit integer can
      // lose precision, so it stays local.
      Some(kind) if is_float(Some(kind)) || integer_fits_f64(kind) => {
        base.merge(TiKvPushdownPolicy::GuardPushable(
          PushdownGuard::NON_NAN_FLOAT | PushdownGuard::SAFE_FLOAT_ARITH,
        ))
      }
      Some(SqlType::Numeric) if child.numeric_safe() => {
        base.merge(TiKvPushdownPolicy::GuardPushable(
          PushdownGuard::NON_NAN_FLOAT
            | PushdownGuard::SAFE_FLOAT_ARITH
            | PushdownGuard::SAFE_NUMERIC,
        ))
      }
      _ => TiKvPushdownPolicy::LocalOnly,
    };
  }
  if to == SqlType::Numeric {
    return match child.kind {
      Some(SqlType::Numeric) if child.numeric_safe() => base.merge(
        TiKvPushdownPolicy::GuardPushable(PushdownGuard::SAFE_NUMERIC),
      ),
      Some(kind) if is_integer(Some(kind)) => base.merge(TiKvPushdownPolicy::GuardPushable(
        PushdownGuard::SAFE_NUMERIC,
      )),
      _ => TiKvPushdownPolicy::LocalOnly,
    };
  }
  TiKvPushdownPolicy::LocalOnly
}

/// Equality-family guards shared by `=`, `IS DISTINCT FROM` and `NULLIF`.
pub(super) fn equality_policy(
  left: NodeInfo,
  right: NodeInfo,
  base: TiKvPushdownPolicy,
  eval_policy: EvalPolicy,
) -> TiKvPushdownPolicy {
  // A `NULL` literal is class-agnostic only for types TiKV can compare at all;
  // `NULL = vector_col` must stay local because no `NullEq*` signature exists.
  let left_null = left.kind.is_none() && !left.policy.is_local();
  let right_null = right.kind.is_none() && !right.policy.is_local();
  let left_class = comparison_class(left.kind);
  let right_class = comparison_class(right.kind);
  let same_class = match (left_null, right_null) {
    (true, true) => true,
    (true, false) => right_class.is_some(),
    (false, true) => left_class.is_some(),
    (false, false) => {
      class_compatible(left_class, right_class) || mixed_numeric_compatible(left, right)
    }
  };
  if !same_class || !left.numeric_safe() || !right.numeric_safe() {
    return TiKvPushdownPolicy::LocalOnly;
  }
  let collation = merge_collation(left.collation, right.collation);
  if (left_class == Some(CompareClass::Text) || right_class == Some(CompareClass::Text))
    && (collation == CollationHint::Locale || eval_policy.empty_str_is_null)
  {
    return TiKvPushdownPolicy::LocalOnly;
  }
  if is_float(left.kind) || is_float(right.kind) {
    return base.merge(TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::NON_NAN_FLOAT,
    ));
  }
  base
}
