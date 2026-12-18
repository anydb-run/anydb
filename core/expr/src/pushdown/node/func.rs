//! Built-in function classification.

use core::ops::Range;

use anydb_base::SqlType;
use smallvec::SmallVec;

use super::{
  super::{
    CollationHint, PushdownGuard, TiKvPushdownPolicy,
    kind::{
      comparison_class, is_float, is_integer, is_text, merge_bound, merge_collation, merge_kind,
      same_integer_sign,
    },
  },
  NodeInfo, child_info, neg_abs_policy,
};
use crate::{
  eval::EvalPolicy,
  func::FuncId,
  ir::{ExprId, ExprIr, ExprNode},
};

/// Facts for a built-in function call.
pub(super) fn func_info(
  id: FuncId,
  arg_li: Range<u32>,
  ir: &ExprIr<'_>,
  memo: &[Option<NodeInfo>],
  eval_policy: EvalPolicy,
) -> NodeInfo {
  let mut base = TiKvPushdownPolicy::ExactPushable;
  let mut collation = CollationHint::C;
  let mut numeric_prec = None;
  let mut numeric_scale = None;
  let mut prec_seen = false;
  let mut scale_seen = false;
  let mut arg_info_li: SmallVec<[NodeInfo; 8]> = SmallVec::new();
  if let Some(arg_li) = ir.arg_slice(arg_li.clone()) {
    for expr_id in arg_li {
      let child = child_info(memo, *expr_id);
      arg_info_li.push(child);
      base = base.merge(child.policy);
      collation = merge_collation(collation, child.collation);
      numeric_prec = merge_bound(numeric_prec, child.numeric_prec, child.kind, &mut prec_seen);
      numeric_scale = merge_bound(
        numeric_scale,
        child.numeric_scale,
        child.kind,
        &mut scale_seen,
      );
    }
  }
  let substring_ok = !matches!(id, FuncId::Substr | FuncId::Substring)
    || substring_args_exact(&arg_info_li, eval_policy, ir, arg_li);
  let (policy, kind) = func_class(id, &arg_info_li, base, collation, eval_policy, substring_ok);
  NodeInfo {
    policy,
    kind: Some(kind),
    collation,
    numeric_prec,
    numeric_scale,
    // A function result can end in an unescaped `\`, so a LIKE pattern built
    // from it must stay local.
    tail_escape: true,
  }
}

/// Classifies one built-in with the facts of its arguments.
fn func_class(
  id: FuncId,
  arg_li: &[NodeInfo],
  base: TiKvPushdownPolicy,
  collation: CollationHint,
  eval_policy: EvalPolicy,
  substring_ok: bool,
) -> (TiKvPushdownPolicy, SqlType) {
  let local = TiKvPushdownPolicy::LocalOnly;
  if is_vector_func(id) {
    if !vector_arg_ok(id, arg_li) {
      return (local, id.signature().ret);
    }
    return (base.merge(vector_guard(id)), id.signature().ret);
  }
  match id {
    FuncId::Like => {
      let safe = arg_li.len() == 2
        && arg_li.iter().all(|info| is_text(info.kind))
        && collation == CollationHint::C
        && arg_li.get(1).is_none_or(|info| !info.tail_escape)
        && !eval_policy.empty_str_is_null;
      (if safe { base } else { local }, SqlType::Bool)
    }
    // TiKV 9 has no case-insensitive `LikeSig` equivalent.
    FuncId::LikeInsensitive => (local, SqlType::Bool),
    // `concat` skips NULL, while TiKV's `Concat` propagates it.
    FuncId::Concat => (local, SqlType::Text),
    FuncId::Abs => {
      let Some(child) = arg_li.first().copied() else {
        return (local, SqlType::AnyElement);
      };
      let kind = child.kind.unwrap_or(SqlType::AnyElement);
      // `abs` keeps the operand type; NULL input stays NULL on both sides.
      let policy = if eval_policy.overflow_saturate {
        local
      } else {
        neg_abs_policy(child, base)
      };
      (policy, kind)
    }
    // TiKV skips NULL operands instead of propagating them.
    FuncId::Greatest | FuncId::Least => (local, SqlType::AnyElement),
    FuncId::Mod => mod_policy(arg_li, base, eval_policy),
    // `ceil`, `ceiling`, `floor` and one-argument `round` map exactly onto
    // TiKV's real signatures. `trunc` needs a second scale argument, and the
    // remaining math built-ins disagree on domain errors or return types.
    FuncId::Ceil | FuncId::Ceiling | FuncId::Floor | FuncId::Round => math_policy(arg_li, base),
    FuncId::Trunc
    | FuncId::Sqrt
    | FuncId::Exp
    | FuncId::Log10
    | FuncId::Sign
    | FuncId::Power
    | FuncId::Pow => (local, SqlType::Float8),
    // TiKV `BitLength` takes bytes and returns byte length times eight, which
    // matches the local octet semantics for text and bytea.
    FuncId::BitLength => {
      let safe = arg_li.len() == 1
        && arg_li
          .first()
          .is_some_and(|info| is_text(info.kind) || info.kind == Some(SqlType::Bytea));
      (if safe { base } else { local }, SqlType::Int4)
    }
    // The byte-wise TiKV variants fold ASCII only, which is exactly what the C
    // collation does; any locale-aware folding must stay local.
    FuncId::Lower | FuncId::Upper => {
      let safe = arg_li.len() == 1
        && arg_li.first().is_some_and(|info| is_text(info.kind))
        && collation == CollationHint::C
        && !eval_policy.empty_str_is_null;
      (if safe { base } else { local }, SqlType::Text)
    }
    // `length` and its aliases count characters, matching TiKV's UTF-8
    // `CharLengthUtf8`; an empty string cannot become `NULL`.
    FuncId::Length | FuncId::CharLength | FuncId::CharacterLength => {
      let safe = arg_li.len() == 1
        && arg_li.first().is_some_and(|info| is_text(info.kind))
        && !eval_policy.empty_str_is_null;
      (if safe { base } else { local }, SqlType::Int4)
    }
    // `octet_length` counts bytes and accepts both text and binary strings.
    FuncId::OctetLength => {
      let safe = arg_li.len() == 1
        && arg_li.first().is_some_and(|info| match info.kind {
          Some(SqlType::Bytea) => true,
          kind => is_text(kind) && !eval_policy.empty_str_is_null,
        });
      (if safe { base } else { local }, SqlType::Int4)
    }
    // PostgreSQL clamps a negative start differently from MySQL, so only a
    // positive literal start with a non-negative literal length is exact.
    FuncId::Substr | FuncId::Substring => (if substring_ok { base } else { local }, SqlType::Text),
    // `position` and `strpos` locate a byte substring under the C collation.
    FuncId::Position | FuncId::Strpos => {
      let safe = arg_li.len() == 2
        && arg_li.iter().all(|info| is_text(info.kind))
        && collation == CollationHint::C
        && !eval_policy.empty_str_is_null;
      (if safe { base } else { local }, SqlType::Int4)
    }
    // `crc32` hashes the same bytes, but TiKV returns a signed 64-bit value
    // while the local result is `int4`, so the signatures do not match.
    FuncId::Crc32 => (local, SqlType::Int4),
    // TiKV 9 exposes no `date_trunc` scalar signature, and its `extract`
    // returns an integer for MySQL units while PostgreSQL returns `numeric`
    // with timezone-aware epochs and ISO fields, so both stay local.
    FuncId::DateTrunc
    | FuncId::DateTruncTs
    | FuncId::DateTruncTz
    | FuncId::DateTruncInterval
    | FuncId::DatePart
    | FuncId::DatePartTs
    | FuncId::Extract
    | FuncId::ExtractTs => (local, id.signature().ret),
    _ => (local, id.signature().ret),
  }
}

/// Whether `substr`/`substring` arguments stay inside the PostgreSQL domain.
///
/// TiKV follows MySQL, where a negative start counts from the end and a
/// negative length is accepted; PostgreSQL clamps the start and rejects a
/// negative length. Only constant arguments inside the shared domain are exact.
fn substring_args_exact(
  arg_li: &[NodeInfo],
  eval_policy: EvalPolicy,
  ir: &ExprIr<'_>,
  arg_range: Range<u32>,
) -> bool {
  if eval_policy.empty_str_is_null
    || !matches!(arg_li.len(), 2 | 3)
    || !arg_li.first().is_some_and(|info| is_text(info.kind))
  {
    return false;
  }
  let Some(arg_id_li) = ir.arg_slice(arg_range) else {
    return false;
  };
  let Some(start) = arg_id_li.get(1).and_then(|id| int_literal_value(ir, *id)) else {
    return false;
  };
  if start < 1 {
    return false;
  }
  match arg_id_li.get(2) {
    Some(len_id) => int_literal_value(ir, *len_id).is_some_and(|len| len >= 0),
    None => true,
  }
}

/// Integer value of a literal node, looking through a widening cast.
fn int_literal_value(ir: &ExprIr<'_>, id: ExprId) -> Option<i64> {
  match ir.node(id)? {
    ExprNode::Int1(value) => Some(i64::from(*value)),
    ExprNode::Int2(value) => Some(i64::from(*value)),
    ExprNode::Int4(value) => Some(i64::from(*value)),
    ExprNode::Int8(value) => Some(*value),
    ExprNode::Uint1(value) => Some(i64::from(*value)),
    ExprNode::Uint2(value) => Some(i64::from(*value)),
    ExprNode::Uint4(value) => Some(i64::from(*value)),
    ExprNode::Uint8(value) => i64::try_from(*value).ok(),
    ExprNode::Cast { arg, .. } => int_literal_value(ir, *arg),
    _ => None,
  }
}

/// Whether `id` is one of the vector distance built-ins.
fn is_vector_func(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::VecL1Distance
      | FuncId::VecL2Distance
      | FuncId::VecCosineDistance
      | FuncId::VecNegativeInnerProduct
      | FuncId::VecL2Norm
      | FuncId::VecDims
  )
}

/// Whether every vector argument has the exact expected arity and type.
fn vector_arg_ok(id: FuncId, arg_li: &[NodeInfo]) -> bool {
  arg_li.len() == id.signature().arg_li.len()
    && arg_li.iter().all(|info| info.kind == Some(SqlType::Vector))
}

/// Guard required by one vector built-in.
fn vector_guard(id: FuncId) -> TiKvPushdownPolicy {
  match id {
    // `f32` accumulation can overflow to infinity even for finite inputs, and
    // TiKV maps a non-finite `f64` result to SQL `NULL`.
    FuncId::VecL1Distance | FuncId::VecL2Distance | FuncId::VecNegativeInnerProduct => {
      TiKvPushdownPolicy::GuardPushable(PushdownGuard::SAFE_FLOAT_ARITH)
    }
    FuncId::VecCosineDistance => TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::NON_ZERO_VECTOR | PushdownGuard::SAFE_FLOAT_ARITH,
    ),
    // `f64` accumulation cannot overflow for representable dimensions.
    _ => TiKvPushdownPolicy::ExactPushable,
  }
}

/// Policy for `mod(a, b)`.
fn mod_policy(
  arg_li: &[NodeInfo],
  base: TiKvPushdownPolicy,
  eval_policy: EvalPolicy,
) -> (TiKvPushdownPolicy, SqlType) {
  let [left, right] = arg_li else {
    return (TiKvPushdownPolicy::LocalOnly, SqlType::AnyElement);
  };
  // Overflow and division by zero follow the host dialect policy.
  if eval_policy.overflow_saturate {
    return (TiKvPushdownPolicy::LocalOnly, SqlType::AnyElement);
  }
  let kind = merge_kind(left.kind, right.kind).unwrap_or(SqlType::AnyElement);
  // TiKV picks one typed signature from the first operand, so both operands
  // must share a comparison class.
  if comparison_class(left.kind).is_none()
    || comparison_class(left.kind) != comparison_class(right.kind)
  {
    return (TiKvPushdownPolicy::LocalOnly, kind);
  }
  if is_float(Some(kind)) {
    // PostgreSQL has no floating-point modulo overload.
    return (TiKvPushdownPolicy::LocalOnly, kind);
  }
  if kind == SqlType::Numeric {
    // TiKV turns a division-by-zero into a warning that yields NULL, so only
    // a dialect with the same NULL semantics may push a `numeric` remainder.
    return if eval_policy.div_by_zero_null && left.numeric_safe() && right.numeric_safe() {
      (
        base.merge(TiKvPushdownPolicy::GuardPushable(
          PushdownGuard::SAFE_NUMERIC,
        )),
        kind,
      )
    } else {
      (TiKvPushdownPolicy::LocalOnly, kind)
    };
  }
  if eval_policy.div_by_zero_null {
    return (TiKvPushdownPolicy::LocalOnly, kind);
  }
  if is_integer(left.kind) && is_integer(right.kind) && same_integer_sign(left.kind, right.kind) {
    return (
      base.merge(TiKvPushdownPolicy::GuardPushable(
        PushdownGuard::SAFE_INTEGER_DIV | PushdownGuard::SAFE_INTEGER_ARITH,
      )),
      kind,
    );
  }
  (TiKvPushdownPolicy::LocalOnly, kind)
}

/// Policy for the float-only math built-ins with an exact TiKV signature.
fn math_policy(arg_li: &[NodeInfo], base: TiKvPushdownPolicy) -> (TiKvPushdownPolicy, SqlType) {
  // Every TiKV signature here takes exactly one real operand. `round` with a
  // scale argument uses a different TiKV signature and stays local.
  if arg_li.len() != 1 || !arg_li.iter().all(|info| is_float(info.kind)) {
    return (TiKvPushdownPolicy::LocalOnly, SqlType::Float8);
  }
  (
    base.merge(TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::NON_NAN_FLOAT | PushdownGuard::SAFE_FLOAT_ARITH,
    )),
    SqlType::Float8,
  )
}
