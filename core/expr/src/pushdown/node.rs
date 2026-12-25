//! Per-node pushdown classification.
//!
//! `evaluate` runs after every child of a node has been memoized, so it can
//! decide a subtree in constant time while keeping the traversal in
//! [`super::is_tikv_pushable`] free of recursion.

use core::ops::Range;

use anydb_base::SqlType;

use super::{
  CollationHint, ColumnHint, ParamValue, PushdownGuard, SchemaHint, TiKvPushdownPolicy,
  kind::{
    CompareClass, column_supported, comparison_class, integer_fits_f64, is_float, is_integer,
    is_text, is_unsigned_integer, merge_bound, merge_collation, merge_kind, numeric_bound_safe,
    scalar_supported,
  },
};
use crate::{
  eval::EvalPolicy,
  ir::{ExprId, ExprIr, ExprNode, UnaryOp},
};

mod func;
mod op;

use func::func_info;
pub use func::{date_trunc_ts_unit_micro, extract_ts_unit_spec};
use op::{binary_info, cast_policy, equality_policy};

/// Static facts computed for one IR node.
#[derive(Debug, Clone, Copy)]
pub(super) struct NodeInfo {
  /// Pushdown decision for the subtree rooted here.
  pub(super) policy: TiKvPushdownPolicy,
  /// Inferred result type.
  pub(super) kind: Option<SqlType>,
  /// Strongest text collation among the operands.
  pub(super) collation: CollationHint,
  /// Known `numeric` precision, where `None` means unbounded.
  pub(super) numeric_prec: Option<u16>,
  /// Known `numeric` scale, where `None` means unbounded.
  pub(super) numeric_scale: Option<u16>,
  /// Whether a text literal ends in an unescaped LIKE escape character.
  pub(super) tail_escape: bool,
}

impl NodeInfo {
  /// Fallback for a malformed or untyped subtree.
  pub(super) const LOCAL: Self = Self {
    policy: TiKvPushdownPolicy::LocalOnly,
    kind: None,
    collation: CollationHint::C,
    numeric_prec: None,
    numeric_scale: None,
    tail_escape: false,
  };

  /// A leaf with an inferred type.
  const fn leaf(kind: Option<SqlType>, policy: TiKvPushdownPolicy) -> Self {
    Self {
      policy,
      kind,
      collation: CollationHint::C,
      numeric_prec: None,
      numeric_scale: None,
      tail_escape: false,
    }
  }

  /// Whether a `numeric` operand stays inside the TiKV decimal domain.
  fn numeric_safe(self) -> bool {
    match self.kind {
      Some(SqlType::Numeric) => numeric_bound_safe(self.numeric_prec, self.numeric_scale),
      _ => true,
    }
  }
}

/// Evaluates one node after its children have been memoized.
pub(super) fn evaluate(
  node: &ExprNode,
  ir: &ExprIr<'_>,
  memo: &[Option<NodeInfo>],
  hint: &SchemaHint<'_>,
  eval_policy: EvalPolicy,
) -> NodeInfo {
  match node {
    ExprNode::Null => NodeInfo::leaf(None, TiKvPushdownPolicy::ExactPushable),
    ExprNode::Bool(_) => NodeInfo::leaf(Some(SqlType::Bool), TiKvPushdownPolicy::ExactPushable),
    ExprNode::Int1(_) => int_leaf(SqlType::Int1),
    ExprNode::Uint1(_) => int_leaf(SqlType::Uint1),
    ExprNode::Int2(_) => int_leaf(SqlType::Int2),
    ExprNode::Uint2(_) => int_leaf(SqlType::Uint2),
    ExprNode::Int4(_) => int_leaf(SqlType::Int4),
    ExprNode::Uint4(_) => int_leaf(SqlType::Uint4),
    ExprNode::Int8(_) => int_leaf(SqlType::Int8),
    ExprNode::Uint8(_) => int_leaf(SqlType::Uint8),
    // `Int128`/`Uint128` and unsubstituted parameters have no TiPB literal
    // form in the coprocessor compiler, so they must never reach a DAG plan
    // even when their schema facts are fully known.
    ExprNode::Int128(_) => local_leaf(SqlType::Int128),
    ExprNode::Uint128(_) => local_leaf(SqlType::Uint128),
    ExprNode::Float4(value) => float_leaf(SqlType::Float4, f64::from(*value)),
    ExprNode::Float8(value) => float_leaf(SqlType::Float8, *value),
    ExprNode::Text(text) => {
      let mut info = NodeInfo::leaf(Some(SqlType::Text), TiKvPushdownPolicy::ExactPushable);
      info.tail_escape = has_tail_escape(text);
      if eval_policy.empty_str_is_null && text.is_empty() {
        info.policy = TiKvPushdownPolicy::LocalOnly;
      }
      info
    }
    ExprNode::Bytea(_) => NodeInfo::leaf(Some(SqlType::Bytea), TiKvPushdownPolicy::ExactPushable),
    // UUID values are encoded as opaque blobs, which TiKV compares exactly.
    ExprNode::Uuid(_) => NodeInfo::leaf(Some(SqlType::Uuid), TiKvPushdownPolicy::ExactPushable),
    ExprNode::Column(slot) => column_info(hint.column(*slot), eval_policy),
    ExprNode::Param(slot) => param_info(hint.param(*slot), hint.param_value(*slot), eval_policy),
    ExprNode::Unary { op, arg } => unary_info(*op, child_info(memo, *arg), eval_policy),
    ExprNode::Binary { op, left, right } => binary_info(
      *op,
      child_info(memo, *left),
      child_info(memo, *right),
      eval_policy,
    ),
    ExprNode::And(left, right) => logic_info(child_info(memo, *left), child_info(memo, *right)),
    ExprNode::Or(left, right) => logic_info(child_info(memo, *left), child_info(memo, *right)),
    ExprNode::Not(arg) => {
      let child = child_info(memo, *arg);
      if bool_operand(child.kind) {
        predicate_info(child.policy)
      } else {
        local_bool()
      }
    }
    ExprNode::IsDistinct { left, right, .. } => {
      let left = child_info(memo, *left);
      let right = child_info(memo, *right);
      let base = left.policy.merge(right.policy);
      predicate_info(equality_policy(left, right, base, eval_policy))
    }
    ExprNode::Case { when_li, default } => {
      case_info(when_li.clone(), *default, ir, memo, eval_policy)
    }
    ExprNode::Coalesce(range) => coalesce_info(range.clone(), ir, memo, eval_policy),
    ExprNode::NullIf(left, right) => {
      let left = child_info(memo, *left);
      let right = child_info(memo, *right);
      let base = left.policy.merge(right.policy);
      NodeInfo {
        policy: equality_policy(left, right, base, eval_policy),
        kind: left.kind,
        collation: merge_collation(left.collation, right.collation),
        numeric_prec: left.numeric_prec,
        numeric_scale: left.numeric_scale,
        tail_escape: true,
      }
    }
    ExprNode::Cast { arg, to, type_mod } => {
      let child = child_info(memo, *arg);
      let policy = cast_policy(*to, *type_mod, child, eval_policy);
      let numeric = *to == SqlType::Numeric;
      NodeInfo {
        policy,
        kind: Some(*to),
        collation: if is_text(Some(*to)) {
          child.collation
        } else {
          CollationHint::C
        },
        numeric_prec: if numeric { child.numeric_prec } else { None },
        numeric_scale: if numeric { child.numeric_scale } else { None },
        tail_escape: true,
      }
    }
    ExprNode::FuncCall { id, arg_li } => {
      func_info(*id, arg_li.clone(), ir, memo, hint, eval_policy)
    }
    // A user routine runs in the local engine: its body is not available to
    // the coprocessor, so the whole subtree stays local.
    ExprNode::SqlUdf(_) => NodeInfo::leaf(None, TiKvPushdownPolicy::LocalOnly),
  }
}

/// Reads memoized child facts, defaulting to local-only on a malformed edge.
pub(super) fn child_info(memo: &[Option<NodeInfo>], id: ExprId) -> NodeInfo {
  memo
    .get(id.index())
    .and_then(|info| *info)
    .unwrap_or(NodeInfo::LOCAL)
}

/// Facts for a `CASE` node.
fn case_info(
  when_li: Range<u32>,
  default: ExprId,
  ir: &ExprIr<'_>,
  memo: &[Option<NodeInfo>],
  eval_policy: EvalPolicy,
) -> NodeInfo {
  let Some(arg_li) = ir.arg_slice(when_li.clone()) else {
    return NodeInfo::LOCAL;
  };
  if arg_li.len() % 2 != 0 {
    return NodeInfo::LOCAL;
  }
  let mut policy = TiKvPushdownPolicy::ExactPushable;
  for (index, id) in arg_li.iter().enumerate() {
    let child = child_info(memo, *id);
    // Every WHEN arm must be boolean; TiKV has no implicit coercion.
    if index % 2 == 0 && !bool_operand(child.kind) {
      return NodeInfo::LOCAL;
    }
    policy = policy.merge(child.policy);
  }
  let mut kind = None;
  let mut collation = CollationHint::C;
  let mut numeric_prec = None;
  let mut numeric_scale = None;
  let mut prec_seen = false;
  let mut scale_seen = false;
  for pair in arg_li.as_chunks::<2>().0 {
    let then = child_info(memo, pair[1]);
    let Some(merged) = merge_branch_kind(kind, then.kind) else {
      return NodeInfo::LOCAL;
    };
    kind = merged;
    collation = merge_collation(collation, then.collation);
    numeric_prec = merge_bound(numeric_prec, then.numeric_prec, then.kind, &mut prec_seen);
    numeric_scale = merge_bound(
      numeric_scale,
      then.numeric_scale,
      then.kind,
      &mut scale_seen,
    );
  }
  let fallback = child_info(memo, default);
  policy = policy.merge(fallback.policy);
  let Some(merged) = merge_branch_kind(kind, fallback.kind) else {
    return NodeInfo::LOCAL;
  };
  kind = merged;
  collation = merge_collation(collation, fallback.collation);
  numeric_prec = merge_bound(
    numeric_prec,
    fallback.numeric_prec,
    fallback.kind,
    &mut prec_seen,
  );
  numeric_scale = merge_bound(
    numeric_scale,
    fallback.numeric_scale,
    fallback.kind,
    &mut scale_seen,
  );
  let policy = result_policy(policy, kind, numeric_prec, numeric_scale, eval_policy);
  NodeInfo {
    policy,
    kind,
    collation,
    numeric_prec,
    numeric_scale,
    tail_escape: true,
  }
}

/// Facts for a `COALESCE` node.
fn coalesce_info(
  range: Range<u32>,
  ir: &ExprIr<'_>,
  memo: &[Option<NodeInfo>],
  eval_policy: EvalPolicy,
) -> NodeInfo {
  let Some(arg_li) = ir.arg_slice(range) else {
    return NodeInfo::LOCAL;
  };
  if arg_li.is_empty() {
    return NodeInfo::LOCAL;
  }
  let mut policy = TiKvPushdownPolicy::ExactPushable;
  let mut kind = None;
  let mut collation = CollationHint::C;
  let mut numeric_prec = None;
  let mut numeric_scale = None;
  let mut prec_seen = false;
  let mut scale_seen = false;
  for id in arg_li {
    let child = child_info(memo, *id);
    policy = policy.merge(child.policy);
    let Some(merged) = merge_branch_kind(kind, child.kind) else {
      return NodeInfo::LOCAL;
    };
    kind = merged;
    collation = merge_collation(collation, child.collation);
    numeric_prec = merge_bound(numeric_prec, child.numeric_prec, child.kind, &mut prec_seen);
    numeric_scale = merge_bound(
      numeric_scale,
      child.numeric_scale,
      child.kind,
      &mut scale_seen,
    );
  }
  let policy = result_policy(policy, kind, numeric_prec, numeric_scale, eval_policy);
  NodeInfo {
    policy,
    kind,
    collation,
    numeric_prec,
    numeric_scale,
    tail_escape: true,
  }
}

/// Merges one `CASE`/`COALESCE` branch type.
///
/// TiKV compares and returns every branch through one signature, so all
/// non-`NULL` branches must share a comparison class. A mixed integer/float
/// branch is exact only when the integer side is representable in `f64`.
fn merge_branch_kind(acc: Option<SqlType>, next: Option<SqlType>) -> Option<Option<SqlType>> {
  match (acc, next) {
    (None, next) => Some(next),
    (acc, None) => Some(acc),
    (Some(left), Some(right)) if left == right => Some(Some(left)),
    (Some(left), Some(right)) => {
      let left_class = comparison_class(Some(left))?;
      let right_class = comparison_class(Some(right))?;
      if left_class == right_class {
        return if left_class == CompareClass::Text {
          Some(Some(SqlType::Text))
        } else {
          merge_kind(Some(left), Some(right)).map(Some)
        };
      }
      if is_float(Some(left)) && is_integer(Some(right)) && integer_fits_f64(right) {
        return Some(Some(SqlType::Float8));
      }
      if is_integer(Some(left)) && is_float(Some(right)) && integer_fits_f64(left) {
        return Some(Some(SqlType::Float8));
      }
      None
    }
  }
}

/// Rejects a result type TiKV cannot emit and adds the finite-float guard.
fn result_policy(
  policy: TiKvPushdownPolicy,
  kind: Option<SqlType>,
  numeric_prec: Option<u16>,
  numeric_scale: Option<u16>,
  eval_policy: EvalPolicy,
) -> TiKvPushdownPolicy {
  if !kind.is_none_or(scalar_supported) {
    return TiKvPushdownPolicy::LocalOnly;
  }
  // An unbounded or over-wide `numeric` branch can exceed the TiKV decimal
  // precision or scale.
  if kind == Some(SqlType::Numeric) && !numeric_bound_safe(numeric_prec, numeric_scale) {
    return TiKvPushdownPolicy::LocalOnly;
  }
  // Empty strings and NULL propagation differ between dialects, so a text
  // result cannot be pushed under Oracle semantics.
  if eval_policy.empty_str_is_null && is_text(kind) {
    return TiKvPushdownPolicy::LocalOnly;
  }
  if is_float(kind) {
    policy.merge(TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::NON_NAN_FLOAT,
    ))
  } else {
    policy
  }
}

/// Leaf facts for an integer literal.
fn int_leaf(kind: SqlType) -> NodeInfo {
  NodeInfo::leaf(Some(kind), TiKvPushdownPolicy::ExactPushable)
}

/// Leaf facts for a typed value the coprocessor compiler cannot encode.
fn local_leaf(kind: SqlType) -> NodeInfo {
  NodeInfo::leaf(Some(kind), TiKvPushdownPolicy::LocalOnly)
}

/// Leaf facts for a float literal; a non-finite literal cannot become `NULL`.
fn float_leaf(kind: SqlType, value: f64) -> NodeInfo {
  let policy = if value.is_finite() {
    TiKvPushdownPolicy::ExactPushable
  } else {
    TiKvPushdownPolicy::LocalOnly
  };
  NodeInfo::leaf(Some(kind), policy)
}

/// Facts for a parameter slot.
///
/// A parameter whose declared type is complete and whose value is already
/// bound is a constant the coprocessor can inline. A runtime parameter or one
/// whose value family disagrees with its declared type stays local; no zero or
/// placeholder value is ever fabricated.
fn param_info(
  hint: Option<ColumnHint>,
  value: Option<ParamValue<'_>>,
  eval_policy: EvalPolicy,
) -> NodeInfo {
  let Some(hint) = hint else {
    return NodeInfo::LOCAL;
  };
  let base = column_info(Some(hint), eval_policy);
  let Some(value) = value.filter(|value| param_value_matches(*value, hint, eval_policy)) else {
    return NodeInfo {
      policy: TiKvPushdownPolicy::LocalOnly,
      ..base
    };
  };
  NodeInfo {
    policy: TiKvPushdownPolicy::ExactPushable,
    tail_escape: match value {
      ParamValue::Text(text) => has_tail_escape(text),
      ParamValue::Bytea(_)
      | ParamValue::Numeric(_)
      | ParamValue::NumericDecimal(_)
      | ParamValue::Int(_)
      | ParamValue::Uint(_)
      | ParamValue::Float(_)
      | ParamValue::Bool(_)
      | ParamValue::Date(_)
      | ParamValue::Timestamp(_) => true,
    },
    ..base
  }
}

/// Whether one bound value belongs to the declared parameter family.
fn param_value_matches(value: ParamValue<'_>, hint: ColumnHint, eval_policy: EvalPolicy) -> bool {
  match value {
    // Oracle turns an empty string into `NULL`, so the value is not a plain
    // constant there.
    ParamValue::Text(text) => {
      is_text(Some(hint.kind)) && !(eval_policy.empty_str_is_null && text.is_empty())
    }
    ParamValue::Bytea(_) => hint.kind == SqlType::Bytea,
    ParamValue::Numeric(_) => hint.kind == SqlType::Numeric && hint.is_numeric_pushable(),
    ParamValue::NumericDecimal(_) => hint.kind == SqlType::Numeric && hint.is_numeric_pushable(),
    ParamValue::Int(_) => {
      matches!(
        hint.kind,
        SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
      ) && hint.is_numeric_pushable()
    }
    ParamValue::Uint(_) => {
      matches!(
        hint.kind,
        SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Oid
      ) && hint.is_numeric_pushable()
    }
    ParamValue::Float(bits) => {
      matches!(hint.kind, SqlType::Float4 | SqlType::Float8)
        && hint.is_numeric_pushable()
        && f64::from_bits(bits).is_finite()
    }
    ParamValue::Bool(_) => hint.kind == SqlType::Bool,
    ParamValue::Date(_) => hint.kind == SqlType::Date,
    ParamValue::Timestamp(_) => hint.kind == SqlType::Timestamp,
  }
}

/// Facts for a column slot.
fn column_info(hint: Option<ColumnHint>, eval_policy: EvalPolicy) -> NodeInfo {
  let Some(hint) = hint else {
    return NodeInfo::LOCAL;
  };
  let supported = column_supported(hint.kind) && hint.is_numeric_pushable();
  // Oracle collapses every empty string, including one stored in a column, so
  // no text column can be compared inside TiKV under that policy.
  let policy = if supported && !(eval_policy.empty_str_is_null && is_text(Some(hint.kind))) {
    TiKvPushdownPolicy::ExactPushable
  } else {
    TiKvPushdownPolicy::LocalOnly
  };
  NodeInfo {
    policy,
    kind: Some(hint.kind),
    collation: hint.collation,
    numeric_prec: hint.numeric_prec,
    numeric_scale: hint.numeric_scale,
    tail_escape: true,
  }
}

/// Whether a LIKE template ends in an escape character that escapes nothing.
fn has_tail_escape(text: &str) -> bool {
  let tail = text.bytes().rev().take_while(|byte| *byte == b'\\').count();
  tail % 2 == 1
}

/// Whether an operand can feed a three-valued logical operator.
#[inline]
fn bool_operand(kind: Option<SqlType>) -> bool {
  matches!(kind, None | Some(SqlType::Bool))
}

/// Facts for a three-valued logical operator.
fn logic_info(left: NodeInfo, right: NodeInfo) -> NodeInfo {
  if bool_operand(left.kind) && bool_operand(right.kind) {
    predicate_info(left.policy.merge(right.policy))
  } else {
    local_bool()
  }
}

/// Facts for a predicate whose children already carry their policies.
fn predicate_info(policy: TiKvPushdownPolicy) -> NodeInfo {
  NodeInfo {
    policy,
    kind: Some(SqlType::Bool),
    collation: CollationHint::C,
    numeric_prec: None,
    numeric_scale: None,
    tail_escape: false,
  }
}

/// Local-only facts for a boolean result.
fn local_bool() -> NodeInfo {
  predicate_info(TiKvPushdownPolicy::LocalOnly)
}

/// Facts for a unary operator.
fn unary_info(op: UnaryOp, child: NodeInfo, eval_policy: EvalPolicy) -> NodeInfo {
  let mut info = NodeInfo {
    policy: child.policy,
    kind: child.kind,
    collation: child.collation,
    numeric_prec: child.numeric_prec,
    numeric_scale: child.numeric_scale,
    tail_escape: false,
  };
  match op {
    UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsUnknown => {
      // TiKV stores floats as `NotNan<f64>`, which turns a NaN into SQL NULL,
      // so `float_col IS NULL` needs the finite guard too.
      if is_float(child.kind) {
        info.policy = info.policy.merge(TiKvPushdownPolicy::GuardPushable(
          PushdownGuard::NON_NAN_FLOAT,
        ));
      }
      info.kind = Some(SqlType::Bool);
      info.collation = CollationHint::C;
      info.numeric_prec = None;
      info.numeric_scale = None;
    }
    UnaryOp::Not | UnaryOp::IsTrue | UnaryOp::IsFalse => {
      if !bool_operand(child.kind) {
        info.policy = TiKvPushdownPolicy::LocalOnly;
      }
      info.kind = Some(SqlType::Bool);
      info.collation = CollationHint::C;
      info.numeric_prec = None;
      info.numeric_scale = None;
    }
    UnaryOp::Neg | UnaryOp::Abs => {
      // TiKV negates an unsigned operand in its 64-bit unsigned domain, which
      // does not match the local error or saturation. The saturating dialect
      // policy also disagrees with TiKV's wrap/error behaviour.
      info.policy = if (op == UnaryOp::Neg && is_unsigned_integer(child.kind))
        || eval_policy.overflow_saturate
      {
        TiKvPushdownPolicy::LocalOnly
      } else {
        neg_abs_policy(child, info.policy)
      };
    }
    UnaryOp::BitNot => {
      // TiKV complements an unsigned 64-bit value. Narrow unsigned widths mask
      // back to their own width locally, and signed values use MySQL's
      // unsigned result, so only `Uint8` is equivalent.
      if child.kind != Some(SqlType::Uint8) {
        info.policy = TiKvPushdownPolicy::LocalOnly;
      }
    }
  }
  if eval_policy.empty_str_is_null && is_text(info.kind) {
    info.policy = TiKvPushdownPolicy::LocalOnly;
  }
  info
}

/// Policy for `-x` and `abs(x)`.
pub(super) fn neg_abs_policy(child: NodeInfo, base: TiKvPushdownPolicy) -> TiKvPushdownPolicy {
  if is_float(child.kind) {
    base.merge(TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::NON_NAN_FLOAT,
    ))
  } else if is_integer(child.kind) {
    base.merge(TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::SAFE_INTEGER_ARITH,
    ))
  } else if child.kind == Some(SqlType::Numeric) && child.numeric_safe() {
    base.merge(TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::SAFE_NUMERIC,
    ))
  } else {
    TiKvPushdownPolicy::LocalOnly
  }
}
