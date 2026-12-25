//! Static TiKV pushdown safety matrix.
//!
//! TiKV's coprocessor evaluates floating point values as `NotNan<f64>`: any
//! `NaN` becomes SQL `NULL`, and overflow or division by zero also yields
//! `NULL` instead of PostgreSQL's `22003`/`22012`. A predicate may therefore be
//! pushed only when its semantics are provably equivalent under the active
//! dialect policy, or when a guard proves the local layer will refine it.

use core::{iter::repeat_n, ops::BitOr};

use anydb_base::{SqlDecimal, SqlType};
use smallvec::SmallVec;

use crate::{
  eval::EvalPolicy,
  ir::{ExprId, ExprIr},
};

mod kind;
mod node;

pub use kind::{CompareClass, class_compatible, comparison_class, scalar_supported};
use node::{NodeInfo, evaluate};
pub use node::{date_trunc_ts_unit_micro, extract_ts_unit_spec};

/// Collation class of a text operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CollationHint {
  /// C or POSIX byte ordering.
  #[default]
  C,
  /// A locale-aware collation whose ordering TiKV cannot reproduce.
  Locale,
}

/// Static schema facts for one column or parameter slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnHint {
  /// Declared SQL type.
  pub kind: SqlType,
  /// Declared `numeric` precision, or `None` for unbounded.
  pub numeric_prec: Option<u16>,
  /// Declared `numeric` scale, or `None` for unbounded.
  pub numeric_scale: Option<u16>,
  /// Text collation class.
  pub collation: CollationHint,
  /// Whether the column rejects `NULL`.
  pub not_null: bool,
  /// Whether a `numeric` column is proven free of `NaN`/`±Infinity` sentinels.
  pub numeric_finite: bool,
}

impl ColumnHint {
  /// A hint for a type with no precision or collation constraint.
  #[inline]
  pub const fn new(kind: SqlType) -> Self {
    Self {
      kind,
      numeric_prec: None,
      numeric_scale: None,
      collation: CollationHint::C,
      not_null: false,
      numeric_finite: true,
    }
  }

  /// A bounded `numeric` hint.
  #[inline]
  pub const fn numeric(prec: u16, scale: u16) -> Self {
    Self {
      kind: SqlType::Numeric,
      numeric_prec: Some(prec),
      numeric_scale: Some(scale),
      collation: CollationHint::C,
      not_null: false,
      numeric_finite: true,
    }
  }

  /// Marks a column that rejects `NULL`.
  #[inline]
  #[must_use]
  pub const fn with_not_null(mut self) -> Self {
    self.not_null = true;
    self
  }

  /// Marks a `numeric` column that may hold non-finite sentinel values.
  #[inline]
  #[must_use]
  pub const fn with_non_finite_numeric(mut self) -> Self {
    self.numeric_finite = false;
    self
  }

  /// Whether this slot can reach TiKV without exceeding its decimal domain.
  ///
  /// TiKV 9 caps `MyDecimal` at 38 digits of precision and 30 digits of
  /// scale, so a `numeric` slot needs both bounds known, inside those caps,
  /// and proven free of `NaN`/`±Infinity` sentinels. Non-`numeric` slots
  /// carry no such constraint.
  #[inline]
  pub const fn is_numeric_pushable(self) -> bool {
    !matches!(self.kind, SqlType::Numeric)
      || (self.numeric_finite && kind::numeric_bound_safe(self.numeric_prec, self.numeric_scale))
  }
}

/// One literal value already bound into a parameter slot.
///
/// The coprocessor compiler can inline these values verbatim, so the pushdown
/// classifier and the compiler agree on the exact bytes sent to TiKV.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParamValue<'a> {
  /// A character string already bound to its parameter slot.
  Text(&'a str),
  /// A binary string already bound to its parameter slot.
  Bytea(&'a [u8]),
  /// A decimal literal in source notation.
  Numeric(&'a str),
  /// A decimal value already bound to its parameter slot.
  NumericDecimal(&'a SqlDecimal),
  /// A signed integer already bound to its parameter slot.
  Int(i64),
  /// An unsigned integer already bound to its parameter slot.
  Uint(u64),
  /// A floating-point value already bound to its parameter slot (bit pattern).
  Float(u64),
  /// A boolean already bound to its parameter slot.
  Bool(bool),
  /// A `date` already bound to its parameter slot (days since the Unix epoch).
  Date(i32),
  /// A `timestamp` already bound to its parameter slot (microseconds since the epoch).
  Timestamp(i64),
}

/// Schema facts for the expression's column and parameter slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaHint<'a> {
  /// Column slot hints.
  col_li: &'a [ColumnHint],
  /// Parameter slot hints.
  param_li: &'a [ColumnHint],
  /// Bound literal values of parameter slots, empty when none are known.
  param_value_li: &'a [Option<ParamValue<'a>>],
}

impl<'a> SchemaHint<'a> {
  /// Builds hints over column and parameter slots with no bound values.
  ///
  /// A parameter without a bound value stays local, so callers that only know
  /// types keep using this constructor.
  #[inline]
  pub const fn new(col_li: &'a [ColumnHint], param_li: &'a [ColumnHint]) -> Self {
    Self {
      col_li,
      param_li,
      param_value_li: &[],
    }
  }

  /// Builds hints over column slots, parameter slots and their bound values.
  #[inline]
  pub const fn with_param_value(
    col_li: &'a [ColumnHint],
    param_li: &'a [ColumnHint],
    param_value_li: &'a [Option<ParamValue<'a>>],
  ) -> Self {
    Self {
      col_li,
      param_li,
      param_value_li,
    }
  }

  /// Builds hints with empty slot tables.
  #[inline]
  pub const fn empty() -> Self {
    Self {
      col_li: &[],
      param_li: &[],
      param_value_li: &[],
    }
  }

  /// Hint for column slot `slot`.
  #[inline]
  pub fn column(&self, slot: u32) -> Option<ColumnHint> {
    self.col_li.get(slot as usize).copied()
  }

  /// Hint for parameter slot `slot`.
  #[inline]
  pub fn param(&self, slot: u32) -> Option<ColumnHint> {
    self.param_li.get(slot as usize).copied()
  }

  /// Bound literal value of parameter slot `slot`, if it is already known.
  #[inline]
  pub fn param_value(&self, slot: u32) -> Option<ParamValue<'a>> {
    self.param_value_li.get(slot as usize).copied().flatten()
  }
}

/// Conditions that must hold for a guarded expression to remain equivalent.
///
/// Guards are a bitset because one node can require several independent proofs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PushdownGuard(u8);

impl PushdownGuard {
  /// Every participating float value is finite (neither `NaN` nor infinity).
  pub const NON_NAN_FLOAT: Self = Self(1 << 0);
  /// Every integer divisor is non-zero and the quotient cannot overflow.
  pub const SAFE_INTEGER_DIV: Self = Self(1 << 1);
  /// Integer arithmetic cannot overflow its declared width.
  pub const SAFE_INTEGER_ARITH: Self = Self(1 << 2);
  /// No cosine-distance operand is the zero vector.
  pub const NON_ZERO_VECTOR: Self = Self(1 << 3);
  /// `numeric` values stay inside TiKV `MyDecimal` precision.
  pub const SAFE_NUMERIC: Self = Self(1 << 4);
  /// Float division has a non-zero, finite divisor.
  pub const SAFE_FLOAT_DIV: Self = Self(1 << 5);
  /// Float arithmetic cannot overflow to infinity or `NaN`.
  pub const SAFE_FLOAT_ARITH: Self = Self(1 << 6);

  /// Union of two guard sets.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Whether every bit of `other` is present.
  #[inline]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }
}

impl BitOr for PushdownGuard {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self {
    self.union(rhs)
  }
}

/// How far an expression may be pushed into TiKV.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TiKvPushdownPolicy {
  /// Semantics are identical to local evaluation.
  ExactPushable,
  /// Semantics match only when the listed guards hold.
  GuardPushable(PushdownGuard),
  /// Must be evaluated locally.
  LocalOnly,
}

impl TiKvPushdownPolicy {
  /// Whether the expression must stay local.
  #[inline]
  pub const fn is_local(self) -> bool {
    matches!(self, Self::LocalOnly)
  }

  /// Combines two child policies, keeping the stronger restriction.
  #[inline]
  pub(super) const fn merge(self, other: Self) -> Self {
    match (self, other) {
      (Self::LocalOnly, _) | (_, Self::LocalOnly) => Self::LocalOnly,
      (Self::GuardPushable(left), Self::GuardPushable(right)) => {
        Self::GuardPushable(left.union(right))
      }
      (Self::GuardPushable(guard), Self::ExactPushable)
      | (Self::ExactPushable, Self::GuardPushable(guard)) => Self::GuardPushable(guard),
      (Self::ExactPushable, Self::ExactPushable) => Self::ExactPushable,
    }
  }
}

/// Inline capacity of the pushdown traversal tables.
const MEMO_INLINE_CNT: usize = 64;

/// Decides whether the subtree at `root` may be pushed to TiKV under `policy`.
///
/// The traversal memoizes one `NodeInfo` per node, so shared subexpressions
/// are visited once and the cost is `O(V + E)`.
pub fn is_tikv_pushable(
  ir: &ExprIr<'_>,
  root: ExprId,
  hint: &SchemaHint<'_>,
  policy: EvalPolicy,
) -> TiKvPushdownPolicy {
  let node_len = ir.node_li().len();
  if !root.is_valid(node_len) {
    return TiKvPushdownPolicy::LocalOnly;
  }
  let mut memo: SmallVec<[Option<NodeInfo>; MEMO_INLINE_CNT]> = repeat_n(None, node_len).collect();
  let mut state: SmallVec<[Visit; MEMO_INLINE_CNT]> = repeat_n(Visit::New, node_len).collect();
  let mut stack: Vec<(ExprId, bool)> = Vec::new();
  stack.push((root, false));
  while let Some((id, expanded)) = stack.pop() {
    if state[id.index()] == Visit::Done {
      continue;
    }
    let Some(node) = ir.node(id) else {
      return TiKvPushdownPolicy::LocalOnly;
    };
    if expanded {
      let info = evaluate(node, ir, &memo, hint, policy);
      memo[id.index()] = Some(info);
      state[id.index()] = Visit::Done;
    } else if state[id.index()] == Visit::New {
      state[id.index()] = Visit::Open;
      stack.push((id, true));
      ir.for_each_child(node, |child| {
        if child.is_valid(node_len) && state[child.index()] == Visit::New {
          stack.push((child, false));
        }
      });
    }
  }
  memo[root.index()].map_or(TiKvPushdownPolicy::LocalOnly, |info| info.policy)
}

/// Traversal state used to keep malformed cyclic IR from looping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Visit {
  /// Not queued yet.
  New,
  /// Children are being scheduled.
  Open,
  /// Facts are memoized.
  Done,
}
