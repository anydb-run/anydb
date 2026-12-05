//! Static TiKV pushdown safety matrix.
//!
//! TiKV's coprocessor evaluates floating point values as `NotNan<f64>`: any
//! `NaN` becomes SQL `NULL`, and overflow or division by zero also yields
//! `NULL` instead of PostgreSQL's `22003`/`22012`. A predicate may therefore be
//! pushed only when its semantics are provably equivalent, or when a guard
//! proves the local layer will refine the result.

use core::{iter::repeat_n, ops::BitOr};

use anydb_base::SqlType;
use smallvec::SmallVec;

use crate::{
  func::FuncId,
  ir::{BinaryOp, ExprId, ExprIr, ExprNode, UnaryOp},
};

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
  /// Text collation class.
  pub collation: CollationHint,
}

impl ColumnHint {
  /// A hint for a type with no precision or collation constraint.
  #[inline]
  pub const fn new(kind: SqlType) -> Self {
    Self {
      kind,
      numeric_prec: None,
      collation: CollationHint::C,
    }
  }

  /// A bounded `numeric` hint.
  #[inline]
  pub const fn numeric(prec: u16) -> Self {
    Self {
      kind: SqlType::Numeric,
      numeric_prec: Some(prec),
      collation: CollationHint::C,
    }
  }

  /// Sets the numeric precision.
  #[inline]
  pub const fn with_numeric_prec(mut self, numeric_prec: Option<u16>) -> Self {
    self.numeric_prec = numeric_prec;
    self
  }

  /// Sets the collation class.
  #[inline]
  pub const fn with_collation(mut self, collation: CollationHint) -> Self {
    self.collation = collation;
    self
  }
}

/// Schema facts for the expression's column and parameter slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaHint<'a> {
  /// Column slot hints.
  col_li: &'a [ColumnHint],
  /// Parameter slot hints.
  param_li: &'a [ColumnHint],
}

impl<'a> SchemaHint<'a> {
  /// Builds hints over column and parameter slots.
  #[inline]
  pub const fn new(col_li: &'a [ColumnHint], param_li: &'a [ColumnHint]) -> Self {
    Self { col_li, param_li }
  }

  /// Builds hints with empty slot tables.
  #[inline]
  pub const fn empty() -> Self {
    Self {
      col_li: &[],
      param_li: &[],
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
}

/// Conditions that must hold for a guarded expression to remain equivalent.
///
/// Guards are a bitset because one node can require several independent proofs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PushdownGuard(u8);

impl PushdownGuard {
  /// No guard.
  pub const NONE: Self = Self(0);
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

  /// Whether no guard is required.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Raw bitset.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self.0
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
  /// Whether the expression is exactly equivalent.
  #[inline]
  pub const fn is_exact(self) -> bool {
    matches!(self, Self::ExactPushable)
  }

  /// Whether the expression must stay local.
  #[inline]
  pub const fn is_local(self) -> bool {
    matches!(self, Self::LocalOnly)
  }

  /// Combines two child policies, keeping the stronger restriction.
  #[inline]
  pub const fn merge(self, other: Self) -> Self {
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

/// A scalar operator family recognized by the classifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarOp {
  /// Unary operator.
  Unary(UnaryOp),
  /// Binary operator.
  Binary(BinaryOp),
  /// Built-in function.
  Func(FuncId),
  /// Type cast.
  Cast(SqlType),
  /// Short-circuit `AND`.
  And,
  /// Short-circuit `OR`.
  Or,
  /// Logical `NOT`.
  Not,
  /// `IS [NOT] DISTINCT FROM`.
  IsDistinct,
  /// `CASE`.
  Case,
  /// `COALESCE`.
  Coalesce,
  /// `NULLIF`.
  NullIf,
}

impl ScalarOp {
  /// Classifies a node, returning `None` for leaves.
  #[inline]
  pub const fn classify(node: &ExprNode) -> Option<Self> {
    match node {
      ExprNode::Unary { op, .. } => Some(Self::Unary(*op)),
      ExprNode::Binary { op, .. } => Some(Self::Binary(*op)),
      ExprNode::FuncCall { id, .. } => Some(Self::Func(*id)),
      ExprNode::Cast { to, .. } => Some(Self::Cast(*to)),
      ExprNode::And(..) => Some(Self::And),
      ExprNode::Or(..) => Some(Self::Or),
      ExprNode::Not(..) => Some(Self::Not),
      ExprNode::IsDistinct { .. } => Some(Self::IsDistinct),
      ExprNode::Case { .. } => Some(Self::Case),
      ExprNode::Coalesce(..) => Some(Self::Coalesce),
      ExprNode::NullIf(..) => Some(Self::NullIf),
      _ => None,
    }
  }
}

/// Static facts computed for one IR node.
#[derive(Debug, Clone, Copy)]
struct NodeInfo {
  /// Pushdown decision for the subtree rooted here.
  policy: TiKvPushdownPolicy,
  /// Inferred result type.
  kind: Option<SqlType>,
  /// Strongest text collation among the operands.
  collation: CollationHint,
  /// Known `numeric` precision, where `None` means unbounded.
  numeric_prec: Option<u16>,
}

impl NodeInfo {
  /// Fallback for a malformed or untyped subtree.
  const LOCAL: Self = Self {
    policy: TiKvPushdownPolicy::LocalOnly,
    kind: None,
    collation: CollationHint::C,
    numeric_prec: None,
  };

  /// A leaf with an inferred type.
  const fn leaf(kind: Option<SqlType>, policy: TiKvPushdownPolicy) -> Self {
    Self {
      policy,
      kind,
      collation: CollationHint::C,
      numeric_prec: None,
    }
  }

  /// Whether a `numeric` operand stays inside TiKV precision.
  fn numeric_safe(self) -> bool {
    match self.kind {
      Some(SqlType::Numeric) => matches!(self.numeric_prec, Some(prec) if prec <= 38),
      _ => true,
    }
  }
}

/// Decides whether the subtree at `root` may be pushed to TiKV.
///
/// The traversal memoizes one [`NodeInfo`] per node, so shared subexpressions
/// are visited once and the cost is `O(V + E)`.
pub fn is_tikv_pushable(
  ir: &ExprIr<'_>,
  root: ExprId,
  hint: &SchemaHint<'_>,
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
      let info = evaluate(node, ir, &memo, hint);
      memo[id.index()] = Some(info);
      state[id.index()] = Visit::Done;
    } else if state[id.index()] == Visit::New {
      state[id.index()] = Visit::Open;
      stack.push((id, true));
      for_each_child(node, ir, |child| {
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

/// Visits every child id of `node`.
fn for_each_child(node: &ExprNode, ir: &ExprIr<'_>, mut visit: impl FnMut(ExprId)) {
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => visit(*arg),
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::NullIf(left, right) => {
      visit(*left);
      visit(*right);
    }
    ExprNode::IsDistinct { left, right, .. } => {
      visit(*left);
      visit(*right);
    }
    ExprNode::Case { when_li, default } => {
      if let Some(arg_li) = ir.arg_slice(when_li.clone()) {
        for id in arg_li {
          visit(*id);
        }
      }
      visit(*default);
    }
    ExprNode::Coalesce(range) => {
      if let Some(arg_li) = ir.arg_slice(range.clone()) {
        for id in arg_li {
          visit(*id);
        }
      }
    }
    ExprNode::FuncCall { arg_li, .. } => {
      if let Some(arg_li) = ir.arg_slice(arg_li.clone()) {
        for id in arg_li {
          visit(*id);
        }
      }
    }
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
    | ExprNode::Column(_)
    | ExprNode::Param(_) => {}
  }
}

/// Reads memoized child facts, defaulting to local-only on a malformed edge.
fn child_info(memo: &[Option<NodeInfo>], id: ExprId) -> NodeInfo {
  memo
    .get(id.index())
    .and_then(|info| *info)
    .unwrap_or(NodeInfo::LOCAL)
}

/// Evaluates one node after its children have been memoized.
fn evaluate(
  node: &ExprNode,
  ir: &ExprIr<'_>,
  memo: &[Option<NodeInfo>],
  hint: &SchemaHint<'_>,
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
    // `Int128`/`Uint128`, `Uuid` and unsubstituted parameters have no TiPB
    // literal form in the coprocessor compiler, so they must never reach a DAG
    // plan even when their schema facts are fully known.
    ExprNode::Int128(_) => local_leaf(SqlType::Int128),
    ExprNode::Uint128(_) => local_leaf(SqlType::Uint128),
    ExprNode::Float4(value) => float_leaf(SqlType::Float4, f64::from(*value)),
    ExprNode::Float8(value) => float_leaf(SqlType::Float8, *value),
    ExprNode::Text(_) => NodeInfo::leaf(Some(SqlType::Text), TiKvPushdownPolicy::ExactPushable),
    ExprNode::Bytea(_) => NodeInfo::leaf(Some(SqlType::Bytea), TiKvPushdownPolicy::ExactPushable),
    ExprNode::Uuid(_) => local_leaf(SqlType::Uuid),
    ExprNode::Column(slot) => column_info(hint.column(*slot)),
    ExprNode::Param(slot) => {
      let info = column_info(hint.param(*slot));
      NodeInfo {
        policy: TiKvPushdownPolicy::LocalOnly,
        ..info
      }
    }
    ExprNode::Unary { op, arg } => unary_info(*op, child_info(memo, *arg)),
    ExprNode::Binary { op, left, right } => {
      binary_info(*op, child_info(memo, *left), child_info(memo, *right))
    }
    ExprNode::And(left, right) => logic_info(child_info(memo, *left), child_info(memo, *right)),
    ExprNode::Or(left, right) => logic_info(child_info(memo, *left), child_info(memo, *right)),
    ExprNode::Not(arg) => {
      let child = child_info(memo, *arg);
      if bool_operand(child.kind) {
        predicate_info(child.policy)
      } else {
        NodeInfo {
          policy: TiKvPushdownPolicy::LocalOnly,
          kind: Some(SqlType::Bool),
          collation: CollationHint::C,
          numeric_prec: None,
        }
      }
    }
    ExprNode::IsDistinct { left, right, .. } => {
      let left = child_info(memo, *left);
      let right = child_info(memo, *right);
      let base = left.policy.merge(right.policy);

      predicate_info(equality_policy(left, right, base))
    }
    ExprNode::Case { when_li, default } => {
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
          return NodeInfo {
            policy: TiKvPushdownPolicy::LocalOnly,
            kind: None,
            collation: CollationHint::C,
            numeric_prec: None,
          };
        }
        policy = policy.merge(child.policy);
      }
      let mut kind = None;
      let mut collation = CollationHint::C;
      let mut numeric_prec = None;
      for pair in arg_li.as_chunks::<2>().0 {
        let then = child_info(memo, pair[1]);
        kind = merge_kind(kind, then.kind);
        collation = merge_collation(collation, then.collation);
        numeric_prec = max_precision(numeric_prec, then.numeric_prec);
      }
      let fallback = child_info(memo, *default);
      policy = policy.merge(fallback.policy);
      kind = merge_kind(kind, fallback.kind);
      collation = merge_collation(collation, fallback.collation);
      numeric_prec = max_precision(numeric_prec, fallback.numeric_prec);
      if !kind.is_none_or(scalar_supported) {
        policy = TiKvPushdownPolicy::LocalOnly;
      } else if is_float(kind) {
        policy = policy.merge(TiKvPushdownPolicy::GuardPushable(
          PushdownGuard::NON_NAN_FLOAT,
        ));
      }
      NodeInfo {
        policy,
        kind,
        collation,
        numeric_prec,
      }
    }
    ExprNode::Coalesce(range) => {
      let Some(arg_li) = ir.arg_slice(range.clone()) else {
        return NodeInfo::LOCAL;
      };
      if arg_li.is_empty() {
        return NodeInfo::LOCAL;
      }
      let mut policy = TiKvPushdownPolicy::ExactPushable;
      let mut kind = None;
      let mut collation = CollationHint::C;
      let mut numeric_prec = None;
      for id in arg_li {
        let child = child_info(memo, *id);
        policy = policy.merge(child.policy);
        kind = merge_kind(kind, child.kind);
        collation = merge_collation(collation, child.collation);
        numeric_prec = max_precision(numeric_prec, child.numeric_prec);
      }
      if !kind.is_none_or(scalar_supported) {
        policy = TiKvPushdownPolicy::LocalOnly;
      } else if is_float(kind) {
        policy = policy.merge(TiKvPushdownPolicy::GuardPushable(
          PushdownGuard::NON_NAN_FLOAT,
        ));
      }
      NodeInfo {
        policy,
        kind,
        collation,
        numeric_prec,
      }
    }
    ExprNode::NullIf(left, right) => {
      let left = child_info(memo, *left);
      let right = child_info(memo, *right);
      let base = left.policy.merge(right.policy);
      NodeInfo {
        policy: equality_policy(left, right, base),
        kind: left.kind,
        collation: merge_collation(left.collation, right.collation),
        numeric_prec: left.numeric_prec,
      }
    }
    ExprNode::Cast { arg, to } => {
      let child = child_info(memo, *arg);
      let policy = cast_policy(*to, child);
      NodeInfo {
        policy,
        kind: Some(*to),
        collation: if *to == SqlType::Text {
          child.collation
        } else {
          CollationHint::C
        },
        numeric_prec: if *to == SqlType::Numeric {
          child.numeric_prec
        } else {
          None
        },
      }
    }
    ExprNode::FuncCall { id, arg_li } => {
      let mut policy = TiKvPushdownPolicy::ExactPushable;
      let mut collation = CollationHint::C;
      let mut numeric_prec = None;
      let mut vector_arg = true;
      let mut arg_cnt = 0;
      if let Some(arg_li) = ir.arg_slice(arg_li.clone()) {
        arg_cnt = arg_li.len();
        for expr_id in arg_li {
          let child = child_info(memo, *expr_id);
          policy = policy.merge(child.policy);
          collation = merge_collation(collation, child.collation);
          numeric_prec = max_precision(numeric_prec, child.numeric_prec);
          vector_arg &= child.kind == Some(SqlType::Vector);
        }
      }
      let arity_ok = arg_cnt == id.signature().arg_li.len();
      let policy = if is_vector_func(*id) && !(vector_arg && arity_ok) {
        TiKvPushdownPolicy::LocalOnly
      } else {
        policy.merge(func_policy(*id))
      };
      NodeInfo {
        policy,
        kind: Some(id.signature().ret),
        collation,
        numeric_prec,
      }
    }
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

/// Leaf facts for a float literal; a literal `NaN` cannot become `NULL`.
fn float_leaf(kind: SqlType, value: f64) -> NodeInfo {
  let policy = if value.is_nan() {
    TiKvPushdownPolicy::LocalOnly
  } else {
    TiKvPushdownPolicy::ExactPushable
  };
  NodeInfo::leaf(Some(kind), policy)
}

/// Facts for a column or parameter slot.
fn column_info(hint: Option<ColumnHint>) -> NodeInfo {
  let Some(hint) = hint else {
    return NodeInfo::LOCAL;
  };
  let supported = column_supported(hint.kind)
    && (hint.kind != SqlType::Numeric || matches!(hint.numeric_prec, Some(prec) if prec <= 38));
  let policy = if supported {
    TiKvPushdownPolicy::ExactPushable
  } else {
    TiKvPushdownPolicy::LocalOnly
  };
  NodeInfo {
    policy,
    kind: Some(hint.kind),
    collation: hint.collation,
    numeric_prec: hint.numeric_prec,
  }
}

/// Whether a column type has a native TiKV coprocessor representation.
fn column_supported(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Float4
      | SqlType::Float8
      | SqlType::Numeric
      | SqlType::Text
      | SqlType::Varchar
      | SqlType::Char
      | SqlType::Name
      | SqlType::Bytea
      | SqlType::Uuid
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Vector
  )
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
    NodeInfo {
      policy: TiKvPushdownPolicy::LocalOnly,
      kind: Some(SqlType::Bool),
      collation: CollationHint::C,
      numeric_prec: None,
    }
  }
}

/// Facts for a predicate whose children already carry their policies.
fn predicate_info(policy: TiKvPushdownPolicy) -> NodeInfo {
  NodeInfo {
    policy,
    kind: Some(SqlType::Bool),
    collation: CollationHint::C,
    numeric_prec: None,
  }
}

/// Facts for a unary operator.
fn unary_info(op: UnaryOp, child: NodeInfo) -> NodeInfo {
  let mut info = NodeInfo {
    policy: child.policy,
    kind: child.kind,
    collation: child.collation,
    numeric_prec: child.numeric_prec,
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
    }
    UnaryOp::Not | UnaryOp::IsTrue | UnaryOp::IsFalse => {
      if !bool_operand(child.kind) {
        info.policy = TiKvPushdownPolicy::LocalOnly;
      }
      info.kind = Some(SqlType::Bool);
      info.collation = CollationHint::C;
      info.numeric_prec = None;
    }
    UnaryOp::Neg | UnaryOp::Abs => {
      if is_float(child.kind) {
        info.policy = info.policy.merge(TiKvPushdownPolicy::GuardPushable(
          PushdownGuard::NON_NAN_FLOAT,
        ));
      } else if is_integer(child.kind) {
        info.policy = info.policy.merge(TiKvPushdownPolicy::GuardPushable(
          PushdownGuard::SAFE_INTEGER_ARITH,
        ));
      } else {
        info.policy = TiKvPushdownPolicy::LocalOnly;
      }
    }
    UnaryOp::BitNot => {
      // TiKV applies MySQL unsigned semantics to a signed complement.
      if !is_unsigned_integer(child.kind) {
        info.policy = TiKvPushdownPolicy::LocalOnly;
      }
    }
  }
  info
}

/// Facts for a binary operator.
fn binary_info(op: BinaryOp, left: NodeInfo, right: NodeInfo) -> NodeInfo {
  let base = left.policy.merge(right.policy);
  if base == TiKvPushdownPolicy::LocalOnly {
    return NodeInfo {
      policy: base,
      kind: Some(op.result_kind(left.kind, right.kind)),
      collation: merge_collation(left.collation, right.collation),
      numeric_prec: max_precision(left.numeric_prec, right.numeric_prec),
    };
  }
  let collation = merge_collation(left.collation, right.collation);
  let (policy, kind, numeric_prec) = match op {
    BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
      let policy = equality_policy(left, right, base);
      (policy, Some(SqlType::Bool), None)
    }
    BinaryOp::Like => {
      let text_operand = comparison_class(left.kind) == Some(COMPARE_TEXT)
        && comparison_class(right.kind) == Some(COMPARE_TEXT);
      let policy = if text_operand && collation == CollationHint::C {
        base
      } else {
        TiKvPushdownPolicy::LocalOnly
      };
      (policy, Some(SqlType::Bool), None)
    }
    BinaryOp::LikeInsensitive
    | BinaryOp::SimilarTo
    | BinaryOp::RegexMatch
    | BinaryOp::RegexMatchInsensitive => (TiKvPushdownPolicy::LocalOnly, Some(SqlType::Bool), None),
    BinaryOp::Concat => {
      let policy = if comparison_class(left.kind) == Some(COMPARE_TEXT)
        && comparison_class(right.kind) == Some(COMPARE_TEXT)
      {
        base
      } else {
        TiKvPushdownPolicy::LocalOnly
      };
      (policy, Some(SqlType::Text), None)
    }
    BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor => {
      // TiKV converts both sides to `u64`; signed operands therefore disagree.
      let policy = if is_unsigned_integer(left.kind) && is_unsigned_integer(right.kind) {
        base
      } else {
        TiKvPushdownPolicy::LocalOnly
      };
      (policy, Some(op.result_kind(left.kind, right.kind)), None)
    }
    // MySQL shifts truncate and shift unsigned, unlike PostgreSQL's
    // width-preserving, sign-extending shifts.
    BinaryOp::Shl | BinaryOp::Shr => (
      TiKvPushdownPolicy::LocalOnly,
      Some(op.result_kind(left.kind, right.kind)),
      None,
    ),
    BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul => arithmetic_info(op, base, left, right),
    BinaryOp::Mod if is_float(left.kind) || is_float(right.kind) => (
      TiKvPushdownPolicy::LocalOnly,
      Some(op.result_kind(left.kind, right.kind)),
      None,
    ),
    BinaryOp::Div | BinaryOp::Mod => {
      let policy = if is_float(left.kind) || is_float(right.kind) {
        guard(
          base,
          PushdownGuard::NON_NAN_FLOAT
            | PushdownGuard::SAFE_FLOAT_DIV
            | PushdownGuard::SAFE_FLOAT_ARITH,
        )
      } else if matches!(left.kind, Some(SqlType::Numeric))
        || matches!(right.kind, Some(SqlType::Numeric))
      {
        if left.numeric_safe() && right.numeric_safe() {
          guard(base, PushdownGuard::SAFE_NUMERIC)
        } else {
          TiKvPushdownPolicy::LocalOnly
        }
      } else if is_integer(left.kind) && is_integer(right.kind) {
        guard(
          base,
          PushdownGuard::SAFE_INTEGER_DIV | PushdownGuard::SAFE_INTEGER_ARITH,
        )
      } else {
        TiKvPushdownPolicy::LocalOnly
      };
      (policy, Some(op.result_kind(left.kind, right.kind)), None)
    }
  };
  NodeInfo {
    policy,
    kind: Some(kind.unwrap_or_else(|| op.result_kind(left.kind, right.kind))),
    collation,
    numeric_prec,
  }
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
) -> (TiKvPushdownPolicy, Option<SqlType>, Option<u16>) {
  if is_float(left.kind) || is_float(right.kind) {
    return (
      guard(
        base,
        PushdownGuard::NON_NAN_FLOAT | PushdownGuard::SAFE_FLOAT_ARITH,
      ),
      Some(SqlType::Float8),
      None,
    );
  }
  if matches!(left.kind, Some(SqlType::Numeric)) || matches!(right.kind, Some(SqlType::Numeric)) {
    let policy = if left.numeric_safe() && right.numeric_safe() {
      guard(base, PushdownGuard::SAFE_NUMERIC)
    } else {
      TiKvPushdownPolicy::LocalOnly
    };
    return (policy, Some(SqlType::Numeric), None);
  }
  if is_integer(left.kind) && is_integer(right.kind) {
    return (
      guard(base, PushdownGuard::SAFE_INTEGER_ARITH),
      Some(op.result_kind(left.kind, right.kind)),
      None,
    );
  }
  (TiKvPushdownPolicy::LocalOnly, None, None)
}

/// Facts for a cast.
fn cast_policy(to: SqlType, child: NodeInfo) -> TiKvPushdownPolicy {
  let base = child.policy;
  if base == TiKvPushdownPolicy::LocalOnly {
    return base;
  }
  if child.kind == Some(to) {
    return base;
  }
  if is_integer(Some(to)) {
    return if is_integer(child.kind) {
      guard(base, PushdownGuard::SAFE_INTEGER_ARITH)
    } else {
      // Float and numeric rounding, ties and overflow differ from TiKV.
      TiKvPushdownPolicy::LocalOnly
    };
  }
  if is_float(Some(to)) {
    return match child.kind {
      Some(kind) if is_integer(Some(kind)) || is_float(Some(kind)) => guard(
        base,
        PushdownGuard::NON_NAN_FLOAT | PushdownGuard::SAFE_FLOAT_ARITH,
      ),
      Some(SqlType::Numeric) if child.numeric_safe() => guard(
        base,
        PushdownGuard::NON_NAN_FLOAT
          | PushdownGuard::SAFE_FLOAT_ARITH
          | PushdownGuard::SAFE_NUMERIC,
      ),
      _ => TiKvPushdownPolicy::LocalOnly,
    };
  }
  if to == SqlType::Numeric {
    return match child.kind {
      Some(SqlType::Numeric) if child.numeric_safe() => guard(base, PushdownGuard::SAFE_NUMERIC),
      Some(kind) if is_integer(Some(kind)) => guard(base, PushdownGuard::SAFE_NUMERIC),
      _ => TiKvPushdownPolicy::LocalOnly,
    };
  }
  TiKvPushdownPolicy::LocalOnly
}

/// Whether `id` is one of the vector distance built-ins.
#[inline]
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

/// Policy for a built-in function independent of its arguments.
fn func_policy(id: FuncId) -> TiKvPushdownPolicy {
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
    FuncId::VecL2Norm | FuncId::VecDims => TiKvPushdownPolicy::ExactPushable,
    _ => TiKvPushdownPolicy::LocalOnly,
  }
}

/// Adds a guard to a policy.
#[inline]
fn guard(policy: TiKvPushdownPolicy, guard: PushdownGuard) -> TiKvPushdownPolicy {
  policy.merge(TiKvPushdownPolicy::GuardPushable(guard))
}

/// Equality-family guards shared by `=`, `IS DISTINCT FROM` and `NULLIF`.
fn equality_policy(
  left: NodeInfo,
  right: NodeInfo,
  base: TiKvPushdownPolicy,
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
      matches!((left_class, right_class), (Some(left), Some(right)) if left == right)
    }
  };
  if !same_class || !left.numeric_safe() || !right.numeric_safe() {
    return TiKvPushdownPolicy::LocalOnly;
  }
  let collation = merge_collation(left.collation, right.collation);
  if (left_class == Some(COMPARE_TEXT) || right_class == Some(COMPARE_TEXT))
    && collation == CollationHint::Locale
  {
    return TiKvPushdownPolicy::LocalOnly;
  }
  if is_float(left.kind) || is_float(right.kind) {
    return guard(base, PushdownGuard::NON_NAN_FLOAT);
  }
  base
}

/// Comparison classes that TiKV can reproduce exactly.
const COMPARE_NUMERIC: u8 = 1;
const COMPARE_TEXT: u8 = 2;
const COMPARE_BOOL: u8 = 3;
const COMPARE_BYTEA: u8 = 4;
const COMPARE_UUID: u8 = 5;
const COMPARE_TEMPORAL: u8 = 6;
const COMPARE_TIME: u8 = 7;

/// Class of a type for comparison compatibility, or `None` when TiKV cannot
/// compare it exactly.
fn comparison_class(kind: Option<SqlType>) -> Option<u8> {
  match kind {
    Some(kind) if is_integer(Some(kind)) => Some(COMPARE_NUMERIC),
    Some(SqlType::Float4 | SqlType::Float8 | SqlType::Numeric) => Some(COMPARE_NUMERIC),
    Some(SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Name) => Some(COMPARE_TEXT),
    Some(SqlType::Bool) => Some(COMPARE_BOOL),
    Some(SqlType::Bytea) => Some(COMPARE_BYTEA),
    Some(SqlType::Uuid) => Some(COMPARE_UUID),
    Some(SqlType::Time) => Some(COMPARE_TIME),
    Some(SqlType::Date | SqlType::Timestamp | SqlType::TimestampTz) => Some(COMPARE_TEMPORAL),
    _ => None,
  }
}

/// Whether an expression of this type can be evaluated by TiKV at all.
fn scalar_supported(kind: SqlType) -> bool {
  // TiKV has no `CoalesceVectorFloat32`/`CaseWhenVectorFloat32`, so vector
  // values stay local in `CASE`/`COALESCE`/`NULLIF`; vector distance calls and
  // `IS NULL` still go through their dedicated signatures.
  comparison_class(Some(kind)).is_some()
}

/// Whether a type is a binary floating point type.
#[inline]
fn is_float(kind: Option<SqlType>) -> bool {
  matches!(kind, Some(SqlType::Float4) | Some(SqlType::Float8))
}

/// Whether a type is an integer type.
#[inline]
fn is_integer(kind: Option<SqlType>) -> bool {
  matches!(
    kind,
    Some(
      SqlType::Int1
        | SqlType::Uint1
        | SqlType::Int2
        | SqlType::Uint2
        | SqlType::Int4
        | SqlType::Uint4
        | SqlType::Int8
        | SqlType::Uint8
    )
  )
}

/// Whether a type is an unsigned integer of at most 64 bits.
#[inline]
fn is_unsigned_integer(kind: Option<SqlType>) -> bool {
  matches!(
    kind,
    Some(SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8)
  )
}

/// Combines two inferred result types.
fn merge_kind(left: Option<SqlType>, right: Option<SqlType>) -> Option<SqlType> {
  match (left, right) {
    (None, other) | (other, None) => other,
    (Some(left), Some(right)) if left == right => Some(left),
    (Some(left), Some(right)) => {
      if is_float(Some(left)) || is_float(Some(right)) {
        Some(SqlType::Float8)
      } else if left == SqlType::Numeric || right == SqlType::Numeric {
        Some(SqlType::Numeric)
      } else if is_integer(Some(left)) && is_integer(Some(right)) {
        Some(wider_integer(left, right))
      } else {
        Some(left)
      }
    }
  }
}

/// Chooses the wider integer type for arithmetic result inference.
fn wider_integer(left: SqlType, right: SqlType) -> SqlType {
  if integer_rank(right) > integer_rank(left) {
    right
  } else {
    left
  }
}

/// Rank of an integer type by width.
fn integer_rank(kind: SqlType) -> u8 {
  match kind {
    SqlType::Int1 | SqlType::Uint1 => 1,
    SqlType::Int2 | SqlType::Uint2 => 2,
    SqlType::Int4 | SqlType::Uint4 => 4,
    SqlType::Int8 | SqlType::Uint8 => 8,
    _ => 16,
  }
}

/// Combines two collation classes, keeping the more restrictive one.
#[inline]
fn merge_collation(left: CollationHint, right: CollationHint) -> CollationHint {
  if left == CollationHint::Locale || right == CollationHint::Locale {
    CollationHint::Locale
  } else {
    CollationHint::C
  }
}

/// Keeps the largest known precision; unknown wins.
#[inline]
fn max_precision(left: Option<u16>, right: Option<u16>) -> Option<u16> {
  match (left, right) {
    (Some(left), Some(right)) => Some(left.max(right)),
    _ => None,
  }
}
