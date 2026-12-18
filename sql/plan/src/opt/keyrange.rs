//! SARGable predicate extraction and Mode A key-range clamping.
//!
//! TiKV stores a Mode A row under `0x04 || u64_be(scope_id) || row`. The
//! optimizer must therefore intersect every pruned range with that scope
//! prefix, and register the virtual `SCOPE_COL_ID` as the first handle column
//! so TiKV's `DecodeCommonHandle` never shifts it onto a user column.

use core::cmp::Ordering;
use std::{borrow::Cow, str};

use anydb_base::{ColId, KeyBound, KeyRange, ScopeId, SqlType, strinc};
use anydb_expr::{BinaryOp, ExprId, ExprNode, ParamValue, UnaryOp};
use anydb_tuple::{KeyDatum, encode_key};

use crate::{
  Error, Result,
  ir::{BoundValue, PlanRef, Slot},
};

/// Virtual column carrying the Mode A scope in a decoded common handle.
pub const SCOPE_COL_ID: ColId = ColId(0);

/// First byte of a Mode A scope key.
pub const SCOPE_KEY_PREFIX: u8 = 0x04;
/// First byte above every Mode A scope.
pub const SCOPE_UPPER_TAG: u8 = 0x05;
/// An `IN` list at or above this many `OR` leaves becomes a runtime Bloom hint.
const OR_CHAIN_LIMIT: usize = 128;

/// Encoded prefix shared by every row of one Mode A scope.
pub fn scope_prefix(scope_id: ScopeId) -> Vec<u8> {
  let mut out = Vec::with_capacity(9);
  out.push(SCOPE_KEY_PREFIX);
  out.extend_from_slice(&scope_id.get().to_be_bytes());
  out
}

/// Half-open key range holding every row of one Mode A scope.
pub fn scope_range(scope_id: ScopeId) -> KeyRange {
  let begin = KeyBound::Included(scope_prefix(scope_id));
  let next = scope_id.get().checked_add(1);
  let end = match next {
    Some(next) => KeyBound::Excluded(scope_prefix(ScopeId::new(next))),
    None => KeyBound::Excluded(vec![SCOPE_UPPER_TAG]),
  };
  KeyRange { begin, end }
}

/// Intersects one range with the Mode A scope, dropping empty results.
pub fn clamp_range(range: &KeyRange, scope_id: ScopeId) -> Option<KeyRange> {
  let scope = scope_range(scope_id);
  let begin = max_lower(range.begin.clone(), scope.begin);
  let end = min_upper(range.end.clone(), scope.end);
  let clamped = KeyRange { begin, end };
  (!clamped.is_empty()).then_some(clamped)
}

fn max_lower(left: KeyBound, right: KeyBound) -> KeyBound {
  match (left.as_key(), right.as_key()) {
    (None, _) => right,
    (_, None) => left,
    (Some(left_key), Some(right_key)) => {
      if left_key > right_key {
        left
      } else if right_key > left_key {
        right
      } else {
        tighter(left, right)
      }
    }
  }
}

fn min_upper(left: KeyBound, right: KeyBound) -> KeyBound {
  match (left.as_key(), right.as_key()) {
    (None, _) => right,
    (_, None) => left,
    (Some(left_key), Some(right_key)) => {
      if left_key < right_key {
        left
      } else if right_key < left_key {
        right
      } else {
        tighter(left, right)
      }
    }
  }
}

fn tighter(left: KeyBound, right: KeyBound) -> KeyBound {
  match (left, right) {
    (KeyBound::Excluded(key), _) | (_, KeyBound::Excluded(key)) => KeyBound::Excluded(key),
    (KeyBound::Included(key), _) | (_, KeyBound::Included(key)) => KeyBound::Included(key),
    (KeyBound::Unbounded, _) => KeyBound::Unbounded,
  }
}

/// Registers the virtual scope column at handle position zero.
pub fn register_scope_col(primary_col_id_li: &mut Vec<ColId>, scope_id: Option<ScopeId>) -> usize {
  match scope_id {
    Some(_) => {
      if primary_col_id_li.first() != Some(&SCOPE_COL_ID) {
        primary_col_id_li.insert(0, SCOPE_COL_ID);
      }
      1
    }
    None => 0,
  }
}

/// Number of handle columns after the virtual scope column is registered.
pub fn index_scope_col_len(base_len: u32, scope_id: Option<ScopeId>) -> u32 {
  if scope_id.is_some() {
    base_len.saturating_add(1)
  } else {
    base_len
  }
}

/// One pruned scan: sorted, non-overlapping ranges inside the scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneResult {
  /// Extracted ranges. Empty with `full == true` means the predicate is
  /// unsatisfiable; empty with `full == false` means the scan is unprunable.
  pub range_li: Vec<KeyRange>,
  /// Mode A scope that was applied.
  pub scope_id: Option<ScopeId>,
  /// Whether every predicate was SARGable.
  pub full: bool,
}

/// Extracts SARGable ranges from one scan filter.
///
/// `key_slot` is the slot of the primary-key column inside the scan row. The
/// returned ranges are sorted, non-overlapping and clamped to the Mode A
/// scope when the table is shared.
pub fn prune_scan(
  plan: &PlanRef<'_>,
  filter: Option<ExprId>,
  key_slot: u32,
  scope_id: Option<ScopeId>,
) -> Result<PruneResult> {
  prune_scan_with_params(plan, filter, key_slot, scope_id, &[])
}

/// Extracts SARGable ranges while resolving runtime parameter slots.
///
/// Auto-parameterized queries bind plain literals to `$n`, so the splitter
/// must consult the parameter values of the current execution before pruning
/// a primary-key range. A missing or unsupported value falls back to the full
/// scan range rather than narrowing with an unknown bound.
pub fn prune_scan_with_params(
  plan: &PlanRef<'_>,
  filter: Option<ExprId>,
  key_slot: u32,
  scope_id: Option<ScopeId>,
  param_value_li: &[Option<ParamValue<'_>>],
) -> Result<PruneResult> {
  let scope_range = || match scope_id {
    Some(scope) => scope_range(scope),
    None => KeyRange::all(),
  };
  let Some(filter) = filter else {
    return Ok(PruneResult {
      range_li: vec![scope_range()],
      scope_id,
      full: false,
    });
  };
  let key = PruneKey { key_slot, scope_id };
  let Some(out) = range_expr(plan, filter, key, param_value_li)? else {
    return Ok(PruneResult {
      range_li: vec![scope_range()],
      scope_id,
      full: false,
    });
  };
  Ok(PruneResult {
    range_li: normalize(out.range_li),
    scope_id,
    full: out.full,
  })
}

/// Result of one predicate branch plus whether it was fully SARGable.
struct RangeOut {
  range_li: Vec<KeyRange>,
  full: bool,
  leaf_cnt: usize,
}

/// Leading primary-key column and optional Mode A scope of one scan.
#[derive(Debug, Clone, Copy)]
struct PruneKey {
  key_slot: u32,
  scope_id: Option<ScopeId>,
}

/// Builds the key ranges implied by one boolean predicate.
///
/// Evaluation uses an explicit RPN stack, so a left-deep `OR` chain with tens
/// of thousands of leaves cannot overflow the thread stack. `None` means the
/// predicate is not SARGable; an empty `Vec` with `full == true` means it is
/// unsatisfiable.
fn range_expr(
  plan: &PlanRef<'_>,
  root: ExprId,
  key: PruneKey,
  param_value_li: &[Option<ParamValue<'_>>],
) -> Result<Option<RangeOut>> {
  enum Token {
    Expr(ExprId),
    Combine(bool),
  }
  enum Frame {
    Visit(ExprId),
    Combine(bool),
  }
  let mut token_li = Vec::new();
  let mut stack = vec![Frame::Visit(root)];
  while let Some(frame) = stack.pop() {
    match frame {
      Frame::Visit(id) => match plan.expr.node(id) {
        Some(ExprNode::And(left, right)) => {
          stack.push(Frame::Combine(true));
          stack.push(Frame::Visit(*right));
          stack.push(Frame::Visit(*left));
        }
        Some(ExprNode::Or(left, right)) => {
          stack.push(Frame::Combine(false));
          stack.push(Frame::Visit(*right));
          stack.push(Frame::Visit(*left));
        }
        _ => token_li.push(Token::Expr(id)),
      },
      Frame::Combine(and) => token_li.push(Token::Combine(and)),
    }
  }

  let mut value_li: Vec<Option<RangeOut>> = Vec::new();
  for token in token_li {
    match token {
      Token::Expr(id) => {
        value_li.push(leaf_range(plan, id, key, param_value_li)?);
      }
      Token::Combine(and) => {
        let Some(right) = value_li.pop() else {
          return Ok(None);
        };
        let Some(left) = value_li.pop() else {
          return Ok(None);
        };
        value_li.push(combine(and, left, right));
      }
    }
  }
  Ok(value_li.pop().flatten())
}

fn combine(and: bool, left: Option<RangeOut>, right: Option<RangeOut>) -> Option<RangeOut> {
  match (and, left, right) {
    (true, Some(left), Some(right)) => Some(RangeOut {
      range_li: intersect_list(&left.range_li, &right.range_li),
      full: left.full && right.full,
      leaf_cnt: left.leaf_cnt.saturating_add(right.leaf_cnt),
    }),
    // An `AND` branch that is not SARGable still keeps the ranges of the
    // SARGable branch, but the predicate as a whole is not fully captured, so
    // the caller must retain the original filter.
    (true, Some(mut one), None) | (true, None, Some(mut one)) => {
      one.full = false;
      Some(one)
    }
    (true, None, None) => None,
    (false, Some(left), Some(right)) => {
      let leaf_cnt = left.leaf_cnt.saturating_add(right.leaf_cnt);
      if leaf_cnt >= OR_CHAIN_LIMIT {
        // Large static IN lists are handled by a runtime Bloom filter hint.
        return None;
      }
      let mut range_li = left.range_li;
      range_li.extend(right.range_li);
      Some(RangeOut {
        range_li: normalize(range_li),
        full: left.full && right.full,
        leaf_cnt,
      })
    }
    (false, ..) => None,
  }
}

fn leaf_range(
  plan: &PlanRef<'_>,
  id: ExprId,
  key: PruneKey,
  param_value_li: &[Option<ParamValue<'_>>],
) -> Result<Option<RangeOut>> {
  let Some(node) = plan.expr.node(id) else {
    return Ok(None);
  };
  let ExprNode::Binary { op, left, right } = node else {
    return Ok(None);
  };
  let Some((range, full)) = comparison_range(plan, *op, *left, *right, key, param_value_li)? else {
    return Ok(None);
  };
  Ok(Some(RangeOut {
    range_li: vec![range],
    full,
    leaf_cnt: 1,
  }))
}

/// Intersects two sorted, normalized range lists with a linear two-pointer
/// merge.
///
/// Both inputs must already satisfy [`normalize`]'s postcondition: ascending
/// lower bounds with no overlapping ranges. The intersection then consumes
/// one endpoint per step instead of comparing every pair.
pub fn intersect_list(left: &[KeyRange], right: &[KeyRange]) -> Vec<KeyRange> {
  let mut out = Vec::new();
  let (mut left_pos, mut right_pos) = (0usize, 0usize);
  while let (Some(left_range), Some(right_range)) = (left.get(left_pos), right.get(right_pos)) {
    if let Some(range) = intersect_range(left_range, right_range) {
      out.push(range);
    }
    match upper_cmp(&left_range.end, &right_range.end) {
      Ordering::Less => left_pos += 1,
      Ordering::Greater => right_pos += 1,
      Ordering::Equal => {
        left_pos += 1;
        right_pos += 1;
      }
    }
  }
  out
}

fn intersect_range(left: &KeyRange, right: &KeyRange) -> Option<KeyRange> {
  let begin = max_lower(left.begin.clone(), right.begin.clone());
  let end = min_upper(left.end.clone(), right.end.clone());
  let range = KeyRange { begin, end };
  (!range.is_empty()).then_some(range)
}

fn comparison_range(
  plan: &PlanRef<'_>,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
  key: PruneKey,
  param_value_li: &[Option<ParamValue<'_>>],
) -> Result<Option<(KeyRange, bool)>> {
  let PruneKey { key_slot, scope_id } = key;
  let (op, column, literal) = if is_column(plan, left, key_slot) {
    (op, left, right)
  } else if is_column(plan, right, key_slot) {
    (mirror(op), right, left)
  } else {
    return Ok(None);
  };
  let col_ty = plan.expr_ty(column).sql_type;
  let Some(value) = literal_value(plan, literal, param_value_li) else {
    return Ok(None);
  };
  let Some(begin) = encode_value(scope_id, col_ty, &value)? else {
    return Ok(None);
  };
  let successor = int_successor(col_ty, &value);
  let next = match successor {
    IntSuccessor::NotInteger => next_key(&begin),
    IntSuccessor::Value(next) => encode_value(scope_id, col_ty, &next)?,
    IntSuccessor::Overflow => None,
  };
  let (range, full) = match op {
    BinaryOp::Eq => match next {
      Some(end) => (
        KeyRange::with_bound(KeyBound::Included(begin), KeyBound::Excluded(end)),
        true,
      ),
      None => (
        KeyRange::with_bound(KeyBound::Included(begin), KeyBound::Unbounded),
        true,
      ),
    },
    BinaryOp::Lt => (
      KeyRange::with_bound(KeyBound::Unbounded, KeyBound::Excluded(begin)),
      true,
    ),
    BinaryOp::Le => match next {
      Some(end) => (
        KeyRange::with_bound(KeyBound::Unbounded, KeyBound::Excluded(end)),
        true,
      ),
      None => (KeyRange::all(), true),
    },
    BinaryOp::Gt => match next {
      Some(start) => (
        KeyRange::with_bound(KeyBound::Included(start), KeyBound::Unbounded),
        true,
      ),
      None => (empty_range(), true),
    },
    BinaryOp::Ge => (
      KeyRange::with_bound(KeyBound::Included(begin), KeyBound::Unbounded),
      true,
    ),
    BinaryOp::Like => {
      if !is_text_type(col_ty) {
        return Ok(None);
      }
      let Some(pattern) = value.as_text() else {
        return Ok(None);
      };
      let Some((prefix, exact)) = like_prefix(pattern) else {
        return Ok(None);
      };
      let prefix_value = RangeValue::Raw(Vec::from(prefix.as_bytes()));
      let Some(lower) = encode_value(scope_id, col_ty, &prefix_value)? else {
        return Ok(None);
      };
      let end = strinc(prefix.as_bytes()).and_then(|next| {
        encode_value(scope_id, col_ty, &RangeValue::Raw(next))
          .ok()
          .flatten()
      });
      let end = end.map_or(KeyBound::Unbounded, KeyBound::Excluded);
      (KeyRange::with_bound(KeyBound::Included(lower), end), exact)
    }
    _ => return Ok(None),
  };
  let Some(range) = bind_scope(range, scope_id) else {
    // The literal lies outside the scan scope: the predicate can never match,
    // so an empty range prunes the whole scan.
    return Ok(Some((empty_range(), full)));
  };
  Ok(Some((range, full)))
}

/// Restricts one range to the Mode A scope and reports an empty intersection.
fn bind_scope(range: KeyRange, scope_id: Option<ScopeId>) -> Option<KeyRange> {
  match scope_id {
    Some(scope) => clamp_range(&range, scope),
    None => Some(range),
  }
}

/// Extracts the literal prefix of a `LIKE` pattern and whether the resulting
/// range describes the pattern exactly.
///
/// A trailing `%` after the literal prefix is the only wildcard form whose
/// key range is exact; any other wildcard position only bounds a superset, so
/// the caller must keep the original predicate.
fn like_prefix(pattern: &str) -> Option<(&str, bool)> {
  if pattern.contains('\\') {
    return None;
  }
  let end = pattern.find(['%', '_']).unwrap_or(pattern.len());
  if end == 0 {
    return None;
  }
  // Only a single trailing `%` makes the prefix range exactly the match set.
  // A literal without wildcards still admits longer keys in `[p, p++)`, so it
  // bounds a superset and the filter must stay.
  let exact = end + 1 == pattern.len() && pattern.as_bytes()[end] == b'%';
  Some((&pattern[..end], exact))
}

fn is_column(plan: &PlanRef<'_>, id: ExprId, slot: u32) -> bool {
  matches!(plan.expr.node(id), Some(ExprNode::Column(value)) if *value == slot)
}

fn mirror(op: BinaryOp) -> BinaryOp {
  match op {
    BinaryOp::Lt => BinaryOp::Gt,
    BinaryOp::Le => BinaryOp::Ge,
    BinaryOp::Gt => BinaryOp::Lt,
    BinaryOp::Ge => BinaryOp::Le,
    other => other,
  }
}

/// A typed literal used to build a memcomparable key bound.
#[derive(Debug, Clone, PartialEq)]
enum RangeValue {
  Bool(bool),
  Int(i128),
  Uint(u128),
  Float(f64),
  Raw(Vec<u8>),
}

/// Typed successor of an integer bound.
///
/// Integer keys are advanced in their logical domain and re-encoded, so a
/// tagged key whose payload ends in `0xFF` is never truncated by `strinc`.
enum IntSuccessor {
  NotInteger,
  Value(RangeValue),
  Overflow,
}

/// Computes the next logical value for integer key types.
fn int_successor(col_ty: SqlType, value: &RangeValue) -> IntSuccessor {
  match (col_ty, value) {
    (ty, RangeValue::Int(value)) if is_int_type(ty) => {
      let Some(max) = signed_max(ty) else {
        return IntSuccessor::NotInteger;
      };
      if *value >= max {
        return IntSuccessor::Overflow;
      }
      i64::try_from(*value)
        .ok()
        .and_then(|value| value.checked_add(1))
        .map_or(IntSuccessor::Overflow, |next| {
          IntSuccessor::Value(RangeValue::Int(i128::from(next)))
        })
    }
    (ty, RangeValue::Uint(value)) if is_int_type(ty) => {
      let Some(max) = signed_max(ty) else {
        return IntSuccessor::NotInteger;
      };
      let fits = u128::try_from(max).is_ok_and(|max| *value < max);
      if !fits {
        return IntSuccessor::Overflow;
      }
      i64::try_from(*value)
        .ok()
        .and_then(|value| value.checked_add(1))
        .map_or(IntSuccessor::Overflow, |next| {
          IntSuccessor::Value(RangeValue::Int(i128::from(next)))
        })
    }
    (ty, RangeValue::Uint(value)) if is_uint_type(ty) => {
      let Some(max) = unsigned_max(ty) else {
        return IntSuccessor::NotInteger;
      };
      if *value >= max {
        return IntSuccessor::Overflow;
      }
      u64::try_from(*value)
        .ok()
        .and_then(|value| value.checked_add(1))
        .map_or(IntSuccessor::Overflow, |next| {
          IntSuccessor::Value(RangeValue::Uint(u128::from(next)))
        })
    }
    (ty, RangeValue::Int(value)) if is_uint_type(ty) => {
      let Some(max) = unsigned_max(ty) else {
        return IntSuccessor::NotInteger;
      };
      if *value < 0 || u128::try_from(*value).is_ok_and(|value| value >= max) {
        return IntSuccessor::Overflow;
      }
      u64::try_from(*value)
        .ok()
        .and_then(|value| value.checked_add(1))
        .map_or(IntSuccessor::Overflow, |next| {
          IntSuccessor::Value(RangeValue::Uint(u128::from(next)))
        })
    }
    _ => IntSuccessor::NotInteger,
  }
}

/// Canonical empty range produced when an integer bound overflows its domain.
fn empty_range() -> KeyRange {
  KeyRange::with_bound(
    KeyBound::Included(Vec::new()),
    KeyBound::Excluded(Vec::new()),
  )
}

impl RangeValue {
  fn as_text(&self) -> Option<&str> {
    match self {
      Self::Raw(raw) => str::from_utf8(raw).ok(),
      _ => None,
    }
  }

  fn negate(self) -> Option<Self> {
    match self {
      Self::Int(value) => value.checked_neg().map(Self::Int),
      Self::Float(value) => Some(Self::Float(-value)),
      Self::Uint(value) => i128::try_from(value).ok().map(|value| Self::Int(-value)),
      Self::Bool(_) | Self::Raw(_) => None,
    }
  }
}

fn param_range_value(value: &ParamValue<'_>) -> Option<RangeValue> {
  match value {
    ParamValue::Text(text) => Some(RangeValue::Raw(Vec::from(text.as_bytes()))),
    ParamValue::Bytea(raw) => Some(RangeValue::Raw(raw.to_vec())),
    ParamValue::Int(value) => Some(RangeValue::Int(i128::from(*value))),
    ParamValue::Uint(value) => Some(RangeValue::Uint(u128::from(*value))),
    ParamValue::Float(bits) => Some(RangeValue::Float(f64::from_bits(*bits))),
    ParamValue::Bool(value) => Some(RangeValue::Bool(*value)),
    // Decimal and temporal key bounds need their TiKV payload, so an
    // unpruned predicate is safer than an approximate range.
    ParamValue::Numeric(_)
    | ParamValue::NumericDecimal(_)
    | ParamValue::Date(_)
    | ParamValue::Timestamp(_) => None,
  }
}

fn literal_value(
  plan: &PlanRef<'_>,
  id: ExprId,
  param_value_li: &[Option<ParamValue<'_>>],
) -> Option<RangeValue> {
  match plan.expr.node(id)? {
    ExprNode::Bool(value) => Some(RangeValue::Bool(*value)),
    ExprNode::Int1(value) => Some(RangeValue::Int(i128::from(*value))),
    ExprNode::Int2(value) => Some(RangeValue::Int(i128::from(*value))),
    ExprNode::Int4(value) => Some(RangeValue::Int(i128::from(*value))),
    ExprNode::Int8(value) => Some(RangeValue::Int(i128::from(*value))),
    ExprNode::Int128(value) => Some(RangeValue::Int(value.get())),
    ExprNode::Uint1(value) => Some(RangeValue::Uint(u128::from(*value))),
    ExprNode::Uint2(value) => Some(RangeValue::Uint(u128::from(*value))),
    ExprNode::Uint4(value) => Some(RangeValue::Uint(u128::from(*value))),
    ExprNode::Uint8(value) => Some(RangeValue::Uint(u128::from(*value))),
    ExprNode::Uint128(value) => Some(RangeValue::Uint(value.get())),
    ExprNode::Float4(value) => Some(RangeValue::Float(f64::from(*value))),
    ExprNode::Float8(value) => Some(RangeValue::Float(*value)),
    ExprNode::Text(value) => Some(RangeValue::Raw(Vec::from(value.as_bytes()))),
    // A cast is only peeled when it does not reinterpret the literal; a
    // `CAST('5' AS int8)` must keep its integer key encoding or stay unpruned.
    ExprNode::Cast { arg, to, type_mod } => {
      if *type_mod >= 0 {
        return None;
      }
      let from_ty = plan.expr_ty(*arg).sql_type;
      let value = literal_value(plan, *arg, param_value_li)?;
      if is_text_cast_type(from_ty)
        && is_text_cast_type(*to)
        && !is_lossless_text_cast(from_ty, *to, *type_mod)
      {
        return None;
      }
      cast_value(value, *to)
    }
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg,
    } => literal_value(plan, *arg, param_value_li)?.negate(),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(BoundValue::Text(text)) => Some(RangeValue::Raw(Vec::from(text.as_bytes()))),
      Slot::Literal(BoundValue::Bytea(raw)) => Some(RangeValue::Raw(raw.clone())),
      // `numeric` and temporal bounds need their TiKV payload, so they are
      // not pruned rather than encoded incorrectly.
      Slot::Literal(BoundValue::Numeric(_))
      | Slot::Literal(BoundValue::Date(_))
      | Slot::Literal(BoundValue::Timestamp(_))
      | Slot::Literal(BoundValue::Interval(_)) => None,
      Slot::Param(_) => param_range_value(param_value_li.get(*slot as usize)?.as_ref()?),
      _ => None,
    },
    _ => None,
  }
}

/// Converts a literal through a cast only when the resulting value and key
/// encoding stay exact.
///
/// A narrowing integer cast that overflows and a cast that reinterprets the
/// bytes both return `None`, so the predicate stays unpruned rather than
/// pruning with a value the column can never hold.
fn cast_value(value: RangeValue, to: SqlType) -> Option<RangeValue> {
  match (value, to) {
    (RangeValue::Int(value), ty) if is_int_type(ty) => {
      signed_fits(ty, value).then_some(RangeValue::Int(value))
    }
    (RangeValue::Uint(value), ty) if is_uint_type(ty) => {
      unsigned_fits(ty, value).then_some(RangeValue::Uint(value))
    }
    (RangeValue::Int(value), ty) if is_uint_type(ty) => u128::try_from(value)
      .ok()
      .filter(|value| unsigned_fits(ty, *value))
      .map(RangeValue::Uint),
    (RangeValue::Uint(value), ty) if is_int_type(ty) => {
      unsigned_fits_signed(ty, value).then_some(RangeValue::Int(value as i128))
    }
    (RangeValue::Raw(value), ty) if is_text_type(ty) => Some(RangeValue::Raw(value)),
    (RangeValue::Int(value), SqlType::Int128) => Some(RangeValue::Int(value)),
    (RangeValue::Uint(value), SqlType::Int128) => i128::try_from(value).ok().map(RangeValue::Int),
    (RangeValue::Int(value), SqlType::Uint128) => u128::try_from(value).ok().map(RangeValue::Uint),
    (RangeValue::Uint(value), SqlType::Uint128) => Some(RangeValue::Uint(value)),
    // `float4` rounds to the nearest `f32`, including an overflow to
    // infinity, so the bound must use the rounded value.
    (RangeValue::Int(value), SqlType::Float4) => Some(RangeValue::Float(f32_round(value as f64))),
    (RangeValue::Uint(value), SqlType::Float4) => Some(RangeValue::Float(f32_round(value as f64))),
    (RangeValue::Float(value), SqlType::Float4) => Some(RangeValue::Float(f32_round(value))),
    (RangeValue::Int(value), SqlType::Float8) => Some(RangeValue::Float(value as f64)),
    (RangeValue::Uint(value), SqlType::Float8) => Some(RangeValue::Float(value as f64)),
    (RangeValue::Float(value), SqlType::Float8) => Some(RangeValue::Float(value)),
    _ => None,
  }
}

/// Rounds one `f64` the way a `float4` cast does.
fn f32_round(value: f64) -> f64 {
  f64::from(value as f32)
}

/// Largest value a signed column type stores.
const fn signed_max(ty: SqlType) -> Option<i128> {
  match ty {
    SqlType::Int1 => Some(i8::MAX as i128),
    SqlType::Int2 => Some(i16::MAX as i128),
    SqlType::Int4 => Some(i32::MAX as i128),
    SqlType::Int8 => Some(i64::MAX as i128),
    _ => None,
  }
}

/// Largest value an unsigned column type stores.
const fn unsigned_max(ty: SqlType) -> Option<u128> {
  match ty {
    SqlType::Uint1 => Some(u8::MAX as u128),
    SqlType::Uint2 => Some(u16::MAX as u128),
    SqlType::Uint4 | SqlType::Oid => Some(u32::MAX as u128),
    SqlType::Uint8 => Some(u64::MAX as u128),
    _ => None,
  }
}

/// Whether `value` fits one signed column type.
fn signed_fits(ty: SqlType, value: i128) -> bool {
  signed_max(ty).is_some_and(|max| value >= -max - 1 && value <= max)
}

/// Whether `value` fits one unsigned column type.
fn unsigned_fits(ty: SqlType, value: u128) -> bool {
  unsigned_max(ty).is_some_and(|max| value <= max)
}

/// Whether an unsigned value fits one signed column type.
fn unsigned_fits_signed(ty: SqlType, value: u128) -> bool {
  signed_max(ty).is_some_and(|max| value <= max as u128)
}

/// Encodes one literal as a memcomparable key without a scope prefix.
pub fn literal_key_bytes(plan: &PlanRef<'_>, col_ty: SqlType, literal: ExprId) -> Option<Vec<u8>> {
  let value = literal_value(plan, literal, &[])?;
  let datum = key_datum(col_ty, &value)?;
  let mut out = Vec::new();
  encode_key(&datum, &mut out).ok()?;
  Some(out)
}

fn encode_value(
  scope_id: Option<ScopeId>,
  col_ty: SqlType,
  value: &RangeValue,
) -> Result<Option<Vec<u8>>> {
  let Some(datum) = key_datum(col_ty, value) else {
    return Ok(None);
  };
  let mut out = match scope_id {
    Some(scope) => scope_prefix(scope),
    None => Vec::new(),
  };
  encode_key(&datum, &mut out).map_err(|_| Error::Internal("memcomparable key encoding"))?;
  Ok(Some(out))
}

/// Maps a literal to the key datum the index encoder uses for `col_ty`.
fn key_datum<'a>(col_ty: SqlType, value: &'a RangeValue) -> Option<KeyDatum<'a>> {
  match (col_ty, value) {
    (SqlType::Bool, RangeValue::Bool(value)) => Some(KeyDatum::Int(i64::from(*value))),
    // A value outside the declared width cannot equal any stored key of that
    // type, so the predicate stays unpruned instead of wrapping the literal.
    (ty, RangeValue::Int(value)) if is_int_type(ty) => {
      signed_fits(ty, *value).then_some(KeyDatum::Int(*value as i64))
    }
    (ty, RangeValue::Uint(value)) if is_int_type(ty) => {
      unsigned_fits_signed(ty, *value).then_some(KeyDatum::Int(*value as i64))
    }
    (ty, RangeValue::Uint(value)) if is_uint_type(ty) => {
      unsigned_fits(ty, *value).then_some(KeyDatum::Uint(*value as u64))
    }
    (ty, RangeValue::Int(value)) if is_uint_type(ty) => u128::try_from(*value)
      .ok()
      .filter(|value| unsigned_fits(ty, *value))
      .map(|value| KeyDatum::Uint(value as u64)),
    (SqlType::Int128, RangeValue::Int(value)) => Some(KeyDatum::Bytea(Cow::Owned(
      ((*value as u128) ^ (1_u128 << 127)).to_be_bytes().to_vec(),
    ))),
    (SqlType::Uint128, RangeValue::Uint(value)) => {
      Some(KeyDatum::Bytea(Cow::Owned(value.to_be_bytes().to_vec())))
    }
    (SqlType::Uint128, RangeValue::Int(value)) => {
      let value = u128::try_from(*value).ok()?;
      Some(KeyDatum::Bytea(Cow::Owned(value.to_be_bytes().to_vec())))
    }
    (SqlType::Int128, RangeValue::Uint(value)) => {
      let value = i128::try_from(*value).ok()?;
      Some(KeyDatum::Bytea(Cow::Owned(
        ((value as u128) ^ (1_u128 << 127)).to_be_bytes().to_vec(),
      )))
    }
    (ty, RangeValue::Float(value)) if is_float_type(ty) => Some(KeyDatum::Float(*value)),
    (ty, RangeValue::Int(value)) if is_float_type(ty) => Some(KeyDatum::Float(*value as f64)),
    (ty, RangeValue::Uint(value)) if is_float_type(ty) => Some(KeyDatum::Float(*value as f64)),
    (ty, RangeValue::Raw(value)) if is_text_type(ty) => {
      Some(KeyDatum::Bytea(Cow::Borrowed(value.as_slice())))
    }
    _ => None,
  }
}

const fn is_int_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
  )
}

const fn is_uint_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Oid
  )
}

const fn is_float_type(ty: SqlType) -> bool {
  matches!(ty, SqlType::Float4 | SqlType::Float8)
}

const fn is_text_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Char
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Bytea
  )
}

/// Whether `ty` is a character-string type whose casts can change stored bytes.
pub fn is_text_cast_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::Name
  )
}

/// Whether a text cast leaves every string byte-for-byte unchanged.
///
/// Fixed-width `char`/`bpchar` values pad and trim trailing spaces, and `name`
/// truncates values above its limit, so only unmodified casts among `text`,
/// `varchar`, and `name` (and never a length-modified type) stay exact.
pub fn is_lossless_text_cast(from: SqlType, to: SqlType, type_mod: i32) -> bool {
  if type_mod >= 0 || !is_text_cast_type(from) || !is_text_cast_type(to) {
    return false;
  }
  from == to
    || matches!(
      (from, to),
      (
        SqlType::Text | SqlType::Varchar | SqlType::Name,
        SqlType::Text | SqlType::Varchar
      )
    )
}

const fn signed_int_rank(ty: SqlType) -> Option<u8> {
  match ty {
    SqlType::Int1 => Some(1),
    SqlType::Int2 => Some(2),
    SqlType::Int4 => Some(3),
    SqlType::Int8 => Some(4),
    SqlType::Int128 => Some(5),
    _ => None,
  }
}

const fn unsigned_int_rank(ty: SqlType) -> Option<u8> {
  match ty {
    SqlType::Uint1 => Some(1),
    SqlType::Uint2 => Some(2),
    SqlType::Uint4 | SqlType::Oid => Some(3),
    SqlType::Uint8 => Some(4),
    SqlType::Uint128 => Some(5),
    _ => None,
  }
}

/// Whether a column-side cast preserves every value and its sort order.
///
/// Only unspecified-width widening between same-signedness integer types and
/// byte-identical text widening qualify; narrowing casts and the trailing-space
/// semantics of `char`/`bpchar` must keep the cast in the residual filter.
pub fn is_lossless_widening_cast(from: SqlType, to: SqlType, type_mod: i32) -> bool {
  if from == SqlType::Unknown || type_mod >= 0 {
    return false;
  }
  if from == to {
    return true;
  }
  if let (Some(from_rank), Some(to_rank)) = (signed_int_rank(from), signed_int_rank(to)) {
    return from_rank < to_rank;
  }
  if let (Some(from_rank), Some(to_rank)) = (unsigned_int_rank(from), unsigned_int_rank(to)) {
    return from_rank < to_rank;
  }
  is_lossless_text_cast(from, to, type_mod)
}

fn next_key(key: &[u8]) -> Option<Vec<u8>> {
  strinc(key)
}

/// Sorts and merges ranges into a non-overlapping sequence.
pub fn normalize(mut range_li: Vec<KeyRange>) -> Vec<KeyRange> {
  range_li.sort_by(|left, right| lower_cmp(&left.begin, &right.begin));
  let mut out: Vec<KeyRange> = Vec::with_capacity(range_li.len());
  for range in range_li {
    let Some(last) = out.last_mut() else {
      out.push(range);
      continue;
    };
    if overlaps(last, &range) {
      if upper_extends(&range.end, &last.end) {
        last.end = range.end;
      }
    } else {
      out.push(range);
    }
  }
  out
}

/// Total order of lower bounds: `Unbounded < Included(k) < Excluded(k)`, with
/// key bytes compared before inclusivity.
fn lower_cmp(left: &KeyBound, right: &KeyBound) -> Ordering {
  match (left, right) {
    (KeyBound::Unbounded, KeyBound::Unbounded) => Ordering::Equal,
    (KeyBound::Unbounded, _) => Ordering::Less,
    (_, KeyBound::Unbounded) => Ordering::Greater,
    (KeyBound::Included(left), KeyBound::Included(right))
    | (KeyBound::Excluded(left), KeyBound::Excluded(right)) => left.cmp(right),
    (KeyBound::Included(left), KeyBound::Excluded(right)) => left.cmp(right).then(Ordering::Less),
    (KeyBound::Excluded(left), KeyBound::Included(right)) => {
      left.cmp(right).then(Ordering::Greater)
    }
  }
}

/// Total order of upper bounds: `Excluded(k) < Included(k) < Unbounded`, with
/// key bytes compared before inclusiveness.
fn upper_cmp(left: &KeyBound, right: &KeyBound) -> Ordering {
  match (left, right) {
    (KeyBound::Unbounded, KeyBound::Unbounded) => Ordering::Equal,
    (KeyBound::Unbounded, _) => Ordering::Greater,
    (_, KeyBound::Unbounded) => Ordering::Less,
    (KeyBound::Included(left), KeyBound::Included(right))
    | (KeyBound::Excluded(left), KeyBound::Excluded(right)) => left.cmp(right),
    (KeyBound::Included(left), KeyBound::Excluded(right)) => {
      left.cmp(right).then(Ordering::Greater)
    }
    (KeyBound::Excluded(left), KeyBound::Included(right)) => left.cmp(right).then(Ordering::Less),
  }
}

fn overlaps(left: &KeyRange, right: &KeyRange) -> bool {
  match (&left.end, &right.begin) {
    (KeyBound::Unbounded, _) => true,
    (_, KeyBound::Unbounded) => true,
    (KeyBound::Included(end), KeyBound::Included(begin))
    | (KeyBound::Included(end), KeyBound::Excluded(begin))
    | (KeyBound::Excluded(end), KeyBound::Included(begin)) => end >= begin,
    (KeyBound::Excluded(end), KeyBound::Excluded(begin)) => end > begin,
  }
}

fn upper_extends(candidate: &KeyBound, current: &KeyBound) -> bool {
  match (candidate.as_key(), current.as_key()) {
    (None, _) => true,
    (Some(_), None) => false,
    (Some(candidate_key), Some(current_key)) => {
      if candidate_key > current_key {
        true
      } else {
        candidate_key == current_key
          && matches!(candidate, KeyBound::Included(_))
          && matches!(current, KeyBound::Excluded(_))
      }
    }
  }
}

/// Rejects a scan whose predicates cannot be pruned safely.
pub fn checked_scan_range(scope_id: Option<ScopeId>) -> Result<KeyRange> {
  let range = match scope_id {
    Some(scope) => scope_range(scope),
    None => KeyRange::all(),
  };
  if range.is_empty() {
    Err(Error::InvalidPlan("empty scope range"))
  } else {
    Ok(range)
  }
}
