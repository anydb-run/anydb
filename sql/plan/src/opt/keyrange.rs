//! SARGable predicate extraction and Mode A key-range clamping.
//!
//! TiKV stores a Mode A row under `0x04 || u64_be(scope_id) || row`. The
//! optimizer must therefore intersect every pruned range with that scope
//! prefix, and register the virtual `SCOPE_COL_ID` as the first handle column
//! so TiKV's `DecodeCommonHandle` never shifts it onto a user column.

use std::{borrow::Cow, str};

use anydb_base::{ColId, KeyBound, KeyRange, ScopeId, strinc};
use anydb_expr::{BinaryOp, ExprId, ExprNode, UnaryOp};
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
  if lower_below_upper(&begin, &end) {
    Some(KeyRange { begin, end })
  } else {
    None
  }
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

fn lower_below_upper(begin: &KeyBound, end: &KeyBound) -> bool {
  match (begin.as_key(), end.as_key()) {
    (Some(begin), Some(end)) => begin < end,
    (Some(_), None) | (None, Some(_)) => true,
    (None, None) => true,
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
  /// Extracted ranges.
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
  let range_li = match filter {
    Some(filter) => range_expr(plan, filter, key_slot, scope_id)?.unwrap_or_default(),
    None => Vec::new(),
  };
  if range_li.is_empty() {
    let range = match scope_id {
      Some(scope) => scope_range(scope),
      None => KeyRange::all(),
    };
    return Ok(PruneResult {
      range_li: vec![range],
      scope_id,
      full: false,
    });
  }
  Ok(PruneResult {
    range_li: normalize(range_li),
    scope_id,
    full: false,
  })
}

/// Builds the key ranges implied by one boolean predicate.
///
/// `None` means the predicate is not SARGable. `AND` intersects, `OR` unions
/// and a non-SARGable conjunct is ignored because the local filter refines it.
fn range_expr(
  plan: &PlanRef<'_>,
  id: ExprId,
  key_slot: u32,
  scope_id: Option<ScopeId>,
) -> Result<Option<Vec<KeyRange>>> {
  let Some(node) = plan.expr.node(id) else {
    return Ok(None);
  };
  Ok(match node {
    ExprNode::And(left, right) => {
      let left = range_expr(plan, *left, key_slot, scope_id)?;
      let right = range_expr(plan, *right, key_slot, scope_id)?;
      match (left, right) {
        (Some(left), Some(right)) => Some(intersect_list(&left, &right)),
        (Some(one), None) | (None, Some(one)) => Some(one),
        (None, None) => None,
      }
    }
    ExprNode::Or(left, right) => {
      if or_chain_len(plan, id) >= 128 {
        // Large static IN lists are handled by a runtime Bloom filter hint.
        return Ok(None);
      }
      let left = range_expr(plan, *left, key_slot, scope_id)?;
      let right = range_expr(plan, *right, key_slot, scope_id)?;
      match (left, right) {
        (Some(mut left), Some(right)) => {
          left.extend(right);
          Some(normalize(left))
        }
        _ => None,
      }
    }
    ExprNode::Binary { op, left, right } => {
      comparison_range(plan, *op, *left, *right, key_slot, scope_id)?.map(|range| vec![range])
    }
    _ => None,
  })
}

pub fn intersect_list(left: &[KeyRange], right: &[KeyRange]) -> Vec<KeyRange> {
  let mut out = Vec::new();
  for left in left {
    for right in right {
      if let Some(range) = intersect_range(left, right) {
        out.push(range);
      }
    }
  }
  normalize(out)
}

fn intersect_range(left: &KeyRange, right: &KeyRange) -> Option<KeyRange> {
  let begin = max_lower(left.begin.clone(), right.begin.clone());
  let end = min_upper(left.end.clone(), right.end.clone());
  if lower_below_upper(&begin, &end) {
    Some(KeyRange { begin, end })
  } else {
    None
  }
}

fn comparison_range(
  plan: &PlanRef<'_>,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
  key_slot: u32,
  scope_id: Option<ScopeId>,
) -> Result<Option<KeyRange>> {
  let (op, value) = if is_column(plan, left, key_slot) {
    (op, literal_value(plan, right))
  } else if is_column(plan, right, key_slot) {
    (mirror(op), literal_value(plan, left))
  } else {
    return Ok(None);
  };
  let Some(value) = value else {
    return Ok(None);
  };
  let begin = encode_value(scope_id, &value)?;
  let range = match op {
    BinaryOp::Eq => {
      let end = next_key(&begin);
      KeyRange::new(begin.as_slice(), end.as_slice())
    }
    BinaryOp::Lt => KeyRange::with_bound(KeyBound::Unbounded, KeyBound::Excluded(begin)),
    BinaryOp::Le => KeyRange::with_bound(KeyBound::Unbounded, KeyBound::Included(begin)),
    BinaryOp::Gt => KeyRange::with_bound(KeyBound::Excluded(begin), KeyBound::Unbounded),
    BinaryOp::Ge => KeyRange::with_bound(KeyBound::Included(begin), KeyBound::Unbounded),
    BinaryOp::Like => {
      let Some(prefix) = value.as_text().and_then(|text| text.strip_suffix('%')) else {
        return Ok(None);
      };
      if prefix.contains('%') || prefix.contains('_') {
        return Ok(None);
      }
      let begin = encode_value(scope_id, &RangeValue::Bytes(Vec::from(prefix.as_bytes())))?;
      let end = next_key(&begin);
      KeyRange::new(begin.as_slice(), end.as_slice())
    }
    _ => return Ok(None),
  };
  Ok(match scope_id {
    Some(scope) => clamp_range(&range, scope),
    None => Some(range),
  })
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
  Int(i64),
  Uint(u64),
  Float(f64),
  Bytes(Vec<u8>),
}

impl RangeValue {
  fn as_text(&self) -> Option<&str> {
    match self {
      Self::Bytes(raw) => str::from_utf8(raw).ok(),
      _ => None,
    }
  }

  fn negate(self) -> Option<Self> {
    match self {
      Self::Int(value) => value.checked_neg().map(Self::Int),
      Self::Float(value) => Some(Self::Float(-value)),
      Self::Uint(value) => i64::try_from(value).ok().map(|value| Self::Int(-value)),
      Self::Bytes(_) => None,
    }
  }
}

fn literal_value(plan: &PlanRef<'_>, id: ExprId) -> Option<RangeValue> {
  match plan.expr.node(id)? {
    ExprNode::Bool(value) => Some(RangeValue::Uint(u64::from(*value))),
    ExprNode::Int1(value) => Some(RangeValue::Int(i64::from(*value))),
    ExprNode::Int2(value) => Some(RangeValue::Int(i64::from(*value))),
    ExprNode::Int4(value) => Some(RangeValue::Int(i64::from(*value))),
    ExprNode::Int8(value) => Some(RangeValue::Int(*value)),
    ExprNode::Int128(value) => Some(RangeValue::Int(i64::try_from(*value).ok()?)),
    ExprNode::Uint1(value) => Some(RangeValue::Uint(u64::from(*value))),
    ExprNode::Uint2(value) => Some(RangeValue::Uint(u64::from(*value))),
    ExprNode::Uint4(value) => Some(RangeValue::Uint(u64::from(*value))),
    ExprNode::Uint8(value) => Some(RangeValue::Uint(*value)),
    ExprNode::Uint128(value) => Some(RangeValue::Uint(u64::try_from(*value).ok()?)),
    ExprNode::Float4(value) => Some(RangeValue::Float(f64::from(*value))),
    ExprNode::Float8(value) => Some(RangeValue::Float(*value)),
    ExprNode::Text(value) => Some(RangeValue::Bytes(Vec::from(value.as_bytes()))),
    ExprNode::Cast { arg, .. } => literal_value(plan, *arg),
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg,
    } => literal_value(plan, *arg)?.negate(),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(BoundValue::Text(text)) => Some(RangeValue::Bytes(Vec::from(text.as_bytes()))),
      Slot::Literal(BoundValue::Bytea(raw)) => Some(RangeValue::Bytes(raw.clone())),
      // `numeric` and temporal bounds need their TiKV payload, so they are not
      // pruned rather than encoded incorrectly.
      Slot::Literal(BoundValue::Numeric(_)) | Slot::Literal(BoundValue::Temporal(_)) => None,
      _ => None,
    },
    _ => None,
  }
}

/// Encodes one literal as a memcomparable key without a scope prefix.
pub fn literal_key_bytes(plan: &PlanRef<'_>, expr: ExprId) -> Option<Vec<u8>> {
  let value = literal_value(plan, expr)?;
  let mut out = Vec::new();
  let datum = match &value {
    RangeValue::Int(value) => KeyDatum::Int(*value),
    RangeValue::Uint(value) => KeyDatum::Uint(*value),
    RangeValue::Float(value) => KeyDatum::Float(*value),
    RangeValue::Bytes(raw) => KeyDatum::Bytea(Cow::Borrowed(raw.as_slice())),
  };
  encode_key(&datum, &mut out).ok()?;
  Some(out)
}

fn encode_value(scope_id: Option<ScopeId>, value: &RangeValue) -> Result<Vec<u8>> {
  let mut out = match scope_id {
    Some(scope) => scope_prefix(scope),
    None => Vec::new(),
  };
  let datum = match value {
    RangeValue::Int(value) => KeyDatum::Int(*value),
    RangeValue::Uint(value) => KeyDatum::Uint(*value),
    RangeValue::Float(value) => KeyDatum::Float(*value),
    RangeValue::Bytes(raw) => KeyDatum::Bytea(Cow::Borrowed(raw.as_slice())),
  };
  encode_key(&datum, &mut out).map_err(|_| Error::Internal("memcomparable key encoding"))?;
  Ok(out)
}

fn or_chain_len(plan: &PlanRef<'_>, root: ExprId) -> usize {
  let mut count = 0usize;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::Or(left, right)) => {
        stack.push(*left);
        stack.push(*right);
      }
      Some(_) => count = count.saturating_add(1),
      None => {}
    }
  }
  count
}

fn next_key(key: &[u8]) -> Vec<u8> {
  match strinc(key) {
    Some(next) => next,
    None => {
      let mut out = key.to_vec();
      out.push(0xFF);
      out
    }
  }
}

/// Sorts and merges ranges into a non-overlapping sequence.
pub fn normalize(mut range_li: Vec<KeyRange>) -> Vec<KeyRange> {
  range_li.sort_by(|left, right| {
    left
      .begin
      .as_key()
      .unwrap_or_default()
      .cmp(right.begin.as_key().unwrap_or_default())
  });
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
  if lower_below_upper(&range.begin, &range.end) {
    Ok(range)
  } else {
    Err(Error::InvalidPlan("empty scope range"))
  }
}
