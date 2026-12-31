//! RPN predicate-range extraction and comparison builders.

use core::mem;

use anydb_base::KeyRange;
use anydb_expr::{BinaryOp, ExprId, ExprNode, ParamValue};

use super::{
  ColumnRange, LikeRange, OR_CHAIN_LIMIT, commute_comparison, comparison_column_range,
  intersect_list, is_text_type, like_column_range, max_lower, min_upper, normalize,
  value::{RangeValue, empty_range, encode_col, literal_value},
};
use crate::{Result, ir::PlanRef};

/// Result of one predicate branch plus whether it was fully SARGable.
pub(super) struct RangeOut {
  pub(super) range_li: Vec<KeyRange>,
  pub(super) full: bool,
  pub(super) leaf_cnt: usize,
}

/// Leading primary-key column of one scan.
#[derive(Debug, Clone, Copy)]
pub(super) struct PruneKey {
  pub(super) key_slot: u32,
}

/// Builds the key ranges implied by one boolean predicate.
///
/// Evaluation uses an explicit RPN stack, so a left-deep `OR` chain with tens
/// of thousands of leaves cannot overflow the thread stack. `None` means the
/// predicate is not SARGable; an empty `Vec` with `full == true` means it is
/// unsatisfiable.
pub(super) fn range_expr(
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

pub(super) fn intersect_range(left: &KeyRange, right: &KeyRange) -> Option<KeyRange> {
  let begin = max_lower(left.begin.clone(), right.begin.clone());
  let end = min_upper(left.end.clone(), right.end.clone());
  let range = KeyRange { begin, end };
  (!range.is_empty()).then_some(range)
}

/// Advances one fixed-width tagged key without truncating a `0xFF` tail.
pub(super) fn next_fixed_tail_key(key: &[u8]) -> Option<Vec<u8>> {
  let split = key.len().checked_sub(mem::size_of::<u64>())?;
  let (head, tail) = key.split_at(split);
  let value = u64::from_be_bytes(tail.try_into().ok()?);
  let next = value.checked_add(1)?;
  let mut out = Vec::with_capacity(key.len());
  out.extend_from_slice(head);
  out.extend_from_slice(&next.to_be_bytes());
  Some(out)
}

fn comparison_range(
  plan: &PlanRef<'_>,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
  key: PruneKey,
  param_value_li: &[Option<ParamValue<'_>>],
) -> Result<Option<(KeyRange, bool)>> {
  let PruneKey { key_slot } = key;
  let (op, column, literal) = if is_column(plan, left, key_slot) {
    (op, left, right)
  } else if is_column(plan, right, key_slot) {
    let Some(op) = commute_comparison(op) else {
      return Ok(None);
    };
    (op, right, left)
  } else {
    return Ok(None);
  };
  let col_ty = plan.expr_ty(column).sql_type;
  let Some(value) = literal_value(plan, literal, param_value_li) else {
    return Ok(None);
  };
  if op == BinaryOp::Like {
    if !is_text_type(col_ty) {
      return Ok(None);
    }
    let Some(pattern) = value.as_text() else {
      return Ok(None);
    };
    let (begin, end, exact) = match like_column_range(pattern, |raw| {
      encode_col(col_ty, &RangeValue::Raw(raw.to_vec()))
        .ok()
        .flatten()
    }) {
      LikeRange::Exact { begin, end } => (begin, end, true),
      LikeRange::Necessary { begin, end } => (begin, end, false),
      LikeRange::Unprunable => return Ok(None),
    };
    let range = KeyRange::with_bound(begin, end);
    return Ok(Some((range, exact)));
  }
  let Some(col_key) = encode_col(col_ty, &value)? else {
    return Ok(None);
  };
  let range = match comparison_column_range(col_ty, &col_key, op) {
    None => return Ok(None),
    Some(ColumnRange::Empty) => return Ok(Some((empty_range(), true))),
    Some(ColumnRange::Bounds { begin, end }) => KeyRange::with_bound(begin, end),
  };
  Ok(Some((range, true)))
}

fn is_column(plan: &PlanRef<'_>, id: ExprId, slot: u32) -> bool {
  matches!(plan.expr.node(id), Some(ExprNode::Column(value)) if *value == slot)
}
