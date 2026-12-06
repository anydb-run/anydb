//! Top-N detection shared by the splitter: window partition top-N and vector top-N.

use core::slice;

use anydb_expr::{ExprId, ExprNode, FuncId};

use super::*;
use crate::ir::{PlanId, PlanRef, WindowFunc, WindowNode};

/// Extracts a `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` top-N.
///
/// `RANK` and `DENSE_RANK` are intentionally excluded: ties can produce more
/// than `k` rows, so a per-partition truncation would drop valid rows.
pub fn detect_partition_top_n(
  plan: &PlanRef<'_>,
  window: &WindowNode,
  k: Option<u64>,
) -> Option<PartitionTopN> {
  let k = k?;
  if k == 0 || window.window_li.end.saturating_sub(window.window_li.start) != 1 {
    return None;
  }
  if let Some(index) = (window.window_li.start..window.window_li.end).next() {
    let window_ref = plan.window_ref_li.get(index as usize)?;
    let item: &WindowItem = plan.window_item_li.get(*window_ref as usize)?;
    if item.func != WindowFunc::RowNumber
      || item.partition_li.end <= item.partition_li.start
      || item.order_li.end <= item.order_li.start
    {
      return None;
    }
    let mut partition_by = Vec::new();
    for expr_index in item.partition_li.start..item.partition_li.end {
      let expr = plan.expr_ref_li.get(expr_index as usize)?;
      match plan.expr.node(*expr) {
        Some(ExprNode::Column(slot)) => partition_by.push(*slot),
        _ => return None,
      }
    }
    let mut order_li = Vec::new();
    for key_index in item.order_li.start..item.order_li.end {
      if let Some(key) = plan.sort_key_li.get(key_index as usize) {
        order_li.push(*key);
      }
    }
    return Some(PartitionTopN {
      partition_by,
      order_li,
      k,
    });
  }
  None
}

/// Resolves a sort key that projects a hidden item back to its expression.
pub(crate) fn resolve_sort_expr(plan: &PlanRef<'_>, input: PlanId, expr: ExprId) -> ExprId {
  let Some(ExprNode::Column(slot)) = plan.expr.node(expr) else {
    return expr;
  };
  let Some(PlanNode::Project { item_li, .. }) = plan.node(input) else {
    return expr;
  };
  let Some(index) = item_li.start.checked_add(*slot) else {
    return expr;
  };
  if index >= item_li.end {
    return expr;
  }
  plan
    .project_item_li
    .get(index as usize)
    .map_or(expr, |item| item.expr)
}

/// Extracts a vector `ORDER BY distance LIMIT k`.
pub fn detect_vector_top_n(
  plan: &PlanRef<'_>,
  sort_key_li: &[SortKey],
  k: Option<u64>,
) -> Option<VectorTopN> {
  let k = k?;
  let key = sort_key_li.first()?;
  if !matches!(key.dir, SortDir::Asc | SortDir::Default) {
    return None;
  }
  let metric = match plan.expr.node(key.expr)? {
    ExprNode::FuncCall { id, .. } if is_vector_metric(*id) => *id,
    _ => return None,
  };
  Some(VectorTopN { metric, k })
}

pub(crate) fn is_vector_metric(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::VecL1Distance
      | FuncId::VecL2Distance
      | FuncId::VecCosineDistance
      | FuncId::VecNegativeInnerProduct
  )
}

pub(crate) fn window_limit(
  plan: &PlanRef<'_>,
  window: &WindowNode,
  filter_li: &[ExprId],
) -> Option<u64> {
  filter_li
    .iter()
    .find_map(|filter| partition_limit(plan, window, slice::from_ref(filter)))
    .or_else(|| {
      window
        .qualify
        .and_then(|qualify| qualify_limit(plan, qualify))
    })
}

pub(crate) fn qualify_limit(plan: &PlanRef<'_>, qualify: ExprId) -> Option<u64> {
  for conjunct in conjunct_li(plan, qualify) {
    let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(conjunct) else {
      continue;
    };
    if !matches!(op, BinaryOp::Le | BinaryOp::Lt) {
      continue;
    }
    // Only a bound parameter addresses the slot pool; a column slot is a
    // different namespace and must not be looked up here.
    let ExprNode::Param(slot) = plan.expr.node(*left)? else {
      continue;
    };
    if !matches!(plan.slot_li.get(*slot as usize), Some(Slot::Window(_))) {
      continue;
    }
    let Some(value) = literal_u64(plan, *right) else {
      continue;
    };
    return Some(if *op == BinaryOp::Lt {
      value.saturating_sub(1)
    } else {
      value
    });
  }
  None
}

pub(crate) fn partition_limit(
  plan: &PlanRef<'_>,
  window: &WindowNode,
  filter_li: &[ExprId],
) -> Option<u64> {
  for filter in filter_li {
    for conjunct in conjunct_li(plan, *filter) {
      let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(conjunct) else {
        continue;
      };
      if !matches!(op, BinaryOp::Le | BinaryOp::Lt) {
        continue;
      }
      let Some(ExprNode::Column(slot)) = plan.expr.node(*left) else {
        continue;
      };
      if *slot < window.input_col_len {
        continue;
      }
      let Some(value) = literal_u64(plan, *right) else {
        continue;
      };
      return Some(if *op == BinaryOp::Lt {
        value.saturating_sub(1)
      } else {
        value
      });
    }
  }
  None
}
