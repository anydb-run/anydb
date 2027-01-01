//! Top-K HNSW ANN plan recognition.

use anydb_catalog::{IndexKind, IndexMeta};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_index::{VectorMetric, decode_hnsw_kind_raw};
use anydb_spi_type::SqlType;
use anydb_sql_ir::{NullOrder, SortDir};

use super::{expr_util::literal_u64, index_merge::TableMetaLookup};
use crate::{
  CorruptIndexMetaError, Error, Result,
  ir::{
    ExprTy, HnswAnnPlan, IndexScanNode, PlanId, PlanIr, PlanNode, PlanRef, ScanNode, Slot, StmtKind,
  },
};

/// One recognized Limit -> Sort -> Project -> Filter* -> Scan chain.
struct Candidate {
  project_id: PlanId,
  scan_id: PlanId,
  filter_li: Vec<ExprId>,
  ann: HnswAnnPlan,
}

/// Rewrites matching `ORDER BY vector_distance(col, query) LIMIT k` scans into
/// HNSW index scans when a published matching HNSW index exists, propagating
/// corrupt HNSW index metadata as [`Error::CorruptIndexMeta`].
pub fn try_plan_hnsw_ann(plan: &mut PlanIr, catalog: &impl TableMetaLookup) -> Result<bool> {
  if plan.node_li.is_empty() || plan.stmt_kind != StmtKind::Select {
    return Ok(false);
  }
  let node_cnt = plan.node_li.len();
  let mut candidate_li = Vec::new();
  for idx in 0..node_cnt {
    let Ok(raw) = u32::try_from(idx) else {
      continue;
    };
    let Some(candidate) = match_limit(plan, PlanId(raw), catalog)? else {
      continue;
    };
    if candidate_li
      .iter()
      .any(|item: &Candidate| item.scan_id == candidate.scan_id)
    {
      continue;
    }
    candidate_li.push(candidate);
  }
  let mut changed = false;
  for candidate in candidate_li {
    changed |= apply_candidate(plan, candidate);
  }
  Ok(changed)
}

/// Rewrites matching `ORDER BY vector_distance(col, query) LIMIT k` scans into
/// HNSW index scans when a published matching HNSW index exists.
pub fn plan_hnsw_ann(plan: &mut PlanIr, catalog: &impl TableMetaLookup) -> bool {
  matches!(try_plan_hnsw_ann(plan, catalog), Ok(true))
}

fn match_limit(
  plan: &PlanIr,
  limit_id: PlanId,
  catalog: &impl TableMetaLookup,
) -> Result<Option<Candidate>> {
  let plan_ref = plan.as_ref();
  let Some(PlanNode::Limit {
    input: sort_id,
    limit: Some(limit_expr),
    offset,
    ties: None,
  }) = plan.node(limit_id)
  else {
    return Ok(None);
  };
  let Some(limit) = literal_u64(&plan_ref, *limit_expr) else {
    return Ok(None);
  };
  let offset = match offset {
    Some(expr) => match literal_u64(&plan_ref, *expr) {
      Some(val) => val,
      None => return Ok(None),
    },
    None => 0,
  };
  let Some(PlanNode::Sort {
    input: project_id,
    key_li,
  }) = plan.node(*sort_id)
  else {
    return Ok(None);
  };
  let Some(keys) = plan_ref
    .sort_key_li
    .get(key_li.start as usize..key_li.end as usize)
  else {
    return Ok(None);
  };
  if keys.len() != 1 {
    return Ok(None);
  }
  let key = keys[0];
  if !matches!(key.dir, SortDir::Default | SortDir::Asc)
    || matches!(key.null_order, NullOrder::First)
  {
    return Ok(None);
  }
  let Some(PlanNode::Project {
    input: project_input,
    item_li,
  }) = plan.node(*project_id)
  else {
    return Ok(None);
  };
  let Some(node) = plan_ref.expr.node(key.expr) else {
    return Ok(None);
  };
  let distance_expr = match node {
    ExprNode::Column(slot) => {
      let Some(item) = plan_ref
        .project_item_li
        .get(item_li.start as usize + *slot as usize)
      else {
        return Ok(None);
      };
      item.expr
    }
    _ => return Ok(None),
  };
  let Some((metric, col_slot, query_expr)) = match_distance_expr(&plan_ref, distance_expr) else {
    return Ok(None);
  };
  let mut cur = *project_input;
  if let Some(PlanNode::Limit {
    input: inner_sort,
    limit: Some(inner_limit),
    offset: None,
    ties: None,
  }) = plan.node(cur)
    && literal_u64(&plan_ref, *inner_limit) == Some(limit.saturating_add(offset))
    && let Some(PlanNode::Sort {
      input: inner_input,
      key_li: inner_keys,
    }) = plan.node(*inner_sort)
    && usize::try_from(inner_keys.end.saturating_sub(inner_keys.start)).ok() == Some(keys.len())
  {
    cur = *inner_input;
  }
  let mut filter_li = Vec::new();
  while let Some(PlanNode::Filter { input, pred }) = plan.node(cur) {
    filter_li.push(*pred);
    if filter_li.len() > 8 {
      return Ok(None);
    }
    cur = *input;
  }
  let Some(PlanNode::Scan(scan)) = plan.node(cur) else {
    return Ok(None);
  };
  let scan_id = cur;
  if !scan.sys_col_li.is_empty() || plan_ref.lock_li.iter().any(|spec| spec.plan == scan_id) {
    return Ok(None);
  }
  let Some(projection) = scan_projection(&plan_ref, scan) else {
    return Ok(None);
  };
  let Some(&vector_col) = projection.get(col_slot) else {
    return Ok(None);
  };
  let Ok(vector_slot) = u32::try_from(col_slot) else {
    return Ok(None);
  };
  let Some(meta) = catalog.table_meta(scan.table_id) else {
    return Ok(None);
  };
  let Some(index) = match_hnsw_index(&meta.index_li, vector_col, metric)? else {
    return Ok(None);
  };
  let ann = HnswAnnPlan {
    index_id: index.index_id,
    vector_col,
    vector_slot,
    query_expr,
    metric,
    limit,
    offset,
  };
  Ok(Some(Candidate {
    project_id: *project_id,
    scan_id,
    filter_li,
    ann,
  }))
}

fn apply_candidate(plan: &mut PlanIr, candidate: Candidate) -> bool {
  let Candidate {
    project_id,
    scan_id,
    filter_li,
    ann,
  } = candidate;
  let (table_id, index_id, schema_sig, col_li, sys_col_li, tier_policy, existing) =
    match plan.node(scan_id) {
      Some(PlanNode::Scan(scan)) => (
        scan.table_id,
        ann.index_id,
        scan.schema_sig,
        scan.col_li.clone(),
        scan.sys_col_li.clone(),
        scan.tier_policy,
        scan.filter,
      ),
      _ => return false,
    };
  let merged = match merge_filters(plan, existing, &filter_li) {
    Some(expr) => expr,
    None => return false,
  };
  let node = PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id,
    index_id,
    schema_sig,
    col_li,
    key_slot: None,
    sys_col_li,
    index_only: false,
    filter: merged,
    tier_policy,
    order_li: Vec::new(),
  }));
  let Some(slot) = plan.node_li.get_mut(scan_id.index()) else {
    return false;
  };
  *slot = node;
  plan.push_hnsw_ann(scan_id, ann);
  if let Some(PlanNode::Project { input, .. }) = plan.node_li.get_mut(project_id.index()) {
    *input = scan_id;
  }
  true
}

fn merge_filters(
  plan: &mut PlanIr,
  existing: Option<ExprId>,
  filter_li: &[ExprId],
) -> Option<Option<ExprId>> {
  let mut merged = existing;
  for &pred in filter_li {
    merged = Some(match merged {
      None => pred,
      Some(previous) => {
        let nullable = plan.expr_ty(previous).nullable || plan.expr_ty(pred).nullable;
        let node = ExprNode::And(previous, pred);
        plan
          .push_expr(
            node,
            ExprTy {
              sql_type: SqlType::Bool,
              nullable,
            },
          )
          .ok()?
      }
    });
  }
  Some(merged)
}

fn scan_projection(plan: &PlanRef<'_>, scan: &ScanNode) -> Option<Vec<anydb_base::ColId>> {
  let start = scan.col_li.start as usize;
  let end = scan.col_li.end as usize;
  plan
    .col_ref_li
    .get(start..end)
    .map(<[anydb_base::ColId]>::to_vec)
}

fn match_hnsw_index(
  index_li: &[IndexMeta],
  vector_col: anydb_base::ColId,
  metric: VectorMetric,
) -> Result<Option<&IndexMeta>> {
  for index in index_li {
    if !index.state.is_public()
      || index.key_col_li.as_slice() != [vector_col]
      || index.expr_raw.is_some()
      || index.pred_raw.is_some()
    {
      continue;
    }
    let IndexKind::Hnsw { raw } = &index.kind else {
      continue;
    };
    let decoded = decode_hnsw_kind_raw(raw).map_err(|err| {
      Error::CorruptIndexMeta(Box::new(CorruptIndexMetaError {
        index: Box::from(index.name.as_str()),
        reason: Box::from(err.to_string()),
      }))
    })?;
    if decoded.registrable && decoded.config.metric == metric {
      return Ok(Some(index));
    }
  }
  Ok(None)
}

fn match_distance_expr(plan: &PlanRef<'_>, expr: ExprId) -> Option<(VectorMetric, usize, ExprId)> {
  let root = strip_result_cast(plan, expr);
  let ExprNode::FuncCall { id, arg_li } = plan.expr.node(root)? else {
    return None;
  };
  let metric = match id {
    FuncId::VecL2Distance => VectorMetric::L2,
    FuncId::VecCosineDistance => VectorMetric::Cosine,
    FuncId::VecNegativeInnerProduct => VectorMetric::InnerProduct,
    _ => return None,
  };
  let args = plan.expr.arg_slice(arg_li.clone())?;
  if args.len() != 2 {
    return None;
  }
  let left_col = column_slot(plan, args[0]);
  let right_col = column_slot(plan, args[1]);
  match (left_col, right_col) {
    (Some(slot), None) if expr_row_independent(plan, args[1]) => {
      Some((metric, slot as usize, args[1]))
    }
    (None, Some(slot)) if expr_row_independent(plan, args[0]) => {
      Some((metric, slot as usize, args[0]))
    }
    _ => None,
  }
}

fn strip_result_cast(plan: &PlanRef<'_>, mut expr: ExprId) -> ExprId {
  while let Some(ExprNode::Cast { arg, .. }) = plan.expr.node(expr) {
    expr = *arg;
  }
  expr
}

fn column_slot(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<u32> {
  loop {
    match plan.expr.node(expr)? {
      ExprNode::Column(slot) => return Some(*slot),
      ExprNode::Cast { arg, .. } => expr = *arg,
      _ => return None,
    }
  }
}

fn expr_row_independent(plan: &PlanRef<'_>, root: ExprId) -> bool {
  if plan.is_set_returning(root) {
    return false;
  }
  let mut stack = vec![root];
  let mut steps = 0usize;
  while let Some(id) = stack.pop() {
    steps += 1;
    if steps > 256 || plan.is_set_returning(id) {
      return false;
    }
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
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
      | ExprNode::Uuid(_) => {}
      ExprNode::Param(slot) => {
        if !matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Literal(_) | Slot::Param(_))
        ) {
          return false;
        }
      }
      ExprNode::Column(_) | ExprNode::SqlUdf(_) => return false,
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::NullIf(left, right)
      | ExprNode::IsDistinct { left, right, .. } => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(arg_li) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend(arg_li.iter().copied());
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let ExprNode::FuncCall { id, .. } = node
          && (id.is_volatile() || *id == FuncId::ExtFunc || matches!(id, FuncId::SqlUdf(_)))
        {
          return false;
        }
        if let Some(arg_li) = plan.expr.arg_slice(range.clone()) {
          stack.extend(arg_li.iter().copied());
        }
      }
    }
  }
  true
}
