//! Partial aggregation pushdown analysis and unified DAG splitting for
//! decorrelated `EXISTS` inner scans.

use anydb_base::{ColId, OwnedDatum, SqlType};
use anydb_expr::{BinaryOp, CollationHint, ColumnHint, ExprId, ExprNode};
use anydb_sql_dialect::SqlDialect;

use super::{
  LocalExec, PushdownPlan, SplitterCtx, TiKvExec, TiKvPushdownSplitter, conjunct_li,
  partial_agg_streamed,
};
use crate::{
  ir::{
    AggFunc, AggItem, ExprTy, PlanId, PlanIr, PlanNode, PlanRef, ScanNode, ScanRoute, Slot,
  },
  opt::{analyze::REQ_TYPE_DAG, read::ReadStrategy},
};

/// Single-column extremum aggregation required to preserve a monotonic bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExistsBoundOp {
  /// `MIN(col)` suffices (e.g. `inner < outer`, `inner <= outer`).
  Min,
  /// `MAX(col)` suffices (e.g. `inner > outer`, `inner >= outer`).
  Max,
  /// Both `MIN(col)` and `MAX(col)` are required (e.g. `inner <> outer`).
  MinMax,
}

impl ExistsBoundOp {
  /// Merges two bound requirements on the same column.
  #[inline]
  pub const fn merge(self, other: Self) -> Self {
    match (self, other) {
      (Self::Min, Self::Min) => Self::Min,
      (Self::Max, Self::Max) => Self::Max,
      _ => Self::MinMax,
    }
  }

  /// Aggregate functions emitted on the wire for this target.
  pub const fn agg_func_li(self) -> &'static [AggFunc] {
    match self {
      Self::Min => &[AggFunc::Min],
      Self::Max => &[AggFunc::Max],
      Self::MinMax => &[AggFunc::Min, AggFunc::Max],
    }
  }
}

/// One column extremum pushed inside a decorrelated `EXISTS` partial aggregate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExistsAggTarget {
  /// Inner scan slot index.
  pub val_slot: u32,
  /// Base-table column identifier for `val_slot`.
  pub val_col: ColId,
  /// Exact SQL type of `val_slot`.
  pub val_ty: SqlType,
  /// Extremum aggregate(s) computed for this column.
  pub op: ExistsBoundOp,
}

/// Partial aggregation shape pushed below a decorrelated `HashExists` operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExistsPartialAggKind {
  /// Residual-free `EXISTS`: `GROUP BY inner_key_li` deduplicates matching keys.
  Dedupe,
  /// Single-column lower bound (`<`, `<=`): `GROUP BY inner_key_li, MIN(col)`.
  Min,
  /// Single-column upper bound (`>`, `>=`): `GROUP BY inner_key_li, MAX(col)`.
  Max,
  /// Single-column `<>`: `GROUP BY inner_key_li, MIN(col), MAX(col)`.
  MinMax,
  /// Lossless multi-column disjunction or merged single-column bounds.
  Multi,
}

/// Raw bound target tuple `(inner_slot, sql_type, extremum_op)`.
type RawBoundTarget = (u32, SqlType, ExistsBoundOp);
/// Borrowed `(col_hints, pk_cols, bound_params)` passed to `split_dag`.
type SplitMeta<'a> = (&'a [ColumnHint], &'a [ColId], &'a [OwnedDatum]);

/// Pushdown specification for a decorrelated `EXISTS` inner base-table scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExistsPartialAggSpec {
  /// Aggregation strategy to execute inside the coprocessor.
  pub kind: ExistsPartialAggKind,
  /// Correlation key column slots on the base scan.
  pub key_slot_li: Vec<u32>,
  /// Base-table column identifiers aligned with `key_slot_li`.
  pub key_col_li: Vec<ColId>,
  /// Inner column slot compared in single-column mode.
  pub val_slot: Option<u32>,
  /// Base-table column identifier for `val_slot`.
  pub val_col: Option<ColId>,
  /// SQL type of `val_slot`.
  pub val_ty: Option<SqlType>,
  /// Exact per-column extremum targets in emission order.
  pub target_li: Vec<ExistsAggTarget>,
}

/// Whether `MIN`/`MAX` over `ty` preserves exact SQL 3VL comparison semantics.
///
/// Floats have signed-zero / `NaN` edge cases and text uses collation-sensitive
/// comparison, so only exact binary-comparable types qualify.
pub const fn binary_ne_minmax_safe(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::Oid
      | SqlType::Uuid
      | SqlType::Bytea
      | SqlType::Numeric
  )
}

/// Checks whether `val_slot` has an exact, pushable `MIN`/`MAX` wire type.
fn val_slot_minmax_safe(
  col_id: ColId,
  hint: Option<&ColumnHint>,
  val_ty: SqlType,
) -> Option<ColId> {
  if !binary_ne_minmax_safe(val_ty) {
    return None;
  }
  if let Some(hint) = hint {
    if !hint.is_numeric_pushable() || hint.collation == CollationHint::Locale {
      return None;
    }
  } else if val_ty == SqlType::Numeric {
    return None;
  }
  Some(col_id)
}

/// Checks whether a key slot can safely appear in `GROUP BY` inside TiKV.
fn key_slot_safe(hint: Option<&ColumnHint>, fallback_ty: SqlType) -> bool {
  match hint {
    Some(hint) => {
      !matches!(hint.kind, SqlType::Float4 | SqlType::Float8)
        && hint.is_numeric_pushable()
        && hint.collation != CollationHint::Locale
    }
    None => !matches!(
      fallback_ty,
      SqlType::Float4 | SqlType::Float8 | SqlType::Numeric | SqlType::Unknown
    ),
  }
}

/// Classifies a decorrelated `EXISTS` base-table scan for `PartialAgg` pushdown.
pub fn analyze_exists_partial_agg(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  key_slot_li: &[u32],
  val_spec: Option<(u32, SqlType)>,
  col_hint_li: &[ColumnHint],
) -> Option<ExistsPartialAggSpec> {
  match val_spec {
    None => ExistsPartialAggSpec::analyze_bounds(plan, scan_id, key_slot_li, &[], col_hint_li),
    Some((slot, ty)) => ExistsPartialAggSpec::analyze_bounds(
      plan,
      scan_id,
      key_slot_li,
      &[(slot, ty, ExistsBoundOp::MinMax)],
      col_hint_li,
    ),
  }
}

impl ExistsPartialAggSpec {
  /// Classifies a decorrelated `EXISTS` scan with arbitrary exact extremum
  /// targets (`Dedupe`, `Min`, `Max`, `MinMax`, or lossless `Multi`).
  pub fn analyze_bounds(
    plan: &PlanRef<'_>,
    scan_id: PlanId,
    key_slot_li: &[u32],
    raw_target_li: &[(u32, SqlType, ExistsBoundOp)],
    col_hint_li: &[ColumnHint],
  ) -> Option<Self> {
    if key_slot_li.is_empty() || plan.is_rls_scan(scan_id) {
      return None;
    }
    let PlanNode::Scan(scan) = plan.node(scan_id)? else {
      return None;
    };
    let col_slice = plan
      .col_ref_li
      .get(scan.col_li.start as usize..scan.col_li.end as usize)?;
    let mut key_col_li = Vec::with_capacity(key_slot_li.len());
    for &slot in key_slot_li {
      let idx = usize::try_from(slot).ok()?;
      let &col_id = col_slice.get(idx)?;
      let hint = col_hint_li.get(idx);
      let fallback_ty = hint.map_or(SqlType::Unknown, |item| item.kind);
      if !key_slot_safe(hint, fallback_ty) {
        return None;
      }
      key_col_li.push(col_id);
    }
    let mut target_li: Vec<ExistsAggTarget> = Vec::with_capacity(raw_target_li.len());
    for &(val_slot, val_ty, op) in raw_target_li {
      let idx = usize::try_from(val_slot).ok()?;
      let &raw_col_id = col_slice.get(idx)?;
      let val_col = val_slot_minmax_safe(raw_col_id, col_hint_li.get(idx), val_ty)?;
      if let Some(existing) = target_li.iter_mut().find(|t| t.val_slot == val_slot) {
        if existing.val_ty != val_ty {
          return None;
        }
        existing.op = existing.op.merge(op);
      } else {
        target_li.push(ExistsAggTarget {
          val_slot,
          val_col,
          val_ty,
          op,
        });
      }
    }
    let (kind, val_slot, val_col, val_ty) = match target_li.as_slice() {
      [] => (ExistsPartialAggKind::Dedupe, None, None, None),
      [single] => {
        let kind = match single.op {
          ExistsBoundOp::Min => ExistsPartialAggKind::Min,
          ExistsBoundOp::Max => ExistsPartialAggKind::Max,
          ExistsBoundOp::MinMax => ExistsPartialAggKind::MinMax,
        };
        (
          kind,
          Some(single.val_slot),
          Some(single.val_col),
          Some(single.val_ty),
        )
      }
      _ => (ExistsPartialAggKind::Multi, None, None, None),
    };
    Some(Self {
      kind,
      key_slot_li: key_slot_li.to_vec(),
      key_col_li,
      val_slot,
      val_col,
      val_ty,
      target_li,
    })
  }

  /// Extracts lossless extremum targets from a residual predicate expression.
  ///
  /// Supports:
  /// - Single comparison: `<>`, `<`, `<=`, `>`, `>=` (either orientation).
  /// - Same-direction conjunction on one column: e.g. `a > o.x AND a >= o.y`.
  /// - Lossless multi-column disjunction: `a > o.x OR b < o.y OR c <> o.z`
  ///   (existential quantification distributes over `OR`).
  ///
  /// Cross-column `AND` conjunctions and mixed-direction `AND` bounds are
  /// rejected because a single extremum row cannot witness both predicates.
  pub fn extract_residual_targets(
    plan: &PlanRef<'_>,
    residual_expr: ExprId,
    col_map: &[u32],
    inner_width: usize,
  ) -> Option<Vec<RawBoundTarget>> {
    if matches!(plan.expr.node(residual_expr), Some(ExprNode::Or(..))) {
      let mut branches = Vec::new();
      split_or_exprs(plan, residual_expr, &mut branches);
      let mut targets = Vec::with_capacity(branches.len());
      for branch in branches {
        let t = classify_single_bound(plan, branch, col_map, inner_width)?;
        targets.push(t);
      }
      return (!targets.is_empty()).then_some(targets);
    }
    let conj_li = conjunct_li(plan, residual_expr);
    let mut targets: Vec<(u32, SqlType, ExistsBoundOp)> = Vec::with_capacity(conj_li.len());
    for conj in conj_li {
      let (slot, ty, op) = classify_single_bound(plan, conj, col_map, inner_width)?;
      if let Some((prev_slot, prev_ty, prev_op)) = targets.first_mut() {
        // Cross-column AND or conflicting directions (e.g. Min + Max or MinMax)
        // cannot be answered from one extremum row without false positives.
        if *prev_slot != slot
          || *prev_ty != ty
          || *prev_op != op
          || op == ExistsBoundOp::MinMax
        {
          return None;
        }
      } else {
        targets.push((slot, ty, op));
      }
    }
    (!targets.is_empty()).then_some(targets)
  }

  /// Builds a minimal [`PlanIr`] and unified [`PushdownPlan`] for this
  /// `EXISTS` partial aggregate without cloning the enclosing query plan.
  pub fn split_dag<D: SqlDialect>(
    &self,
    plan: &PlanRef<'_>,
    scan: &ScanNode,
    meta: SplitMeta<'_>,
    read: ReadStrategy,
  ) -> Option<(PlanIr, PushdownPlan)> {
    let col_hint_li = meta.0.to_vec();
    let primary_col_id_li = meta.1.to_vec();
    let param_value_li = meta.2;
    let mut mini = PlanIr::new();
    let mut slot_remap: Vec<Option<u32>> = vec![None; plan.slot_li.len()];
    let new_filter = match scan.filter {
      Some(f) => Some(copy_expr_subgraph(plan, &mut mini, f, &mut slot_remap)?),
      None => None,
    };
    mini.param_li = plan.param_li.to_vec();
    let col_slice = plan
      .col_ref_li
      .get(scan.col_li.start as usize..scan.col_li.end as usize)?;
    let col_end = u32::try_from(col_slice.len()).ok()?;
    mini.col_ref_li.extend_from_slice(col_slice);
    let mut mini_scan = scan.clone();
    mini_scan.col_li = 0..col_end;
    mini_scan.filter = new_filter;
    let mini_scan_id = mini.push_node(PlanNode::Scan(Box::new(mini_scan))).ok()?;
    mini.root = mini_scan_id;

    let pred_li = new_filter
      .map(|f| conjunct_li(&mini.as_ref(), f))
      .unwrap_or_default();
    if !pred_li.is_empty() {
      let splitter_ctx = SplitterCtx {
        col_hint_li: col_hint_li.clone(),
        param_value_li: param_value_li.to_vec(),
        table_scan_pushdown_ok: true,
        ..SplitterCtx::default()
      };
      if pred_li
        .iter()
        .any(|&pred| !TiKvPushdownSplitter::<D>::pred_pushdown_safe(mini.as_ref(), pred, &splitter_ctx))
      {
        return None;
      }
    }

    let mut group_by_li = Vec::with_capacity(self.key_slot_li.len());
    for &slot in &self.key_slot_li {
      let hint = col_hint_li.get(slot as usize);
      let sql_type = hint.map_or(SqlType::Unknown, |h| h.kind);
      let expr = mini
        .push_expr(
          ExprNode::Column(slot),
          ExprTy {
            sql_type,
            nullable: true,
          },
        )
        .ok()?;
      group_by_li.push(expr);
    }

    let mut agg_li = Vec::new();
    for target in &self.target_li {
      let val_expr = mini
        .push_expr(
          ExprNode::Column(target.val_slot),
          ExprTy {
            sql_type: target.val_ty,
            nullable: true,
          },
        )
        .ok()?;
      for &func in target.op.agg_func_li() {
        let item_idx = u32::try_from(mini.agg_item_li.len()).ok()?;
        mini.agg_item_li.push(AggItem {
          func,
          arg: Some(val_expr),
          delim: None,
          distinct: false,
          filter: None,
          order_li: 0..0,
          within_group_dir: None,
        });
        let ref_idx = u32::try_from(mini.agg_ref_li.len()).ok()?;
        mini.agg_ref_li.push(item_idx);
        agg_li.push(ref_idx);
      }
    }

    let streamed = match mini.node(mini_scan_id) {
      Some(PlanNode::Scan(s)) => partial_agg_streamed(
        &mini.as_ref(),
        Some(s),
        false,
        &group_by_li,
        &pred_li,
        &col_hint_li,
      ),
      _ => false,
    };

    let mut exec_li = Vec::with_capacity(3);
    exec_li.push(TiKvExec::TableScan {
      desc: false,
      primary_col_id_li: primary_col_id_li.clone(),
      scope_id: scan.scope_id,
    });
    if !pred_li.is_empty() {
      exec_li.push(TiKvExec::Selection { pred_li });
    }
    let out_len = u32::try_from(group_by_li.len().saturating_add(agg_li.len())).ok()?;
    exec_li.push(TiKvExec::PartialAgg {
      group_by_li,
      agg_li,
      streamed,
    });
    let pushdown = PushdownPlan {
      exec_li,
      local_li: Vec::<LocalExec>::new(),
      read,
      range_li: Vec::new(),
      paging_size: 0,
      scope_id: scan.scope_id,
      has_join: false,
      runtime_filter: None,
      output_offset_li: (0..out_len).collect(),
      out_field_li: Vec::new(),
      primary_col_id_li,
      req_type: REQ_TYPE_DAG,
      scan_route: ScanRoute::HotTiKv,
      scan_plan_id: Some(PlanId(0)),
      scan_table_id: Some(scan.table_id),
    };
    Some((mini, pushdown))
  }
}

fn split_or_exprs(plan: &PlanRef<'_>, root: ExprId, out: &mut Vec<ExprId>) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::Or(l, r)) => {
        stack.push(*r);
        stack.push(*l);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
}

fn classify_single_bound(
  plan: &PlanRef<'_>,
  expr: ExprId,
  col_map: &[u32],
  inner_width: usize,
) -> Option<(u32, SqlType, ExistsBoundOp)> {
  let ExprNode::Binary { op, left, right } = plan.expr.node(expr)? else {
    return None;
  };
  let (inner_left, inner_id, outer_id) = match (
    direct_col(plan, *left),
    direct_col(plan, *right),
    is_outer_only(plan, *left),
    is_outer_only(plan, *right),
  ) {
    (Some(c), None, false, true) => (true, c, *right),
    (None, Some(c), true, false) => (false, c, *left),
    _ => return None,
  };
  let _ = outer_id;
  let inner_slot = col_map.get(inner_id as usize).copied().unwrap_or(inner_id);
  if inner_slot as usize >= inner_width {
    return None;
  }
  let left_ty = plan.expr_ty(*left).sql_type;
  let right_ty = plan.expr_ty(*right).sql_type;
  if left_ty == SqlType::Unknown || left_ty != right_ty || !binary_ne_minmax_safe(left_ty) {
    return None;
  }
  let agg_op = match (op, inner_left) {
    (BinaryOp::Ne, _) => ExistsBoundOp::MinMax,
    (BinaryOp::Lt | BinaryOp::Le, true) | (BinaryOp::Gt | BinaryOp::Ge, false) => {
      ExistsBoundOp::Min
    }
    (BinaryOp::Gt | BinaryOp::Ge, true) | (BinaryOp::Lt | BinaryOp::Le, false) => {
      ExistsBoundOp::Max
    }
    _ => return None,
  };
  Some((inner_slot, left_ty, agg_op))
}

fn direct_col(plan: &PlanRef<'_>, expr: ExprId) -> Option<u32> {
  match plan.expr.node(expr)? {
    ExprNode::Column(slot) => Some(*slot),
    _ => None,
  }
}

fn is_outer_only(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut saw_outer = false;
  let mut ok = true;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::Column(_)) => {
        ok = false;
        break;
      }
      Some(ExprNode::Param(s)) => match plan.slot_li.get(*s as usize) {
        Some(Slot::OuterRef(o)) if o.depth == 1 => saw_outer = true,
        Some(Slot::Literal(_) | Slot::Param(_)) => {}
        _ => {
          ok = false;
          break;
        }
      },
      Some(ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. }) => {
        stack.push(*arg);
      }
      Some(
        ExprNode::Binary { left, right, .. }
        | ExprNode::And(left, right)
        | ExprNode::Or(left, right),
      ) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(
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
        | ExprNode::Uuid(_),
      ) => {}
      _ => {
        ok = false;
        break;
      }
    }
  }
  ok && saw_outer
}

/// Copies only the expression subgraph rooted at `expr` into `dst`, keeping
/// memory proportional to the scan filter instead of the whole query plan.
fn copy_expr_subgraph(
  src: &PlanRef<'_>,
  dst: &mut PlanIr,
  expr: ExprId,
  slot_remap: &mut [Option<u32>],
) -> Option<ExprId> {
  let node = src.expr.node(expr)?.clone();
  let ty = src.expr_ty(expr);
  let mapped = match node {
    ExprNode::Param(s) => {
      let slot_idx = s as usize;
      let existing = *slot_remap.get(slot_idx)?;
      let new_slot = match existing {
        Some(ns) => ns,
        None => {
          let val = src.slot_li.get(slot_idx)?.clone();
          let ns = u32::try_from(dst.slot_li.len()).ok()?;
          dst.slot_li.push(val);
          slot_remap[slot_idx] = Some(ns);
          ns
        }
      };
      ExprNode::Param(new_slot)
    }
    ExprNode::Unary { op, arg } => ExprNode::Unary {
      op,
      arg: copy_expr_subgraph(src, dst, arg, slot_remap)?,
    },
    ExprNode::Not(arg) => ExprNode::Not(copy_expr_subgraph(src, dst, arg, slot_remap)?),
    ExprNode::Cast { arg, to, type_mod } => ExprNode::Cast {
      arg: copy_expr_subgraph(src, dst, arg, slot_remap)?,
      to,
      type_mod,
    },
    ExprNode::Binary { op, left, right } => ExprNode::Binary {
      op,
      left: copy_expr_subgraph(src, dst, left, slot_remap)?,
      right: copy_expr_subgraph(src, dst, right, slot_remap)?,
    },
    ExprNode::And(l, r) => ExprNode::And(
      copy_expr_subgraph(src, dst, l, slot_remap)?,
      copy_expr_subgraph(src, dst, r, slot_remap)?,
    ),
    ExprNode::Or(l, r) => ExprNode::Or(
      copy_expr_subgraph(src, dst, l, slot_remap)?,
      copy_expr_subgraph(src, dst, r, slot_remap)?,
    ),
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => ExprNode::IsDistinct {
      left: copy_expr_subgraph(src, dst, left, slot_remap)?,
      right: copy_expr_subgraph(src, dst, right, slot_remap)?,
      negated,
    },
    ExprNode::NullIf(l, r) => ExprNode::NullIf(
      copy_expr_subgraph(src, dst, l, slot_remap)?,
      copy_expr_subgraph(src, dst, r, slot_remap)?,
    ),
    ExprNode::Coalesce(r) => {
      let args = src.expr.arg_slice(r)?.to_vec();
      let mut out = Vec::with_capacity(args.len());
      for a in args {
        out.push(copy_expr_subgraph(src, dst, a, slot_remap)?);
      }
      let start = u32::try_from(dst.expr_arg_li.len()).ok()?;
      dst.expr_arg_li.extend(out);
      let end = u32::try_from(dst.expr_arg_li.len()).ok()?;
      ExprNode::Coalesce(start..end)
    }
    ExprNode::FuncCall { id, arg_li } => {
      let args = src.expr.arg_slice(arg_li)?.to_vec();
      let mut out = Vec::with_capacity(args.len());
      for a in args {
        out.push(copy_expr_subgraph(src, dst, a, slot_remap)?);
      }
      let start = u32::try_from(dst.expr_arg_li.len()).ok()?;
      dst.expr_arg_li.extend(out);
      let end = u32::try_from(dst.expr_arg_li.len()).ok()?;
      ExprNode::FuncCall {
        id,
        arg_li: start..end,
      }
    }
    ExprNode::Case { .. } | ExprNode::SqlUdf(_) => return None,
    other => other,
  };
  dst.push_expr(mapped, ty).ok()
}
