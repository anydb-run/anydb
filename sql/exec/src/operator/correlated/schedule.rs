use super::*;
use super::in_probe::probe_decorrelated_in_sync;
use super::key::{encode_outer_col_key_into, encode_outer_key_into};
use super::plan::{
  CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryPlan, ScalarAggKey,
};
use super::prefix::fill_outer_stack;
use super::scalar_agg_result::{scalar_agg_full_done, scalar_agg_key_entry_byte, scalar_agg_map_contains};

/// Deduplicated outer correlation keys collected for one bounded batch.
pub(super) struct CollectedScalarAggKeys {
  pub(super) sets: Vec<Option<HashSet<ScalarAggKey>>>,
  pub(super) byte: usize,
  pub(super) rows_consumed: usize,
  pub(super) overflow: bool,
}

/// Collects deduplicated scalar aggregate keys for the given outer row ranges
/// until the inline key budget is reached.
pub(super) async fn collect_scalar_agg_keys<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  plan_li: &[CorrelatedSubqueryPlan<B>],
  outer: &OuterRowCell,
  parent_outer: Option<&OuterRowCell>,
  source_li: &[(&DataChunk, usize, usize)],
  cap: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<CollectedScalarAggKeys> {
  let mut sets: Vec<Option<HashSet<ScalarAggKey>>> = (0..plan_li.len()).map(|_| None).collect();
  let mut byte = 0usize;
  let mut rows_consumed = 0usize;
  let mut key_buf = ScalarAggKey::new();
  let mut expr_key_buf = Vec::new();
  let mut row_buf = DataRow::new();
  let any_expr_key = plan_li.iter().any(|plan| {
    matches!(
      &plan.mode,
      CorrelatedExecMode::HashScalarAgg(agg)
        if !scalar_agg_full_done(agg)
          && agg
            .outer_key_li
            .iter()
            .any(|key| matches!(key, OuterKeyExpr::Expr(_)))
    )
  });
  for &(chunk, start, end) in source_li {
    for row_index in start..end {
      chunk.fill_row(row_index, &mut row_buf);
      if any_expr_key {
        fill_outer_stack(Some(outer), parent_outer, &row_buf);
      }
      let mut row_added: Vec<(usize, ScalarAggKey)> = Vec::new();
      let mut row_byte = 0usize;
      let mut row_overflow = false;
      for (plan_idx, plan) in plan_li.iter().enumerate() {
        let CorrelatedExecMode::HashScalarAgg(agg) = &plan.mode else {
          continue;
        };
        if scalar_agg_full_done(agg) {
          continue;
        }
        let direct_outer = agg
          .outer_key_li
          .iter()
          .all(|key| matches!(key, OuterKeyExpr::Col(_)));
        let key_ready = if direct_outer {
          encode_outer_col_key_into(&agg.outer_key_li, &row_buf, &mut key_buf)
        } else {
          encode_outer_key_into(&agg.outer_key_li, &row_buf, &mut expr_key_buf, ctx).await?
        };
        if !key_ready {
          continue;
        }
        let key_slice = if direct_outer {
          key_buf.as_slice()
        } else {
          expr_key_buf.as_slice()
        };
        if scalar_agg_map_contains(agg, key_slice) {
          continue;
        }
        let set = sets[plan_idx].get_or_insert_with(HashSet::default);
        if set.contains(key_slice) {
          continue;
        }
        let cost = scalar_agg_key_entry_byte(key_slice.len());
        if byte.saturating_add(row_byte).saturating_add(cost) > cap {
          row_overflow = true;
          break;
        }
        let owned = ScalarAggKey::from_slice(key_slice);
        set.insert(owned.clone());
        row_added.push((plan_idx, owned));
        row_byte = row_byte.saturating_add(cost);
      }
      if row_overflow {
        for (plan_idx, key) in row_added {
          if let Some(set) = sets[plan_idx].as_mut() {
            set.remove(&key);
          }
        }
        return Ok(CollectedScalarAggKeys {
          sets,
          byte,
          rows_consumed,
          overflow: true,
        });
      }
      byte = byte.saturating_add(row_byte);
      rows_consumed = rows_consumed.saturating_add(1);
    }
  }
  Ok(CollectedScalarAggKeys {
    sets,
    byte,
    rows_consumed,
    overflow: false,
  })
}

/// Stores one correlated subquery result in its slot.
pub(super) fn publish_subquery(subquery: &SubqueryCell, index: usize, value: OwnedDatum) {
  let mut guard = subquery.borrow_mut();
  if guard.len() <= index {
    guard.resize(index.saturating_add(1), OwnedDatum::Null);
  }
  if let Some(slot) = guard.get_mut(index) {
    *slot = value;
  }
}

/// Evaluates one IN left operand, reading a bare column straight from the row.
fn eval_sync_left_value<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left: &ScalarExpr,
  row: &DataRow,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  match left {
    ScalarExpr::Const(value) => Ok(value.clone()),
    ScalarExpr::Col(col) => row.get(*col).cloned().ok_or(Error::RowWidth),
    ScalarExpr::Bound(bound) => {
      let plan_ref = PlanIr::as_ref(&bound.plan);
      if let Some(ExprNode::Column(col)) = plan_ref.expr.node(bound.expr) {
        return row.get(*col as usize).cloned().ok_or(Error::RowWidth);
      }
      left.eval_in(row, ctx)
    }
    _ => left.eval_in(row, ctx),
  }
}

pub(super) struct SyncInBatch<'a, B: KvClient> {
  pub(super) plan_li: &'a mut [CorrelatedSubqueryPlan<B>],
  pub(super) subquery: &'a SubqueryCell,
  pub(super) mode: &'a CorrelatedMode,
  pub(super) direct_in: bool,
}

impl<B: KvClient> SyncInBatch<'_, B> {
  /// Evaluates every plan and the filter or projection for one row without
  /// awaiting, inside the batch ambient scope.
  pub(super) fn eval_row<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    row: &DataRow,
    ctx: &ExecContext<D, P, B>,
    out_li: &mut Vec<DataRow>,
  ) -> Result<()> {
    if self.direct_in {
      let plan = &mut self.plan_li[0];
      let CorrelatedExecMode::HashIn(in_state) = &mut plan.mode else {
        return Err(Error::Invalid("synchronous IN plan is not hash IN"));
      };
      let mut left_val_li: SmallVec<[OwnedDatum; 4]> = SmallVec::with_capacity(plan.left_li.len());
      for left in &plan.left_li {
        left_val_li.push(eval_sync_left_value(left, row, ctx)?);
      }
      let budget = in_state.work_mem.min(ctx.spill_budget()).max(1);
      let verdict = probe_decorrelated_in_sync(in_state, &[], &left_val_li, budget, ctx)?
        .ok_or(Error::Invalid("synchronous IN plan spilled after init"))?;
      if matches!(verdict, OwnedDatum::Bool(true)) {
        out_li.push(row.clone());
      }
      return Ok(());
    }
    for plan in self.plan_li.iter_mut() {
      let CorrelatedExecMode::HashIn(in_state) = &mut plan.mode else {
        return Err(Error::Invalid("synchronous IN plan is not hash IN"));
      };
      let mut left_val_li: SmallVec<[OwnedDatum; 4]> = SmallVec::with_capacity(plan.left_li.len());
      for left in &plan.left_li {
        left_val_li.push(eval_sync_left_value(left, row, ctx)?);
      }
      let budget = in_state.work_mem.min(ctx.spill_budget()).max(1);
      let verdict = probe_decorrelated_in_sync(in_state, &[], &left_val_li, budget, ctx)?
        .ok_or(Error::Invalid("synchronous IN plan spilled after init"))?;
      publish_subquery(self.subquery, plan.index, verdict);
    }
    match self.mode {
      CorrelatedMode::Filter(pred) => {
        if pred.matches_in(row, ctx)? {
          out_li.push(row.clone());
        }
      }
      CorrelatedMode::Project(expr_li) => {
        eval_correlated_project(expr_li, row, ctx, out_li)?;
      }
    }
    Ok(())
  }
}

enum CorrelatedProjectColumn {
  /// Scalar value repeated for every expanded row.
  Scalar(OwnedDatum),
  /// Elements of a set-returning projection expression.
  Spread(Vec<OwnedDatum>),
}

/// Evaluates one correlated projection row, expanding set-returning items.
pub(super) fn eval_correlated_project<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  expr_li: &[ScalarExpr],
  row: &DataRow,
  ctx: &ExecContext<D, P, B>,
  out_li: &mut Vec<DataRow>,
) -> Result<()> {
  if !expr_li.iter().any(|expr| expr.unnest_arg().is_some()) {
    let mut proj = Vec::with_capacity(expr_li.len());
    for expr in expr_li {
      proj.push(expr.eval_in(row, ctx)?);
    }
    out_li.push(proj);
    return Ok(());
  }
  let mut column_li = Vec::with_capacity(expr_li.len());
  let mut spread_cnt = 0usize;
  for expr in expr_li {
    if let Some(target) = expr.unnest_arg() {
      let item_li = unnest_item_li(target.eval_in(row, ctx)?);
      spread_cnt = spread_cnt.max(item_li.len());
      column_li.push(CorrelatedProjectColumn::Spread(item_li));
    } else {
      column_li.push(CorrelatedProjectColumn::Scalar(expr.eval_in(row, ctx)?));
    }
  }
  for index in 0..spread_cnt {
    let mut proj = Vec::with_capacity(column_li.len());
    for column in &column_li {
      proj.push(match column {
        CorrelatedProjectColumn::Scalar(value) => value.clone(),
        CorrelatedProjectColumn::Spread(item_li) => {
          item_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
        }
      });
    }
    out_li.push(proj);
  }
  Ok(())
}

/// One outer row slice evaluated with a shared output batch.
pub(super) struct CorrelatedRowSlice {
  pub(super) start: usize,
  pub(super) end: usize,
  pub(super) mode_sync: bool,
  pub(super) needs_outer_stack: bool,
}
