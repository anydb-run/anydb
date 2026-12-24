#[path = "correlated/exec.rs"]
mod exec;
#[path = "correlated/exists.rs"]
mod exists;
#[path = "correlated/exists_generic.rs"]
mod exists_generic;
#[path = "correlated/exists_int.rs"]
mod exists_int;
#[path = "correlated/exists_partial.rs"]
mod exists_partial;
#[path = "correlated/in_plan.rs"]
mod in_plan;
#[path = "correlated/in_probe.rs"]
mod in_probe;
#[path = "correlated/key.rs"]
mod key;
#[path = "correlated/plan.rs"]
mod plan;
#[path = "correlated/prefix.rs"]
mod prefix;
#[path = "correlated/quantified.rs"]
mod quantified;
#[path = "correlated/scalar_agg.rs"]
mod scalar_agg;
#[path = "correlated/scalar_agg_result.rs"]
mod scalar_agg_result;
#[path = "correlated/schedule.rs"]
mod schedule;
#[path = "correlated/util.rs"]
mod util;

pub use exec::CorrelatedSubqueryExec;
pub use plan::{
  CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryPlan, CorrelatedSubquerySpec,
  DecorrelatedExists, DecorrelatedIn, DecorrelatedQuantified, DecorrelatedScalarAgg,
  ExistsPartialAgg, OuterKeyExpr,
};
pub use prefix::PREFIX_EXISTS_KEY_LIMIT;
pub(crate) use exists::exists_ne_outer_col_ty;
pub(crate) use exists_int::exists_int_key_kind;
pub(crate) use key::direct_col_slot;
pub(crate) use prefix::PkExistsProbe;

use exists::{exists_ne_outer_col, exists_residual_match, init_decorrelated_exists};
use exists_int::{probe_exists_int_chunk, probe_exists_int_row};
use in_probe::{
  in_probe_async, init_decorrelated_in, probe_decorrelated_in, row_in_probe_async,
};
use key::{encode_outer_col_key_into, encode_outer_key_into};
use plan::ScalarAggKey;
use prefix::fill_outer_stack;
use quantified::{
  init_decorrelated_quantified, probe_decorrelated_quantified, quantified_probe_async,
};
use scalar_agg::eval_agg_scalar;
use scalar_agg_result::{ensure_decorrelated_scalar_agg_keys, scalar_agg_total_result_byte};
use schedule::publish_subquery;

/// Borrowed execution state shared by one correlated row evaluation.
struct CorrelatedEvalScope<'a> {
  outer: Option<&'a OuterRowCell>,
  parent_outer: Option<&'a OuterRowCell>,
  subquery: &'a SubqueryCell,
  used_byte: &'a mut usize,
}

/// Evaluates every correlated subquery plan over one outer row and publishes
/// the results into `subquery`, keyed by each plan's slot index.
///
/// The enclosing-row stack is rebuilt only when a plan actually reads an
/// outer cell, so hash-decorrelated plans never clone the row.
pub(crate) async fn eval_correlated_plan_li<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  plan_li: &mut [CorrelatedSubqueryPlan<B>],
  outer: &OuterRowCell,
  parent_outer: Option<&OuterRowCell>,
  subquery: &SubqueryCell,
  row: &[OwnedDatum],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  let mut used_byte = scalar_agg_total_result_byte(plan_li);
  eval_correlated_plan_li_opt(
    plan_li,
    CorrelatedEvalScope {
      outer: Some(outer),
      parent_outer,
      subquery,
      used_byte: &mut used_byte,
    },
    row,
    ctx,
  )
  .await
}

/// Evaluates every plan against one row, optionally skipping the enclosing
/// row stack when no plan can read it.
async fn eval_correlated_plan_li_opt<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  plan_li: &mut [CorrelatedSubqueryPlan<B>],
  scope: CorrelatedEvalScope<'_>,
  row: &[OwnedDatum],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  let CorrelatedEvalScope {
    outer,
    parent_outer,
    subquery,
    used_byte,
  } = scope;
  let limit = ctx.work_mem.min(ctx.spill_budget()).max(1);
  let mut key_buf = Vec::new();
  let mut scalar_key_buf = ScalarAggKey::new();
  // A decorrelated scalar aggregate that probes through direct columns and
  // never reads an enclosing row does not touch the outer stack; every other
  // plan keeps the full stack because a nested derived table can read an
  // enclosing row through an operator with no direct outer reference.
  if let Some(outer) = outer {
    let parent_len = parent_outer.map_or(0, |item| item.borrow().len());
    let mut stack = Vec::with_capacity(1usize.saturating_add(parent_len));
    stack.push(row.to_vec());
    if let Some(parent) = parent_outer {
      stack.extend(parent.borrow().iter().cloned());
    }
    *outer.borrow_mut() = stack;
  }
  for plan in plan_li.iter_mut() {
    ctx.checkpoint().await?;
    if plan.cacheable
      && let Some(value) = plan.cached.clone()
    {
      publish_subquery(subquery, plan.index, value);
      continue;
    }
    let value = match &mut plan.mode {
      CorrelatedExecMode::PerRow(child) => {
        child.reset()?;
        match plan.kind {
          SubqueryKind::Scalar => {
            let row_li = collect_bounded_async(child.as_mut(), ctx, 2).await?;
            if row_li.len() > 1 {
              return Err(Error::CardinalityViolation(
                "more than one row returned by a subquery used as an expression",
              ));
            }
            row_li
              .first()
              .and_then(|values| values.first())
              .cloned()
              .unwrap_or(OwnedDatum::Null)
          }
          SubqueryKind::Exists => {
            let row_li = collect_bounded_async(child.as_mut(), ctx, 1).await?;
            OwnedDatum::Bool(!row_li.is_empty())
          }
          SubqueryKind::In => match plan.left_li.first() {
            Some(left) => {
              let left_value = left.eval_in(row, ctx)?;
              in_probe_async(&left_value, child.as_mut(), ctx).await?
            }
            None => OwnedDatum::Null,
          },
          SubqueryKind::RowIn => {
            row_in_probe_async(&plan.left_li, row, child.as_mut(), ctx).await?
          }
          SubqueryKind::Array => {
            // The array payload must materialize; charge every row so an
            // oversized set fails fast under `work_mem`.
            let row_li = collect_work_mem_async(child.as_mut(), ctx, ctx.work_mem).await?;
            array_value(plan.elem_ty, &row_li, ctx)?
          }
          SubqueryKind::Quantified { op_code, all } => match plan.left_li.first() {
            Some(left) => {
              let left_value = eval_row_async(ctx, |ctx| left.eval_in(row, ctx)).await?;
              quantified_probe_async(&left_value, op_code, all, plan.elem_ty, child.as_mut(), ctx)
                .await?
            }
            None => OwnedDatum::Null,
          },
        }
      }
      CorrelatedExecMode::HashExists(exists) => {
        init_decorrelated_exists(exists, ctx).await?;
        let hit = probe_exists_hash_row(exists, row, &mut scalar_key_buf, &mut key_buf, ctx).await?;
        OwnedDatum::Bool(hit)
      }
      CorrelatedExecMode::HashScalarAgg(agg) => {
        if agg.fast_probe {
          if encode_outer_col_key_into(&agg.outer_key_li, row, &mut scalar_key_buf) {
            let budget = limit.saturating_sub(*used_byte);
            let added = ensure_decorrelated_scalar_agg_keys(
              agg,
              &[scalar_key_buf.as_slice()],
              false,
              budget,
              ctx,
            )
            .await?;
            *used_byte = used_byte.saturating_add(added);
            agg
              .result_map
              .as_ref()
              .and_then(|map| map.get(scalar_key_buf.as_slice()))
              .cloned()
              .unwrap_or_else(|| agg.empty_value.clone())
          } else {
            let budget = limit.saturating_sub(*used_byte);
            let added =
              ensure_decorrelated_scalar_agg_keys(agg, &[], false, budget, ctx).await?;
            *used_byte = used_byte.saturating_add(added);
            agg.empty_value.clone()
          }
        } else if agg.top_project_uses_outer {
          let key_ready = encode_outer_key_into(&agg.outer_key_li, row, &mut key_buf, ctx).await?;
          if key_ready {
            let budget = limit.saturating_sub(*used_byte);
            let added = ensure_decorrelated_scalar_agg_keys(
              agg,
              &[key_buf.as_slice()],
              false,
              budget,
              ctx,
            )
            .await?;
            *used_byte = used_byte.saturating_add(added);
          } else {
            let budget = limit.saturating_sub(*used_byte);
            let added =
              ensure_decorrelated_scalar_agg_keys(agg, &[], false, budget, ctx).await?;
            *used_byte = used_byte.saturating_add(added);
          }
          let row_opt = if key_ready {
            match agg
              .result_agg_map
              .as_ref()
              .and_then(|map| map.get(key_buf.as_slice()))
            {
              Some(entry) => entry.as_deref(),
              None => agg.empty_agg_row.as_deref(),
            }
          } else {
            agg.empty_agg_row.as_deref()
          };
          match row_opt {
            Some(agg_row) => {
              eval_row_async(ctx, |ctx| {
                eval_agg_scalar(agg_row, agg.top_project.as_ref(), ctx)
              })
              .await?
            }
            None => OwnedDatum::Null,
          }
        } else {
          let key_ready = encode_outer_key_into(&agg.outer_key_li, row, &mut key_buf, ctx).await?;
          if key_ready {
            let budget = limit.saturating_sub(*used_byte);
            let added = ensure_decorrelated_scalar_agg_keys(
              agg,
              &[key_buf.as_slice()],
              false,
              budget,
              ctx,
            )
            .await?;
            *used_byte = used_byte.saturating_add(added);
            agg
              .result_map
              .as_ref()
              .and_then(|map| map.get(key_buf.as_slice()))
              .cloned()
              .unwrap_or_else(|| agg.empty_value.clone())
          } else {
            let budget = limit.saturating_sub(*used_byte);
            let added =
              ensure_decorrelated_scalar_agg_keys(agg, &[], false, budget, ctx).await?;
            *used_byte = used_byte.saturating_add(added);
            agg.empty_value.clone()
          }
        }
      }
      CorrelatedExecMode::HashIn(in_state) => {
        init_decorrelated_in(in_state, ctx).await?;
        let mut left_val_li: SmallVec<[OwnedDatum; 4]> =
          SmallVec::with_capacity(plan.left_li.len());
        for left in &plan.left_li {
          left_val_li.push(eval_row_async(ctx, |ctx| left.eval_in(row, ctx)).await?);
        }
        let mut corr_val_li: SmallVec<[OwnedDatum; 2]> =
          SmallVec::with_capacity(in_state.outer_corr_key_li.len());
        let mut corr_null = false;
        for key in &in_state.outer_corr_key_li {
          let val = match key {
            OuterKeyExpr::Col(idx) => row.get(*idx).cloned().unwrap_or(OwnedDatum::Null),
            OuterKeyExpr::Expr(expr) => eval_row_async(ctx, |ctx| expr.eval_in(row, ctx)).await?,
          };
          if val.is_null() {
            corr_null = true;
            break;
          }
          corr_val_li.push(val);
        }
        let verdict = if corr_null {
          OwnedDatum::Bool(false)
        } else {
          probe_decorrelated_in(in_state, &corr_val_li, &left_val_li, ctx).await?
        };
        if matches!(
          plan.kind,
          SubqueryKind::Quantified {
            op_code: 1,
            all: true
          }
        ) {
          match verdict {
            OwnedDatum::Bool(b) => OwnedDatum::Bool(!b),
            other => other,
          }
        } else {
          verdict
        }
      }
      CorrelatedExecMode::HashQuantified(q) => {
        init_decorrelated_quantified(q, ctx).await?;
        let left_val = match plan.left_li.first() {
          Some(left) => eval_row_async(ctx, |ctx| left.eval_in(row, ctx)).await?,
          None => OwnedDatum::Null,
        };
        if q.outer_corr_key_li.is_empty() {
          key_buf.clear();
          probe_decorrelated_quantified(q, key_buf.as_slice(), &left_val, ctx)?
        } else if encode_outer_key_into(&q.outer_corr_key_li, row, &mut key_buf, ctx).await? {
          probe_decorrelated_quantified(q, key_buf.as_slice(), &left_val, ctx)?
        } else {
          OwnedDatum::Bool(q.all)
        }
      }
    };
    if plan.cacheable {
      plan.cached = Some(value.clone());
    }
    publish_subquery(subquery, plan.index, value);
  }
  Ok(())
}

/// Probes one outer row against an already-initialized `HashExists` table.
async fn probe_exists_hash_row<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  exists: &DecorrelatedExists<B>,
  row: &[OwnedDatum],
  scalar_key_buf: &mut ScalarAggKey,
  key_buf: &mut Vec<u8>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  if let Some(table) = exists.int_table.as_ref() {
    return probe_exists_int_row(table, &exists.outer_key_li, row, ctx).await;
  }
  let outer_direct = exists
    .outer_key_li
    .iter()
    .all(|key| matches!(key, OuterKeyExpr::Col(_)));
  let key_ready = if outer_direct {
    encode_outer_col_key_into(&exists.outer_key_li, row, scalar_key_buf)
  } else {
    encode_outer_key_into(&exists.outer_key_li, row, key_buf, ctx).await?
  };
  if !key_ready {
    return Ok(false);
  }
  let key = if outer_direct {
    scalar_key_buf.as_slice()
  } else {
    key_buf.as_slice()
  };
  match (&exists.residual, &exists.row_map) {
    (Some(residual), Some(row_map)) => exists_residual_match(row_map, key, row, residual, ctx),
    _ => Ok(exists.set.as_ref().is_some_and(|set| set.contains(key))),
  }
}

/// Probes one outer `DataChunk` against an already-initialized `HashExists` table.
pub(super) async fn probe_exists_hash_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  exists: &DecorrelatedExists<B>,
  chunk: &DataChunk,
  outer: Option<&OuterRowCell>,
  parent_outer: Option<&OuterRowCell>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Vec<bool>> {
  if let Some(table) = exists.int_table.as_ref() {
    return probe_exists_int_chunk(table, &exists.outer_key_li, chunk, outer, parent_outer, ctx)
      .await;
  }
  let row_cnt = chunk.row_len();
  let mut hits = vec![false; row_cnt];
  let outer_direct = exists
    .outer_key_li
    .iter()
    .all(|key| matches!(key, OuterKeyExpr::Col(_)));
  let residual_direct = match exists.residual.as_ref() {
    None => true,
    Some(residual) => exists_ne_outer_col(residual, exists.payload_li.len()).is_some(),
  };
  let needs_outer = !outer_direct || !residual_direct;
  let mut scalar_key_buf = ScalarAggKey::new();
  let mut key_buf = Vec::new();
  let mut row_buf = DataRow::new();
  for (row_index, hit) in hits.iter_mut().enumerate() {
    ctx.tick(row_index)?;
    chunk.fill_row(row_index, &mut row_buf);
    if needs_outer {
      fill_outer_stack(outer, parent_outer, &row_buf);
    }
    *hit = probe_exists_hash_row(exists, &row_buf, &mut scalar_key_buf, &mut key_buf, ctx).await?;
  }
  Ok(hits)
}

impl<B: KvStore> ExecutorMeta for CorrelatedSubqueryExec<B> {
  fn name(&self) -> &'static str {
    "CorrelatedSubquery"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
