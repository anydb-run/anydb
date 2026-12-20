use super::*;
use super::exists::{exists_ne_outer_col, init_decorrelated_exists};
use super::in_probe::init_decorrelated_in;
use super::key::{
  predicate_has_outer, predicate_may_signal, scalar_expr_has_outer, scalar_expr_may_signal,
};
use super::plan::{
  CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryPlan, CorrelatedSubquerySpec,
  DecorrelatedInStateInner, ScalarAggKey,
};
use super::prefix::fill_outer_stack;
use super::scalar_agg_result::{
  ensure_decorrelated_scalar_agg_keys_owned, release_filtered_scalar_agg, scalar_agg_full_done,
  scalar_agg_total_result_byte,
};
use super::schedule::{
  CorrelatedRowSlice, SyncInBatch, collect_scalar_agg_keys, eval_correlated_project,
  publish_subquery,
};

/// Evaluates correlated scalar, `EXISTS`, and `IN` subqueries per outer row or in one pass.
pub struct CorrelatedSubqueryExec<B: KvClient = TiKvClient> {
  pub(super) out_ty: Vec<SqlType>,
  pub(super) input: Box<PhysExec<B>>,
  pub(super) mode: CorrelatedMode,
  pub(super) plan_li: Vec<CorrelatedSubqueryPlan<B>>,
  pub(super) outer: OuterRowCell,
  pub(super) parent_outer: Option<OuterRowCell>,
  pub(super) subquery: SubqueryCell,
  /// Outer chunks pulled ahead while a filtered scalar aggregate collects the
  /// complete set of outer keys for one inner scan.
  pub(super) prefetch_li: VecDeque<DataChunk>,
  /// Chunk bytes currently held in `prefetch_li`.
  pub(super) prefetch_byte: usize,
}

impl<B: KvClient> CorrelatedSubqueryExec<B> {
  /// Creates the operator.
  pub fn new(spec: CorrelatedSubquerySpec<B>) -> Self {
    Self {
      out_ty: spec.out_ty,
      input: spec.input,
      mode: spec.mode,
      plan_li: spec.plan_li,
      outer: spec.outer,
      parent_outer: spec.parent_outer,
      subquery: spec.subquery,
      prefetch_li: VecDeque::new(),
      prefetch_byte: 0,
    }
  }

  /// Restarts the input and every precompiled correlated subplan.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.prefetch_li.clear();
    self.prefetch_byte = 0;
    for plan in &mut self.plan_li {
      plan.cached = None;
      match &mut plan.mode {
        CorrelatedExecMode::PerRow(child) => child.reset()?,
        CorrelatedExecMode::HashExists(exists) => {
          if let Some(inner) = exists.inner.as_mut() {
            inner.reset()?;
          }
          exists.set = None;
          exists.int_table = None;
          exists.row_map = None;
          exists.seen_prefix_key_cnt = 0;
          exists.hash_fallback_disabled = false;
          if let Some(probe) = exists.prefix_probe.as_mut() {
            probe.reset();
          }
        }
        CorrelatedExecMode::HashScalarAgg(agg) => {
          if let Some(inner) = agg.inner.as_mut() {
            inner.reset()?;
          }
          agg.result_map = None;
          agg.result_agg_map = None;
        }
        CorrelatedExecMode::HashIn(in_state) => {
          if let Some(inner) = in_state.inner.as_mut() {
            inner.reset()?;
          }
          if let Some(state) = in_state.state.take()
            && let DecorrelatedInStateInner::Spilled(mut spilled) = state.0
          {
            spilled.spill.clear();
            in_state.spill = Some(spilled.spill);
          }
          if let Some(spill) = in_state.spill.as_mut() {
            spill.clear();
          }
        }
        CorrelatedExecMode::HashQuantified(q) => {
          if let Some(inner) = q.inner.as_mut() {
            inner.reset()?;
          }
          q.state = None;
        }
      }
    }
    self.subquery.borrow_mut().clear();
    Ok(())
  }

  /// Initializes uncorrelated hash-IN plans and reports whether every plan
  /// can probe an in-memory set synchronously.
  ///
  /// When this holds, one input batch runs inside a single ambient evaluation
  /// scope instead of paying a per-row async entry and outer-stack rebuild.
  /// Spilled, correlated or non-`IN` plans keep the generic path.
  async fn init_sync_in_plans<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    if self.parent_outer.is_some() || self.plan_li.is_empty() {
      return Ok(false);
    }
    for plan in &mut self.plan_li {
      let CorrelatedExecMode::HashIn(in_state) = &mut plan.mode else {
        return Ok(false);
      };
      if !in_state.inner_corr_key_li.is_empty() || !in_state.outer_corr_key_li.is_empty() {
        return Ok(false);
      }
      init_decorrelated_in(in_state, ctx).await?;
    }
    Ok(self.plan_li.iter().all(|plan| match &plan.mode {
      CorrelatedExecMode::HashIn(in_state) => in_state.state.as_deref().is_some_and(|state| {
        matches!(
          state.0,
          DecorrelatedInStateInner::IntSet(_) | DecorrelatedInStateInner::Resident(_)
        )
      }),
      _ => false,
    }))
  }

  /// Whether the filter is one direct `IN (subquery)` predicate whose only
  /// input is our single plan, so the verdict needs no slot round-trip.
  fn direct_in_filter(mode: &CorrelatedMode, plan_li: &[CorrelatedSubqueryPlan<B>]) -> bool {
    if plan_li.len() != 1 {
      return false;
    }
    let CorrelatedMode::Filter(pred) = mode else {
      return false;
    };
    let Predicate::Bound(ScalarExpr::Bound(bound)) = &**pred else {
      return false;
    };
    let plan_ref = PlanIr::as_ref(&bound.plan);
    let Some(ExprNode::Param(slot)) = plan_ref.expr.node(bound.expr) else {
      return false;
    };
    let Some(Slot::Subquery(reference)) = plan_ref.slot_li.get(*slot as usize) else {
      return false;
    };
    matches!(reference.kind, SubqueryKind::In) && reference.plan.index() == plan_li[0].index
  }

  /// Whether every plan is a `HashExists` plan and at least one can run via
  /// primary-key prefix probing or has already initialized a hash table.
  ///
  /// Keeping switched `HashExists` plans and still-active `PkExistsProbe`
  /// plans on the same batch loop avoids falling back into the per-row path
  /// when sibling plans transition at different times or after `WorkMemExceeded`.
  fn exists_batch_ready(&self) -> bool {
    !self.plan_li.is_empty()
      && self
        .plan_li
        .iter()
        .all(|plan| matches!(&plan.mode, CorrelatedExecMode::HashExists(_)))
      && self.plan_li.iter().any(|plan| {
        matches!(
          &plan.mode,
          CorrelatedExecMode::HashExists(exists)
            if exists.prefix_active() || exists.hash_ready()
        )
      })
  }

  /// Evaluates one outer batch across `PkExistsProbe` and switched `HashExists`
  /// plans, including mixed batches where sibling plans differ in state.
  ///
  /// Returns `None` when another plan shape is present and the caller must use
  /// the generic correlated-subquery path.
  async fn eval_prefix_batch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<Vec<DataRow>>> {
    if !self.exists_batch_ready() {
      return Ok(None);
    }
    let any_prefix = self.plan_li.iter().any(|plan| {
      matches!(
        &plan.mode,
        CorrelatedExecMode::HashExists(exists) if exists.prefix_active()
      )
    });
    let rows = any_prefix.then(|| chunk.row_iter().collect::<Vec<DataRow>>());
    let mut plan_hit_li: Vec<(usize, Vec<bool>)> = Vec::with_capacity(self.plan_li.len());
    for plan in self.plan_li.iter_mut() {
      let CorrelatedExecMode::HashExists(exists) = &mut plan.mode else {
        return Ok(None);
      };
      let hits = if exists.prefix_active() {
        let Some(rows_ref) = rows.as_deref() else {
          return Ok(None);
        };
        match exists
          .probe_prefix_batch(rows_ref, Some(&self.outer), self.parent_outer.as_ref(), ctx)
          .await?
        {
          Some(hits) => hits,
          None if !exists.prefix_active() => {
            init_decorrelated_exists(exists, ctx).await?;
            probe_exists_hash_chunk(
              exists,
              chunk,
              Some(&self.outer),
              self.parent_outer.as_ref(),
              ctx,
            )
            .await?
          }
          None => return Ok(None),
        }
      } else {
        init_decorrelated_exists(exists, ctx).await?;
        probe_exists_hash_chunk(
          exists,
          chunk,
          Some(&self.outer),
          self.parent_outer.as_ref(),
          ctx,
        )
        .await?
      };
      plan_hit_li.push((plan.index, hits));
    }
    let mode_sync = match &self.mode {
      CorrelatedMode::Filter(pred) => !predicate_may_signal(pred),
      CorrelatedMode::Project(expr_li) => expr_li.iter().all(|expr| !scalar_expr_may_signal(expr)),
    };
    let mode_needs_outer = match &self.mode {
      CorrelatedMode::Filter(pred) => predicate_has_outer(pred),
      CorrelatedMode::Project(expr_li) => expr_li.iter().any(scalar_expr_has_outer),
    };
    let row_cnt = chunk.row_len();
    let mut out_li = Vec::with_capacity(row_cnt);
    if let Some(rows) = rows {
      for (row_index, row) in rows.into_iter().enumerate() {
        ctx.tick(row_index)?;
        if mode_needs_outer {
          fill_outer_stack(Some(&self.outer), self.parent_outer.as_ref(), &row);
        }
        for (index, hits) in &plan_hit_li {
          publish_subquery(&self.subquery, *index, OwnedDatum::Bool(hits[row_index]));
        }
        if mode_sync {
          match &self.mode {
            CorrelatedMode::Filter(pred) => {
              if pred.matches_in(&row, ctx)? {
                out_li.push(row);
              }
            }
            CorrelatedMode::Project(expr_li) => {
              eval_correlated_project(expr_li, &row, ctx, &mut out_li)?;
            }
          }
        } else {
          match &self.mode {
            CorrelatedMode::Filter(pred) => {
              if eval_row_async(ctx, |ctx| pred.matches_in(&row, ctx)).await? {
                out_li.push(row);
              }
            }
            CorrelatedMode::Project(expr_li) => {
              eval_row_async(ctx, |ctx| {
                eval_correlated_project(expr_li, &row, ctx, &mut out_li)
              })
              .await?;
            }
          }
        }
      }
    } else {
      let mut row_buf = DataRow::new();
      for row_index in 0..row_cnt {
        ctx.tick(row_index)?;
        chunk.fill_row(row_index, &mut row_buf);
        if mode_needs_outer {
          fill_outer_stack(Some(&self.outer), self.parent_outer.as_ref(), &row_buf);
        }
        for (index, hits) in &plan_hit_li {
          publish_subquery(&self.subquery, *index, OwnedDatum::Bool(hits[row_index]));
        }
        if mode_sync {
          match &self.mode {
            CorrelatedMode::Filter(pred) => {
              if pred.matches_in(&row_buf, ctx)? {
                out_li.push(row_buf.clone());
              }
            }
            CorrelatedMode::Project(expr_li) => {
              eval_correlated_project(expr_li, &row_buf, ctx, &mut out_li)?;
            }
          }
        } else {
          match &self.mode {
            CorrelatedMode::Filter(pred) => {
              if eval_row_async(ctx, |ctx| pred.matches_in(&row_buf, ctx)).await? {
                out_li.push(row_buf.clone());
              }
            }
            CorrelatedMode::Project(expr_li) => {
              eval_row_async(ctx, |ctx| {
                eval_correlated_project(expr_li, &row_buf, ctx, &mut out_li)
              })
              .await?;
            }
          }
        }
      }
    }
    Ok(Some(out_li))
  }

  /// Pulls outer chunks ahead while a scalar aggregate still needs inner
  /// results, until the buffered bytes reach half of the memory budget.
  ///
  /// Returns whether the input reached EOF, in which case the collected
  /// chunks contain every outer key and one filtered inner scan answers all
  /// of them without first attempting an unrestricted full scan.
  async fn pull_scalar_agg_ahead<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    held_byte: usize,
    allow_ahead: bool,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<(Vec<DataChunk>, bool)> {
    if !allow_ahead
      || !self.prefetch_li.is_empty()
      || !self.plan_li.iter().any(|plan| {
        matches!(&plan.mode, CorrelatedExecMode::HashScalarAgg(agg) if !scalar_agg_full_done(agg))
      })
    {
      return Ok((Vec::new(), false));
    }
    let limit = ctx.work_mem.min(ctx.spill_budget()).max(1);
    let existing = scalar_agg_total_result_byte(&self.plan_li);
    let budget = limit.saturating_sub(existing) / 2;
    let mut chunk_li = Vec::new();
    let mut buffered_byte = held_byte;
    let mut complete = false;
    while buffered_byte < budget.max(1) {
      let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
        complete = true;
        break;
      };
      ctx.checkpoint().await?;
      buffered_byte = buffered_byte.saturating_add(chunk.byte_len());
      chunk_li.push(chunk);
    }
    Ok((chunk_li, complete))
  }

  /// Ensures scalar aggregate results for every distinct outer key in one
  /// input batch before per-row probing, so filtered aggregation scans the
  /// inner pipeline at batch granularity instead of once per outer row.
  async fn prepare_scalar_agg_batch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    allow_ahead: bool,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let (ahead_li, all_outer_known) =
      self.pull_scalar_agg_ahead(chunk.byte_len(), allow_ahead, ctx).await?;
    let limit = ctx.work_mem.min(ctx.spill_budget()).max(1);
    let ahead_byte: usize = ahead_li.iter().map(DataChunk::byte_len).sum();
    let reserved = self
      .prefetch_byte
      .saturating_add(chunk.byte_len())
      .saturating_add(ahead_byte);
    let mut existing = scalar_agg_total_result_byte(&self.plan_li);
    if allow_ahead
      && !all_outer_known
      && existing > 0
      && existing.saturating_add(reserved) > limit.saturating_sub(limit / 4)
    {
      self.release_filtered_scalar_agg_results();
      existing = scalar_agg_total_result_byte(&self.plan_li);
    }
    let remaining = limit.saturating_sub(reserved.saturating_add(existing));
    let key_cap = (remaining / 3).max(1);
    let mut source_li: Vec<(&DataChunk, usize, usize)> =
      Vec::with_capacity(1usize.saturating_add(ahead_li.len()));
    source_li.push((chunk, 0, chunk.row_len()));
    if all_outer_known {
      for ahead in &ahead_li {
        source_li.push((ahead, 0, ahead.row_len()));
      }
    }
    let collected = collect_scalar_agg_keys(
      &self.plan_li,
      &self.outer,
      self.parent_outer.as_ref(),
      &source_li,
      key_cap,
      ctx,
    )
    .await?;
    drop(source_li);
    let overflow = collected.overflow;
    if !overflow {
      self
        .ensure_scalar_agg_key_sets(
          collected.sets,
          all_outer_known,
          reserved,
          collected.byte,
          ctx,
        )
        .await?;
    }
    for chunk in ahead_li {
      self.prefetch_byte = self.prefetch_byte.saturating_add(chunk.byte_len());
      self.prefetch_li.push_back(chunk);
    }
    Ok(overflow)
  }

  /// Ensures collected outer keys against the shared operator budget.
  async fn ensure_scalar_agg_key_sets<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    sets: Vec<Option<HashSet<ScalarAggKey>>>,
    all_outer_known: bool,
    reserved_byte: usize,
    key_byte: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let limit = ctx.work_mem.min(ctx.spill_budget()).max(1);
    let mut needed_li_li = Vec::with_capacity(sets.len());
    for set in sets {
      needed_li_li.push(set.map(|set| set.into_iter().collect::<Vec<_>>()));
    }
    let mut result_total = scalar_agg_total_result_byte(&self.plan_li);
    for (plan, needed_opt) in self.plan_li.iter_mut().zip(needed_li_li) {
      let Some(needed_li) = needed_opt else {
        continue;
      };
      let CorrelatedExecMode::HashScalarAgg(agg) = &mut plan.mode else {
        continue;
      };
      let budget = limit.saturating_sub(
        reserved_byte
          .saturating_add(key_byte)
          .saturating_add(result_total),
      );
      let added =
        ensure_decorrelated_scalar_agg_keys_owned(agg, needed_li, all_outer_known, budget, ctx)
          .await?;
      result_total = result_total.saturating_add(added);
    }
    Ok(())
  }

  /// Evaluates one contiguous outer row range and appends surviving rows.
  async fn eval_correlated_rows<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    slice: CorrelatedRowSlice,
    used_byte: &mut usize,
    out_li: &mut Vec<DataRow>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut row_buf = DataRow::new();
    for row_index in slice.start..slice.end {
      ctx.tick(row_index)?;
      chunk.fill_row(row_index, &mut row_buf);
      eval_correlated_plan_li_opt(
        &mut self.plan_li,
        CorrelatedEvalScope {
          outer: slice.needs_outer_stack.then_some(&self.outer),
          parent_outer: self.parent_outer.as_ref(),
          subquery: &self.subquery,
          used_byte: &mut *used_byte,
        },
        &row_buf,
        ctx,
      )
      .await?;
      if slice.mode_sync {
        match &self.mode {
          CorrelatedMode::Filter(pred) => {
            if pred.matches_in(&row_buf, ctx)? {
              out_li.push(row_buf.clone());
            }
          }
          CorrelatedMode::Project(expr_li) => {
            eval_correlated_project(expr_li, &row_buf, ctx, out_li)?;
          }
        }
      } else {
        match &self.mode {
          CorrelatedMode::Filter(pred) => {
            if eval_row_async(ctx, |ctx| pred.matches_in(&row_buf, ctx)).await? {
              out_li.push(row_buf.clone());
            }
          }
          CorrelatedMode::Project(expr_li) => {
            eval_row_async(ctx, |ctx| {
              eval_correlated_project(expr_li, &row_buf, ctx, out_li)
            })
            .await?;
          }
        }
      }
    }
    Ok(())
  }

  /// Releases filtered scalar aggregate entries that are no longer consumed.
  fn release_filtered_scalar_agg_results(&mut self) {
    for plan in &mut self.plan_li {
      let CorrelatedExecMode::HashScalarAgg(agg) = &mut plan.mode else {
        continue;
      };
      release_filtered_scalar_agg(agg);
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let mut sync_in = None;
    let mode_sync = match &self.mode {
      CorrelatedMode::Filter(pred) => !predicate_may_signal(pred),
      CorrelatedMode::Project(expr_li) => expr_li.iter().all(|expr| !scalar_expr_may_signal(expr)),
    };
    loop {
      let (chunk, from_prefetch) = match self.prefetch_li.pop_front() {
        Some(chunk) => {
          self.prefetch_byte = self.prefetch_byte.saturating_sub(chunk.byte_len());
          (chunk, true)
        }
        None => match next_boxed(&mut self.input, ctx).await? {
          Some(chunk) => (chunk, false),
          None => break,
        },
      };
      ctx.checkpoint().await?;
      let row_cnt = chunk.row_len();
      let mut out_li = Vec::with_capacity(row_cnt);
      let fast = match sync_in {
        Some(value) => value,
        None => {
          let ready = self.init_sync_in_plans(ctx).await?;
          sync_in = Some(ready);
          ready
        }
      };
      if fast {
        let direct_in = Self::direct_in_filter(&self.mode, &self.plan_li);
        let mut batch = SyncInBatch {
          plan_li: &mut self.plan_li,
          subquery: &self.subquery,
          mode: &self.mode,
          direct_in,
        };
        let mut row_buf = DataRow::new();
        eval_batch_async(ctx, row_cnt, |ctx, row_index| {
          if row_index >= chunk.row_len() {
            return Err(Error::RowWidth);
          }
          chunk.fill_row(row_index, &mut row_buf);
          batch.eval_row(&row_buf, ctx, &mut out_li)
        })
        .await?;
      } else {
        if let Some(prefix_out) = self.eval_prefix_batch(&chunk, ctx).await? {
          out_li = prefix_out;
          if !out_li.is_empty() {
            return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), out_li)?));
          }
          continue;
        }
        let mode_needs_outer = match &self.mode {
          CorrelatedMode::Filter(pred) => predicate_has_outer(pred),
          CorrelatedMode::Project(expr_li) => expr_li.iter().any(scalar_expr_has_outer),
        };
        let needs_outer_stack = mode_needs_outer
          || !self.plan_li.iter().all(|plan| match &plan.mode {
            CorrelatedExecMode::HashScalarAgg(agg) => agg.fast_probe,
            CorrelatedExecMode::HashExists(exists) => {
              let outer_direct = exists
                .outer_key_li
                .iter()
                .all(|key| matches!(key, OuterKeyExpr::Col(_)));
              let residual_direct = match exists.residual.as_ref() {
                None => true,
                Some(residual) => exists_ne_outer_col(residual, exists.payload_li.len()).is_some(),
              };
              outer_direct && residual_direct
            }
            _ => false,
          });
        let overflow = self
          .prepare_scalar_agg_batch(&chunk, !from_prefetch, ctx)
          .await?;
        if overflow {
          self.release_filtered_scalar_agg_results();
          let mut start = 0usize;
          while start < row_cnt {
            let limit = ctx.work_mem.min(ctx.spill_budget()).max(1);
            let existing = scalar_agg_total_result_byte(&self.plan_li);
            let reserved = self.prefetch_byte.saturating_add(chunk.byte_len());
            let remaining = limit.saturating_sub(reserved.saturating_add(existing));
            let key_cap = (remaining / 3).max(1);
            let source_li = [(&chunk, start, row_cnt)];
            let collected = collect_scalar_agg_keys(
              &self.plan_li,
              &self.outer,
              self.parent_outer.as_ref(),
              &source_li,
              key_cap,
              ctx,
            )
            .await?;
            if collected.overflow && collected.rows_consumed == 0 {
              return Err(Error::WorkMemExceeded);
            }
            let end = if collected.overflow {
              start.saturating_add(collected.rows_consumed).min(row_cnt)
            } else {
              row_cnt
            };
            self
              .ensure_scalar_agg_key_sets(
                collected.sets,
                false,
                reserved,
                collected.byte,
                ctx,
              )
              .await?;
            let mut used_byte =
              reserved.saturating_add(scalar_agg_total_result_byte(&self.plan_li));
            self
              .eval_correlated_rows(
                &chunk,
                CorrelatedRowSlice {
                  start,
                  end,
                  mode_sync,
                  needs_outer_stack,
                },
                &mut used_byte,
                &mut out_li,
                ctx,
              )
              .await?;
            self.release_filtered_scalar_agg_results();
            start = end;
          }
        } else {
          let reserved = self.prefetch_byte.saturating_add(chunk.byte_len());
          let mut used_byte =
            reserved.saturating_add(scalar_agg_total_result_byte(&self.plan_li));
          self
            .eval_correlated_rows(
              &chunk,
              CorrelatedRowSlice {
                start: 0,
                end: row_cnt,
                mode_sync,
                needs_outer_stack,
              },
              &mut used_byte,
              &mut out_li,
              ctx,
            )
            .await?;
          if self.prefetch_li.is_empty() {
            self.release_filtered_scalar_agg_results();
          }
        }
      }
      if !out_li.is_empty() {
        return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), out_li)?));
      }
    }
    Ok(None)
  }
}

