/// Outer-row key extractor used by hash-decorrelated correlated subqueries.
pub enum OuterKeyExpr {
  /// Direct read of enclosing row column `col_slot`.
  Col(usize),
  /// General expression evaluated while `outer` holds the enclosing row.
  Expr(ScalarExpr),
}

/// Single-pass hash set state for a decorrelated `EXISTS` subquery.
pub struct DecorrelatedExists<B: KvClient = TiKvClient> {
  /// Uncorrelated inner pipeline built once with local filters pushed down.
  pub inner: Option<Box<PhysExec<B>>>,
  /// Inner correlation key expressions.
  pub inner_key_li: Vec<ScalarExpr>,
  /// Outer correlation key extractors aligned with `inner_key_li`.
  pub outer_key_li: Vec<OuterKeyExpr>,
  /// Populated on the first outer batch from `inner`.
  pub set: Option<HashSet<Vec<u8>>>,
}

/// Single-pass hash-grouped aggregate state for a decorrelated scalar subquery.
pub struct DecorrelatedScalarAgg<B: KvClient = TiKvClient> {
  /// Uncorrelated inner pipeline built once with local filters pushed down.
  pub inner: Option<Box<PhysExec<B>>>,
  /// Inner correlation key expressions.
  pub inner_key_li: Vec<ScalarExpr>,
  /// Outer correlation key extractors aligned with `inner_key_li`.
  pub outer_key_li: Vec<OuterKeyExpr>,
  /// Ungrouped aggregate specifications inside the subquery.
  pub agg_li: Vec<AggSpec>,
  /// Declared output types of `agg_li`.
  pub agg_out_ty: Vec<SqlType>,
  /// Optional scalar projection applied to finalized aggregate columns.
  pub top_project: Option<ScalarExpr>,
  /// Cached scalar results keyed by encoded non-null correlation tuple.
  pub result_map: Option<HashMap<Vec<u8>, OwnedDatum>>,
  /// Result when no inner row matches or any outer key is `NULL`.
  pub empty_value: OwnedDatum,
}

/// Execution strategy for one correlated subquery.
pub enum CorrelatedExecMode<B: KvClient = TiKvClient> {
  /// Re-runs one precompiled subquery pipeline for every outer row.
  PerRow(Box<PhysExec<B>>),
  /// Evaluates a correlated `EXISTS` subquery in a single pass over the inner table.
  HashExists(DecorrelatedExists<B>),
  /// Evaluates a correlated scalar aggregate subquery in a single hash-grouped pass.
  HashScalarAgg(Box<DecorrelatedScalarAgg<B>>),
}

/// One correlated subquery attached to an outer operator.
pub struct CorrelatedSubqueryPlan<B: KvClient = TiKvClient> {
  /// Evaluation kind.
  pub kind: SubqueryKind,
  /// Left operands of an `IN` / row-`IN` test.
  pub left_li: Vec<ScalarExpr>,
  /// Element type collected by an `ARRAY(SELECT ...)` subquery.
  pub elem_ty: SqlType,
  /// Execution strategy (`PerRow` or single-pass hash decorrelation).
  pub mode: CorrelatedExecMode<B>,
  /// Index into [`SlotValue::subquery_li`].
  pub index: usize,
}

/// Action performed per outer row once correlated subquery slots are populated.
pub enum CorrelatedMode {
  /// Retain rows matching the predicate.
  Filter(Box<Predicate>),
  /// Project each outer row into a new tuple.
  Project(Vec<ScalarExpr>),
}

/// Evaluates correlated scalar, `EXISTS`, and `IN` subqueries per outer row or in one pass.
pub struct CorrelatedSubqueryExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  mode: CorrelatedMode,
  plan_li: Vec<CorrelatedSubqueryPlan<B>>,
  outer: OuterRowCell,
  parent_outer: Option<OuterRowCell>,
  subquery: SubqueryCell,
}

/// Configuration for building [`CorrelatedSubqueryExec`].
pub struct CorrelatedSubquerySpec<B: KvClient = TiKvClient> {
  /// Output column types.
  pub out_ty: Vec<SqlType>,
  /// Upstream input operator.
  pub input: Box<PhysExec<B>>,
  /// Filter or projection evaluated per row.
  pub mode: CorrelatedMode,
  /// Correlated subqueries evaluated before `mode`.
  pub plan_li: Vec<CorrelatedSubqueryPlan<B>>,
  /// Enclosing-row stack cell read by inner [`Slot::OuterRef`] slots.
  pub outer: OuterRowCell,
  /// Enclosing-scope outer stack, if nested inside another correlated operator.
  pub parent_outer: Option<OuterRowCell>,
  /// Shared cell populated for [`Slot::Subquery`] slots.
  pub subquery: SubqueryCell,
}

async fn encode_inner_key_into<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  key_li: &[ScalarExpr],
  row: &[OwnedDatum],
  out: &mut Vec<u8>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  out.clear();
  for key in key_li {
    let value = eval_row_async(ctx, |ctx| key.eval_in(row, ctx)).await?;
    if value.is_null() {
      return Ok(false);
    }
    append_canonical_key(&value, out);
  }
  Ok(true)
}

async fn encode_outer_key_into<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  key_li: &[OuterKeyExpr],
  row: &[OwnedDatum],
  out: &mut Vec<u8>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  out.clear();
  for key in key_li {
    match key {
      OuterKeyExpr::Col(idx) => {
        let value = row.get(*idx).unwrap_or(&OwnedDatum::Null);
        if value.is_null() {
          return Ok(false);
        }
        append_canonical_key(value, out);
      }
      OuterKeyExpr::Expr(expr) => {
        let value = eval_row_async(ctx, |ctx| expr.eval_in(row, ctx)).await?;
        if value.is_null() {
          return Ok(false);
        }
        append_canonical_key(&value, out);
      }
    }
  }
  Ok(true)
}

async fn init_decorrelated_exists<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exists: &mut DecorrelatedExists<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  if exists.set.is_some() {
    return Ok(());
  }
  let mut set = HashSet::default();
  let mut key_buf = Vec::new();
  if let Some(inner) = exists.inner.as_mut() {
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.row_iter() {
        if encode_inner_key_into(&exists.inner_key_li, &row, &mut key_buf, ctx).await?
          && !set.contains(&key_buf)
        {
          set.insert(key_buf.clone());
        }
      }
    }
  }
  exists.set = Some(set);
  Ok(())
}

fn eval_agg_scalar<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg_row: &[OwnedDatum],
  top_project: Option<&ScalarExpr>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  match top_project {
    Some(expr) => expr.eval_in(agg_row, ctx),
    None => Ok(agg_row.first().cloned().unwrap_or(OwnedDatum::Null)),
  }
}

async fn init_decorrelated_scalar_agg<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  if agg.result_map.is_some() {
    return Ok(());
  }
  let mut empty_state = new_group_state(&agg.agg_li);
  init_empty_percentile(&agg.agg_li, &mut empty_state, ctx)?;
  let mut agg_row = Vec::with_capacity(agg.agg_li.len());
  finalize_group_agg(
    &agg.agg_li,
    &agg.agg_out_ty,
    &empty_state,
    &mut agg_row,
    ctx,
  )?;
  agg.empty_value = eval_agg_scalar(&agg_row, agg.top_project.as_ref(), ctx)?;

  let mut state_map: HashMap<Vec<u8>, GroupState> = HashMap::default();
  let mut key_buf = Vec::new();
  let mut distinct_key_buf = SmallVec::<[u8; 32]>::new();
  if let Some(inner) = agg.inner.as_mut() {
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.row_iter() {
        if !encode_inner_key_into(&agg.inner_key_li, &row, &mut key_buf, ctx).await? {
          continue;
        }
        if let Some(state) = state_map.get_mut(key_buf.as_slice()) {
          feed_group_row(&agg.agg_li, &row, state, &mut distinct_key_buf, ctx)?;
        } else {
          let mut state = new_group_state(&agg.agg_li);
          feed_group_row(&agg.agg_li, &row, &mut state, &mut distinct_key_buf, ctx)?;
          state_map.insert(key_buf.clone(), state);
        }
      }
    }
  }
  let mut out_map = HashMap::with_capacity(state_map.len());
  for (key, state) in state_map {
    agg_row.clear();
    finalize_group_agg(&agg.agg_li, &agg.agg_out_ty, &state, &mut agg_row, ctx)?;
    let value = eval_agg_scalar(&agg_row, agg.top_project.as_ref(), ctx)?;
    out_map.insert(key, value);
  }
  agg.result_map = Some(out_map);
  Ok(())
}

/// Probes `left IN (subquery)` row by row in bounded memory.
///
/// Every candidate row is decided by [`in_value`] on a one-row slice and
/// dropped immediately, so memory stays `O(1)` instead of the whole candidate
/// set, and the scan stops at the first `TRUE`.
async fn in_probe_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left: &OwnedDatum,
  child: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let mut saw_null = false;
  while let Some(chunk) = next_boxed(child, ctx).await? {
    ctx.checkpoint().await?;
    for row in chunk.row_iter() {
      let one_li = [row];
      let verdict = in_value(left, &one_li);
      if matches!(verdict, OwnedDatum::Bool(true)) {
        return Ok(verdict);
      }
      if matches!(verdict, OwnedDatum::Null) {
        saw_null = true;
      }
    }
  }
  // SQL 3VL: an empty candidate set is `FALSE` even for a `NULL` probe.
  if saw_null {
    Ok(OwnedDatum::Null)
  } else {
    Ok(OwnedDatum::Bool(false))
  }
}

/// Probes `(a, b, ..) = ANY (subquery)` batch by batch in bounded memory.
///
/// The left tuple is evaluated once per outer row before the scan, so a
/// volatile operand such as `nextval` observes exactly one evaluation even
/// when the candidate set drains across several batches. Every batch is then
/// decided by value against [`row_in_value`] and dropped, and the scan stops
/// at the first `TRUE`, so memory stays at one batch instead of the whole
/// candidate set.
async fn row_in_probe_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left_li: &[ScalarExpr],
  row: &[OwnedDatum],
  child: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let mut left_val_li = Vec::with_capacity(left_li.len());
  for left in left_li {
    left_val_li.push(eval_row_async(ctx, |ctx| left.eval_in(row, ctx)).await?);
  }
  let mut saw_null = false;
  while let Some(chunk) = next_boxed(child, ctx).await? {
    ctx.checkpoint().await?;
    let candidate_li: Vec<DataRow> = chunk.row_iter().collect();
    if candidate_li.is_empty() {
      continue;
    }
    let verdict = row_in_value(&left_val_li, &candidate_li);
    if matches!(verdict, OwnedDatum::Bool(true)) {
      return Ok(verdict);
    }
    if matches!(verdict, OwnedDatum::Null) {
      saw_null = true;
    }
  }
  // SQL 3VL: an empty candidate set is `FALSE` even for a `NULL` tuple.
  if saw_null {
    Ok(OwnedDatum::Null)
  } else {
    Ok(OwnedDatum::Bool(false))
  }
}

/// Evaluates every correlated subquery plan over one outer row and publishes
/// the results into `subquery`, keyed by each plan's slot index.
///
/// The enclosing-row stack is rebuilt only when a plan actually reads an
/// outer cell, so hash-decorrelated plans never clone the row.
pub(crate) async fn eval_correlated_plan_li<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  plan_li: &mut [CorrelatedSubqueryPlan<B>],
  outer: &OuterRowCell,
  parent_outer: Option<&OuterRowCell>,
  subquery: &SubqueryCell,
  row: &[OwnedDatum],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  let mut key_buf = Vec::new();
  // The stack is rebuilt for every correlated batch: a nested derived table
  // can read an enclosing row through an operator that has no direct outer
  // reference of its own, so an on-demand build would leave depth two empty.
  let parent_len = parent_outer.map_or(0, |item| item.borrow().len());
  let mut stack = Vec::with_capacity(1usize.saturating_add(parent_len));
  stack.push(row.to_vec());
  if let Some(parent) = parent_outer {
    stack.extend(parent.borrow().iter().cloned());
  }
  *outer.borrow_mut() = stack;
  for plan in plan_li.iter_mut() {
    ctx.checkpoint().await?;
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
            array_value(plan.elem_ty, &row_li)?
          }
        }
      }
      CorrelatedExecMode::HashExists(exists) => {
        init_decorrelated_exists(exists, ctx).await?;
        let hit = if encode_outer_key_into(&exists.outer_key_li, row, &mut key_buf, ctx).await? {
          exists
            .set
            .as_ref()
            .is_some_and(|set| set.contains(key_buf.as_slice()))
        } else {
          false
        };
        OwnedDatum::Bool(hit)
      }
      CorrelatedExecMode::HashScalarAgg(agg) => {
        init_decorrelated_scalar_agg(agg, ctx).await?;
        if encode_outer_key_into(&agg.outer_key_li, row, &mut key_buf, ctx).await? {
          agg
            .result_map
            .as_ref()
            .and_then(|map| map.get(key_buf.as_slice()))
            .cloned()
            .unwrap_or_else(|| agg.empty_value.clone())
        } else {
          agg.empty_value.clone()
        }
      }
    };
    let mut guard = subquery.borrow_mut();
    if guard.len() <= plan.index {
      guard.resize(plan.index.saturating_add(1), OwnedDatum::Null);
    }
    if let Some(slot) = guard.get_mut(plan.index) {
      *slot = value;
    }
  }
  Ok(())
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
    }
  }

  /// Restarts the input and every precompiled correlated subplan.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    for plan in &mut self.plan_li {
      match &mut plan.mode {
        CorrelatedExecMode::PerRow(child) => child.reset()?,
        CorrelatedExecMode::HashExists(exists) => {
          if let Some(inner) = exists.inner.as_mut() {
            inner.reset()?;
          }
          exists.set = None;
        }
        CorrelatedExecMode::HashScalarAgg(agg) => {
          if let Some(inner) = agg.inner.as_mut() {
            inner.reset()?;
          }
          agg.result_map = None;
        }
      }
    }
    self.subquery.borrow_mut().clear();
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      let mut out_li = Vec::with_capacity(chunk.row_len());
      for row in chunk.row_iter() {
        eval_correlated_plan_li(
          &mut self.plan_li,
          &self.outer,
          self.parent_outer.as_ref(),
          &self.subquery,
          &row,
          ctx,
        )
        .await?;
        match &self.mode {
          CorrelatedMode::Filter(pred) => {
            if eval_row_async(ctx, |ctx| pred.matches_in(&row, ctx)).await? {
              out_li.push(row);
            }
          }
          CorrelatedMode::Project(expr_li) => {
            let mut proj = Vec::with_capacity(expr_li.len());
            for expr in expr_li {
              proj.push(eval_row_async(ctx, |ctx| expr.eval_in(&row, ctx)).await?);
            }
            out_li.push(proj);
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

impl<B: KvClient> ExecutorMeta for CorrelatedSubqueryExec<B> {
  fn name(&self) -> &'static str {
    "CorrelatedSubquery"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
