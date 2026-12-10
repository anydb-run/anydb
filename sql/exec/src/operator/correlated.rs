/// Outer-row key extractor used by hash-decorrelated correlated subqueries.
pub enum OuterKeyExpr {
  /// Direct read of enclosing row column `col_slot`.
  Col(usize),
  /// General expression evaluated while `outer` holds the enclosing row.
  Expr(ScalarExpr),
}

impl OuterKeyExpr {
  #[inline]
  const fn uses_outer_cell(&self) -> bool {
    matches!(self, Self::Expr(_))
  }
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

impl<B: KvClient> CorrelatedSubqueryPlan<B> {
  #[inline]
  fn uses_outer_cell(&self) -> bool {
    match &self.mode {
      CorrelatedExecMode::PerRow(_) => true,
      CorrelatedExecMode::HashExists(exists) => exists
        .outer_key_li
        .iter()
        .any(OuterKeyExpr::uses_outer_cell),
      CorrelatedExecMode::HashScalarAgg(agg) => {
        agg.outer_key_li.iter().any(OuterKeyExpr::uses_outer_cell)
      }
    }
  }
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

fn encode_inner_key_into<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  key_li: &[ScalarExpr],
  row: &[OwnedDatum],
  out: &mut Vec<u8>,
  ctx: &ExecContext<D, P, B>,
) -> Result<bool> {
  out.clear();
  for key in key_li {
    let value = key.eval_in(row, ctx)?;
    if value.is_null() {
      return Ok(false);
    }
    append_canonical_key(&value, out);
  }
  Ok(true)
}

fn encode_outer_key_into<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  key_li: &[OuterKeyExpr],
  row: &[OwnedDatum],
  out: &mut Vec<u8>,
  ctx: &ExecContext<D, P, B>,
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
        let value = expr.eval_in(row, ctx)?;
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
      for row in chunk.into_row_li() {
        if encode_inner_key_into(&exists.inner_key_li, &row, &mut key_buf, ctx)?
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
  finalize_group_agg(&agg.agg_li, &agg.agg_out_ty, &empty_state, &mut agg_row, ctx)?;
  agg.empty_value = eval_agg_scalar(&agg_row, agg.top_project.as_ref(), ctx)?;

  let mut state_map: HashMap<Vec<u8>, GroupState> = HashMap::default();
  let mut key_buf = Vec::new();
  let mut distinct_key_buf = SmallVec::<[u8; 32]>::new();
  if let Some(inner) = agg.inner.as_mut() {
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.into_row_li() {
        if !encode_inner_key_into(&agg.inner_key_li, &row, &mut key_buf, ctx)? {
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
  let need_outer = plan_li.iter().any(CorrelatedSubqueryPlan::uses_outer_cell);
  if need_outer {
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
    let value = match &mut plan.mode {
      CorrelatedExecMode::PerRow(child) => {
        child.reset()?;
        let row_li = match plan.kind {
          SubqueryKind::Scalar => collect_bounded_async(child.as_mut(), ctx, 2).await?,
          SubqueryKind::Exists => collect_bounded_async(child.as_mut(), ctx, 1).await?,
          SubqueryKind::In | SubqueryKind::RowIn | SubqueryKind::Array => {
            Box::pin(collect_all_async(child.as_mut(), ctx)).await?
          }
        };
        match plan.kind {
          SubqueryKind::Scalar => {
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
          SubqueryKind::Exists => OwnedDatum::Bool(!row_li.is_empty()),
          SubqueryKind::In => match plan.left_li.first() {
            Some(left) => {
              let left_value = left.eval_in(row, ctx)?;
              in_value(&left_value, &row_li)
            }
            None => OwnedDatum::Null,
          },
          SubqueryKind::RowIn => row_in_value(&plan.left_li, row, &row_li, ctx)?,
          SubqueryKind::Array => array_value(plan.elem_ty, &row_li)?,
        }
      }
      CorrelatedExecMode::HashExists(exists) => {
        Box::pin(init_decorrelated_exists(exists, ctx)).await?;
        let hit = if encode_outer_key_into(&exists.outer_key_li, row, &mut key_buf, ctx)? {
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
        Box::pin(init_decorrelated_scalar_agg(agg, ctx)).await?;
        if encode_outer_key_into(&agg.outer_key_li, row, &mut key_buf, ctx)? {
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
      let row_li = chunk.into_row_li();
      let mut out_li = Vec::with_capacity(row_li.len());
      for row in row_li {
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
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out_li)?));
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

