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

/// Evaluates `left [NOT] IN (subquery rows)` under three-valued logic.
fn in_value(left: &OwnedDatum, row_li: &[DataRow]) -> OwnedDatum {
  // SQL 3VL: `NULL IN ()` is FALSE; an empty candidate set is never NULL.
  if row_li.is_empty() {
    return OwnedDatum::Bool(false);
  }
  if left.is_null() {
    return OwnedDatum::Null;
  }
  let mut saw_null = false;
  for row in row_li {
    let Some(candidate) = row.first() else {
      continue;
    };
    if candidate.is_null() {
      saw_null = true;
      continue;
    }
    if cmp_datum(left, candidate) == Ordering::Equal {
      return OwnedDatum::Bool(true);
    }
  }
  if saw_null {
    OwnedDatum::Null
  } else {
    OwnedDatum::Bool(false)
  }
}

/// Evaluates `(a, b, ...) = ANY (subquery rows)` with SQL three-valued logic.
fn row_in_value<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left_li: &[ScalarExpr],
  row: &[OwnedDatum],
  row_li: &[DataRow],
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  if row_li.is_empty() {
    return Ok(OwnedDatum::Bool(false));
  }
  let mut left_val_li = Vec::with_capacity(left_li.len());
  for left in left_li {
    left_val_li.push(left.eval_in(row, ctx)?);
  }
  let mut saw_null = false;
  for candidate in row_li {
    let mut row_has_null = false;
    let mut row_mismatch = false;
    for (left, right) in left_val_li.iter().zip(candidate.iter()) {
      if left.is_null() || right.is_null() {
        row_has_null = true;
        continue;
      }
      if cmp_datum(left, right) != Ordering::Equal {
        row_mismatch = true;
        break;
      }
    }
    if !row_mismatch && !row_has_null {
      return Ok(OwnedDatum::Bool(true));
    }
    // A non-null inequality makes this row definitely unequal, so a NULL in
    // another column cannot turn the whole tuple comparison into NULL.
    if !row_mismatch && row_has_null {
      saw_null = true;
    }
  }
  if saw_null {
    Ok(OwnedDatum::Null)
  } else {
    Ok(OwnedDatum::Bool(false))
  }
}

/// Collects the first column of every subquery row into one array.
fn array_value(elem_ty: SqlType, row_li: &[DataRow]) -> Result<OwnedDatum> {
  let item_li: Vec<OwnedDatum> = row_li
    .iter()
    .map(|row| row.first().cloned().unwrap_or(OwnedDatum::Null))
    .collect();
  Ok(OwnedDatum::Array(SqlArray::from_owned_slice(
    elem_ty, &item_li,
  )?))
}

/// Depth guard of a recursive CTE.
const RECURSIVE_MAX_DEPTH: u32 = 1_000;

/// Restores the enclosing row stack even if a rebuilt right side fails.
struct OuterScopeGuard {
  cell: OuterRowCell,
  saved: Vec<Vec<OwnedDatum>>,
}

impl Drop for OuterScopeGuard {
  fn drop(&mut self) {
    *self.cell.borrow_mut() = take(&mut self.saved);
  }
}

/// Output shape of one lateral join.
pub struct LateralJoinCfg {
  /// Join kind.
  pub kind: JoinKind,
  /// Output column types.
  pub out_ty: Vec<SqlType>,
  /// Right-side width used to pad a `LEFT` join.
  pub right_width: usize,
}

/// Rebuilds the right-side lateral subplan for one left row.
///
/// A table function evaluates its arguments against the current left row at
/// build time, so its subtree cannot be precompiled once for every row.
pub type LateralRebuild<B = TiKvClient> =
  Box<dyn FnMut() -> Result<(Box<PhysExec<B>>, Option<Predicate>)>>;

/// Nested-loop join whose right input is rebuilt per left row.
pub struct LateralJoinExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec<B>>,
  factory: LateralRebuild<B>,
  outer: OuterRowCell,
  kind: JoinKind,
  right_width: usize,
  output_li: Vec<DataRow>,
  cursor: usize,
  initialized: bool,
}

impl<B: KvClient> LateralJoinExec<B> {
  /// Creates the operator.
  pub fn new(
    left: Box<PhysExec<B>>,
    factory: LateralRebuild<B>,
    outer: OuterRowCell,
    cfg: LateralJoinCfg,
  ) -> Self {
    let LateralJoinCfg {
      kind,
      out_ty,
      right_width,
    } = cfg;
    Self {
      out_ty,
      left,
      factory,
      outer,
      kind,
      right_width,
      output_li: Vec::new(),
      cursor: 0,
      initialized: false,
    }
  }

  /// Restarts the left input and clears the materialized join output.
  pub fn reset(&mut self) -> Result<()> {
    self.left.reset()?;
    self.output_li.clear();
    self.cursor = 0;
    self.initialized = false;
    Ok(())
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let left_li = Box::pin(collect_all_async(&mut self.left, ctx)).await?;
    // Preserve the enclosing scope stack: the current row is prepended to the
    // parent rows already held by the shared cell. The guard restores it on
    // every exit path, including an error returned while rebuilding a right
    // side or evaluating its predicates.
    let parent_stack = self.outer.borrow().clone();
    let _scope = OuterScopeGuard {
      cell: Rc::clone(&self.outer),
      saved: parent_stack.clone(),
    };
    for left_row in left_li {
      ctx.checkpoint().await?;
      let mut stack = Vec::with_capacity(parent_stack.len().saturating_add(1));
      stack.push(left_row.clone());
      stack.extend(parent_stack.iter().cloned());
      *self.outer.borrow_mut() = stack;
      let (mut right, pred) = (self.factory)()?;
      let right_li = Box::pin(collect_all_async(&mut right, ctx)).await?;
      let mut found = false;
      for right_row in right_li {
        let mut combined = left_row.clone();
        combined.extend(right_row);
        if let Some(pred) = &pred
          && !pred.matches_in(&combined, ctx)?
        {
          continue;
        }
        found = true;
        if matches!(
          self.kind,
          JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
        ) {
          break;
        }
        self.output_li.push(combined);
      }
      match self.kind {
        JoinKind::Semi if found => self.output_li.push(left_row),
        JoinKind::Anti | JoinKind::AntiNullAware if !found => self.output_li.push(left_row),
        JoinKind::Left if !found => {
          let mut row = left_row;
          row.extend(repeat_n(OwnedDatum::Null, self.right_width));
          self.output_li.push(row);
        }
        _ => {}
      }
    }
    self.initialized = true;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) else {
      return Ok(None);
    };
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl<B: KvClient> ExecutorMeta for LateralJoinExec<B> {
  fn name(&self) -> &'static str {
    "LateralJoin"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Recursive CTE iteration over one precompiled step plan.
pub struct RecursiveCteExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  seed: Box<PhysExec<B>>,
  step: Box<PhysExec<B>>,
  union_all: bool,
  delta: Rc<RefCell<Vec<DataRow>>>,
  output_li: Vec<DataRow>,
  cursor: usize,
  initialized: bool,
}

impl<B: KvClient> RecursiveCteExec<B> {
  /// Creates the operator.
  pub fn new(
    seed: Box<PhysExec<B>>,
    step: Box<PhysExec<B>>,
    union_all: bool,
    out_ty: Vec<SqlType>,
    delta: Rc<RefCell<Vec<DataRow>>>,
  ) -> Self {
    Self {
      out_ty,
      seed,
      step,
      union_all,
      delta,
      output_li: Vec::new(),
      cursor: 0,
      initialized: false,
    }
  }

  /// Restarts the seed and step plans and clears the materialized output.
  pub fn reset(&mut self) -> Result<()> {
    self.seed.reset()?;
    self.step.reset()?;
    self.output_li.clear();
    self.cursor = 0;
    self.initialized = false;
    Ok(())
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut run = RecursiveRun::new(self.out_ty.len(), self.union_all);
    let seed = Box::pin(collect_all_async(&mut self.seed, ctx)).await?;
    run.seed(seed)?;
    let mut depth = 0_u32;
    while !run.delta.is_empty() {
      ctx.checkpoint().await?;
      if depth >= RECURSIVE_MAX_DEPTH {
        return Err(Error::Invalid("recursive CTE exceeded its depth guard"));
      }
      *self.delta.borrow_mut() = take(&mut run.delta);
      self.step.reset()?;
      let next = Box::pin(collect_all_async(&mut self.step, ctx)).await?;
      run.accept(next)?;
      depth = depth.saturating_add(1);
    }
    self.output_li = run.finish();
    self.initialized = true;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) else {
      return Ok(None);
    };
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl<B: KvClient> ExecutorMeta for RecursiveCteExec<B> {
  fn name(&self) -> &'static str {
    "RecursiveCte"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One work-table snapshot consumed by a rebuilt recursive step.
pub struct DeltaExec {
  out_ty: Vec<SqlType>,
  delta: Rc<RefCell<Vec<DataRow>>>,
  emitted: bool,
}

impl DeltaExec {
  /// Creates the operator.
  pub fn new(delta: Rc<RefCell<Vec<DataRow>>>, out_ty: Vec<SqlType>) -> Self {
    Self {
      out_ty,
      delta,
      emitted: false,
    }
  }

  /// Re-emits the current work-table snapshot on the next pull.
  pub fn reset(&mut self) {
    self.emitted = false;
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if self.emitted {
      return Ok(None);
    }
    self.emitted = true;
    let row_li = self.delta.borrow().clone();
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for DeltaExec {
  fn name(&self) -> &'static str {
    "Delta"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
