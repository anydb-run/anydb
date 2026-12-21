use anydb_plan::PlanIr;

use crate::eval::SlotValue;

#[path = "pipeline/limit.rs"]
mod limit;

pub use limit::LimitExec;

/// Number of Grace hash partitions.
const GRACE_PART_CNT: u16 = 16;
/// Partition holding rows whose join key is SQL `NULL`.
const GRACE_NULL_PART: u16 = GRACE_PART_CNT;
/// Upper bound on top-N heap slots preallocated from a query `LIMIT`.
const TOP_PREALLOC_MAX: usize = 1_024;

/// Synchronous metadata shared by every physical operator.
#[enum_dispatch]
pub trait ExecutorMeta {
  /// Human-readable operator name.
  fn name(&self) -> &'static str;

  /// Declared output types.
  fn out_ty(&self) -> &[SqlType];
}

impl<T: ExecutorMeta + ?Sized> ExecutorMeta for Box<T> {
  fn name(&self) -> &'static str {
    (**self).name()
  }

  fn out_ty(&self) -> &[SqlType] {
    (**self).out_ty()
  }
}

/// One physical operator.
#[enum_dispatch(ExecutorMeta)]
pub enum PhysExec<B: KvClient = TiKvClient> {
  /// One row with no columns.
  SingleRow(SingleRowExec),
  /// Literal rows.
  Values(ValuesExec),
  /// Data-modifying CTE materialized once per statement.
  Cte(CteExec<B>),
  /// Row filter.
  Filter(FilterExec<B>),
  /// Projection.
  Project(ProjectExec<B>),
  /// Row limit and offset.
  Limit(LimitExec<B>),
  /// Exact duplicate removal.
  Distinct(Box<DistinctExec<B>>),
  /// External merge sort.
  Sort(Box<SortedExec<B>>),
  /// Hash join with a static runtime filter.
  HashJoin(Box<HashJoinExec<B>>),
  /// Batched primary-key lookup join against an unpartitioned base table.
  PkLookupJoin(Box<PkLookupJoinExec<B>>),
  /// Aggregation.
  Aggregate(Box<AggregateExec<B>>),
  /// Window evaluation.
  Window(Box<WindowExec<B>>),
  /// Set operation.
  SetOp(Box<SetOpExec<B>>),
  /// Pre-executed scalar, `EXISTS` and `IN` subqueries.
  Subquery(Box<SubqueryExec<B>>),
  /// Per-row correlated scalar, `EXISTS` and `IN` subqueries.
  CorrelatedSubquery(Box<CorrelatedSubqueryExec<B>>),
  /// Correlated `LATERAL` join.
  LateralJoin(Box<LateralJoinExec<B>>),
  /// Recursive CTE work-table iteration rebuilt from the plan.
  RecursiveCte(Box<RecursiveCteExec<B>>),
  /// One recursive work-table snapshot.
  Delta(DeltaExec),
  /// Scan source.
  Scan(Box<ScanExec<B>>),
  /// `INSERT`.
  Insert(Box<InsertExec<B>>),
  /// `UPDATE`.
  Update(Box<UpdateExec<B>>),
  /// `DELETE`.
  Delete(Box<DeleteExec<B>>),
  /// `MERGE`.
  Merge(Box<MergeExec<B>>),
  /// `COPY TO` text payload.
  CopyTo(Box<CopyToExec<B>>),
  /// `ANALYZE`.
  Analyze(Box<AnalyzeExec<B>>),
  /// `START WITH ... CONNECT BY` traversal.
  Hierarchy(Box<HierarchyExec<B>>),
  /// Dialect sequence pseudocolumn projection.
  Sequence(Box<SequenceExec<B>>),
  /// Static set-returning table function.
  TableFunc(Box<TableFuncExec>),
}

/// Boxes one child pull.
///
/// The executor tree is recursive, so the compiler would otherwise need an
/// infinitely sized future. Only the hand-off is boxed; the hot loop itself
/// still dispatches through `match self`. `ANALYZE` and the scan variants use
/// the same hand-off because their debug-profile futures are several hundred
/// kilobytes, which would otherwise exceed the default 2 MiB test stack.
pub(crate) fn next_boxed<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  input: &'a mut PhysExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> Pin<Box<impl Future<Output = Result<Option<DataChunk>>> + 'a>> {
  Box::pin(input.next_chunk(ctx))
}

impl<B: KvClient> PhysExec<B> {
  /// Root-only pull applying extended-protocol `max_row` truncation.
  ///
  /// Internal operators pull through [`PhysExec::next_chunk`], which never
  /// touches the portal buffer, so row limits apply to the whole result and
  /// not to an intermediate input of a parent operator.
  pub async fn pull_portal<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.sync_ambient();
    let ambient = ctx.ambient_state();
    AmbientFuture::new(ambient, async move {
      loop {
        if ctx.suspended {
          return Ok(None);
        }
        if let Some(buffer) = ctx.take_portal_buffer() {
          let (chunk, _) = ctx.apply_portal(buffer)?;
          if !chunk.is_empty() {
            return Ok(Some(chunk));
          }
          continue;
        }
        let Some(chunk) = self.next_chunk(ctx).await? else {
          return Ok(None);
        };
        // An operator may legally yield an empty non-terminal batch; keep
        // pulling instead of ending the portal early.
        if chunk.is_empty() {
          continue;
        }
        let (chunk, _) = ctx.apply_portal(chunk)?;
        if !chunk.is_empty() {
          return Ok(Some(chunk));
        }
      }
    })
    .await
  }

  /// Pulls the next whole batch, or `None` once the operator is exhausted.
  pub async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.sync_ambient();
    let ambient = ctx.ambient_state();
    AmbientFuture::new(ambient, async move {
      match self {
        Self::SingleRow(exec) => exec.next_chunk(ctx).await,
        Self::Values(exec) => exec.next_chunk(ctx).await,
        Self::Cte(exec) => exec.next_chunk(ctx).await,
        Self::Filter(exec) => exec.next_chunk(ctx).await,
        Self::Project(exec) => exec.next_chunk(ctx).await,
        Self::Limit(exec) => exec.next_chunk(ctx).await,
        Self::Distinct(exec) => exec.next_chunk(ctx).await,
        Self::Sort(exec) => exec.next_chunk(ctx).await,
        Self::HashJoin(exec) => exec.next_chunk(ctx).await,
        Self::PkLookupJoin(exec) => exec.next_chunk(ctx).await,
        Self::Aggregate(exec) => exec.next_chunk(ctx).await,
        Self::Window(exec) => exec.next_chunk(ctx).await,
        Self::SetOp(exec) => exec.next_chunk(ctx).await,
        Self::Subquery(exec) => exec.next_chunk(ctx).await,
        Self::CorrelatedSubquery(exec) => exec.next_chunk(ctx).await,
        Self::LateralJoin(exec) => exec.next_chunk(ctx).await,
        Self::RecursiveCte(exec) => exec.next_chunk(ctx).await,
        Self::Delta(exec) => exec.next_chunk(ctx).await,
        Self::Scan(exec) => exec.next_chunk(ctx).await,
        Self::Insert(_) | Self::Update(_) | Self::Delete(_) | Self::Merge(_) => Err(
          Error::Invalid("data-modifying execution requires an explicit DML host"),
        ),
        Self::CopyTo(exec) => exec.next_chunk(ctx).await,
        Self::Analyze(exec) => exec.next_chunk(ctx).await,
        Self::Hierarchy(exec) => exec.next_chunk(ctx).await,
        Self::Sequence(exec) => exec.next_chunk(ctx).await,
        Self::TableFunc(exec) => exec.next_chunk(ctx).await,
      }
    })
    .await
  }

  /// Pulls the next batch through an explicit host.
  ///
  /// Read operators ignore the host; the four data-modifying variants require
  /// it, so no implicit host can bypass triggers, constraints or routing.
  pub async fn next_chunk_with_host<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<Option<DataChunk>> {
    ctx.sync_ambient();
    let ambient = ctx.ambient_state();
    AmbientFuture::new(ambient, async move {
      match self {
        Self::Insert(exec) => exec.next_chunk_with_host(ctx, host).await,
        Self::Update(exec) => exec.next_chunk_with_host(ctx, host).await,
        Self::Delete(exec) => exec.next_chunk_with_host(ctx, host).await,
        Self::Merge(exec) => exec.next_chunk_with_host(ctx, host).await,
        _ => self.next_chunk(ctx).await,
      }
    })
    .await
  }

  /// Restarts the operator tree from its initial state.
  ///
  /// A precompiled subplan reused across outer rows resets its cursors, cached
  /// batches and `initialized` flags without rebuilding the tree.
  pub fn reset(&mut self) -> Result<()> {
    match self {
      Self::SingleRow(exec) => {
        exec.reset();
        Ok(())
      }
      Self::Values(exec) => {
        exec.reset();
        Ok(())
      }
      Self::Cte(exec) => exec.reset(),
      Self::Filter(exec) => exec.reset(),
      Self::Project(exec) => exec.reset(),
      Self::Limit(exec) => exec.reset(),
      Self::Distinct(exec) => exec.reset(),
      Self::Sort(exec) => exec.reset(),
      Self::HashJoin(exec) => exec.reset(),
      Self::PkLookupJoin(exec) => exec.reset(),
      Self::Aggregate(exec) => exec.reset(),
      Self::Window(exec) => exec.reset(),
      Self::SetOp(exec) => exec.reset(),
      Self::Subquery(exec) => exec.reset(),
      Self::CorrelatedSubquery(exec) => exec.reset(),
      Self::LateralJoin(exec) => exec.reset(),
      Self::RecursiveCte(exec) => exec.reset(),
      Self::Delta(exec) => {
        exec.reset();
        Ok(())
      }
      Self::Scan(exec) => exec.reset(),
      Self::Insert(exec) => exec.reset(),
      Self::Update(exec) => exec.reset(),
      Self::Delete(exec) => exec.reset(),
      Self::Merge(exec) => exec.reset(),
      Self::CopyTo(exec) => exec.reset(),
      Self::Analyze(exec) => {
        exec.reset();
        Ok(())
      }
      Self::Hierarchy(exec) => exec.reset(),
      Self::Sequence(exec) => exec.reset(),
      Self::TableFunc(exec) => {
        exec.reset();
        Ok(())
      }
    }
  }

  /// Store handle of a data-modifying node, `None` for a read operator.
  pub fn store_handle(&self) -> Option<Rc<TableStore>> {
    match self {
      Self::Insert(exec) => Some(exec.store_handle()),
      Self::Update(exec) => Some(exec.store_handle()),
      Self::Delete(exec) => Some(exec.store_handle()),
      Self::Merge(exec) => Some(exec.store_handle()),
      _ => None,
    }
  }

  /// Output schema of the operator.
  pub fn schema(&self) -> &[SqlType] {
    self.out_ty()
  }
}

/// One row with no columns, used by `SELECT` without `FROM`.
pub struct SingleRowExec {
  out_ty: Vec<SqlType>,
  emitted: bool,
}

impl SingleRowExec {
  /// Creates the operator.
  pub const fn new(out_ty: Vec<SqlType>) -> Self {
    Self {
      out_ty,
      emitted: false,
    }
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
    let mut chunk = DataChunk::new(self.out_ty.clone());
    chunk.push_null_row()?;
    Ok(Some(chunk))
  }

  /// Restarts the operator.
  pub fn reset(&mut self) {
    self.emitted = false;
  }
}

impl ExecutorMeta for SingleRowExec {
  fn name(&self) -> &'static str {
    "SingleRow"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One CTE materialized on first pull and replayed afterwards.
pub struct CteExec<B: KvClient = TiKvClient> {
  inner: Option<Box<PhysExec<B>>>,
  state: Rc<RefCell<Option<Vec<DataRow>>>>,
  out_ty: Vec<SqlType>,
  cursor: usize,
}

impl<B: KvClient> CteExec<B> {
  /// Creates the operator over the DML plan and its shared row buffer.
  pub fn new(
    inner: Option<Box<PhysExec<B>>>,
    state: Rc<RefCell<Option<Vec<DataRow>>>>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      inner,
      state,
      out_ty,
      cursor: 0,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if self.state.borrow().is_none() {
      let Some(inner) = self.inner.as_mut() else {
        return Ok(None);
      };
      let row_li = match Self::materialize(inner, ctx).await {
        Ok(row_li) => row_li,
        Err(err) => {
          // Drop the partial buffer and restart the producer on the next pull.
          let _ = inner.reset();
          return Err(err);
        }
      };
      *self.state.borrow_mut() = Some(row_li);
    }
    let state = self.state.borrow();
    let Some(row_li) = state.as_ref() else {
      return Ok(None);
    };
    if self.cursor >= row_li.len() {
      return Ok(None);
    }
    let out_li = row_li[self.cursor..].to_vec();
    self.cursor = row_li.len();
    Ok(Some(DataChunk::from_owned_row_li(
      self.out_ty.clone(),
      out_li,
    )?))
  }

  /// Pulls every row of the producer while enforcing `work_mem`.
  async fn materialize<D: SqlDialect, P: SysViewHostSpi>(
    inner: &mut PhysExec<B>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Vec<DataRow>> {
    let mut row_li = Vec::new();
    let mut used_byte = 0usize;
    let limit_byte = ctx.work_mem.max(1);
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for row in 0..chunk.row_len() {
        ctx.tick(row)?;
        let mut value_li = Vec::with_capacity(chunk.col_len());
        for col in 0..chunk.col_len() {
          value_li.push(chunk.owned(row, col).unwrap_or(OwnedDatum::Null));
        }
        used_byte = used_byte.saturating_add(row_work_mem_byte(&value_li));
        ensure_work_mem(used_byte, limit_byte)?;
        row_li.push(value_li);
      }
    }
    ctx.checkpoint().await?;
    Ok(row_li)
  }

  /// Clears the materialized state and restarts the producer.
  pub fn reset(&mut self) -> Result<()> {
    if let Some(inner) = self.inner.as_mut() {
      inner.reset()?;
    }
    *self.state.borrow_mut() = None;
    self.cursor = 0;
    Ok(())
  }
}

impl<B: KvClient> ExecutorMeta for CteExec<B> {
  fn name(&self) -> &'static str {
    "CteScan"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Literal or expression rows.
pub struct ValuesExec {
  out_ty: Vec<SqlType>,
  row_li: Vec<DataRow>,
  expr_row_li: Vec<Vec<ScalarExpr>>,
  emitted: bool,
}

impl ValuesExec {
  /// Creates the operator from already evaluated rows.
  pub fn new(out_ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Self {
    Self {
      out_ty,
      row_li,
      expr_row_li: Vec::new(),
      emitted: false,
    }
  }

  /// Creates the operator from scalar expressions evaluated on pull.
  pub fn from_expr_li(out_ty: Vec<SqlType>, expr_row_li: Vec<Vec<ScalarExpr>>) -> Self {
    Self {
      out_ty,
      row_li: Vec::new(),
      expr_row_li,
      emitted: false,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.emitted {
      return Ok(None);
    }
    ctx.checkpoint().await?;
    self.emitted = true;
    if !self.expr_row_li.is_empty() {
      let mut row_li = Vec::with_capacity(self.expr_row_li.len());
      for (row_index, expr_row) in self.expr_row_li.iter().enumerate() {
        ctx.tick(row_index)?;
        let mut out = Vec::with_capacity(expr_row.len());
        for expr in expr_row {
          out.push(eval_row_async(ctx, |ctx| expr.eval_in(&[], ctx)).await?);
        }
        row_li.push(out);
      }
      return Ok(Some(DataChunk::from_owned_row_li(
        self.out_ty.clone(),
        row_li,
      )?));
    }
    if self.row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_owned_row_li(
      self.out_ty.clone(),
      self.row_li.clone(),
    )?))
  }

  /// Restarts the operator from its first row.
  pub fn reset(&mut self) {
    self.emitted = false;
  }
}

impl ExecutorMeta for ValuesExec {
  fn name(&self) -> &'static str {
    "Values"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Row filter with SQL three-valued logic.
pub struct FilterExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  pred: Box<Predicate>,
  scratch: anydb_expr::BatchScratch,
}

impl<B: KvClient> FilterExec<B> {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec<B>>, pred: Predicate, out_ty: Vec<SqlType>) -> Self {
    Self {
      out_ty,
      input,
      pred: Box::new(pred),
      scratch: anydb_expr::BatchScratch::new(),
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
        return Ok(None);
      };
      // A pure bound predicate either runs as one SIMD/tree mask or as a plain
      // loop at a single batch checkpoint; only impure shapes need replay.
      let mask = if let Some(mask) = self.vector_mask(&chunk, ctx.policy())? {
        mask
      } else if self.pure_bound() {
        self.scalar_mask(&chunk, ctx)?
      } else {
        self.replay_mask(&chunk, ctx).await?
      };
      let kept = mask.iter().map(|word| word.count_ones() as usize).sum();
      if kept != 0 {
        if self.out_ty.is_empty() {
          return Ok(Some(DataChunk::with_row_cnt(Vec::new(), kept)?));
        }
        // The predicate only narrows the selection, so no column is copied.
        let mut out = chunk;
        out.select_mask(&mask)?;
        out.set_col_ty(self.out_ty.clone())?;
        return Ok(Some(out));
      }
    }
  }

  /// Builds the filter mask with the vector kernel when the predicate is a
  /// direct pure bound expression over supported column types.
  fn vector_mask(
    &mut self,
    chunk: &DataChunk,
    policy: anydb_expr::EvalPolicy,
  ) -> Result<Option<Vec<u64>>> {
    let Predicate::Bound(ScalarExpr::Bound(bound)) = &*self.pred else {
      return Ok(None);
    };
    let BoundScalar { plan, expr, slot } = &**bound;
    if !Self::pure_slot(slot) {
      return Ok(None);
    }
    let plan_ref = PlanIr::as_ref(plan);
    if !anydb_expr::is_pure_vectorizable(&plan_ref.expr, *expr) {
      return Ok(None);
    }
    let mut expanded_li = Vec::new();
    let Some(param_li) = slot_aligned_param_li(slot, &plan_ref, &mut expanded_li) else {
      return Ok(None);
    };
    if policy.empty_str_is_null || policy.overflow_saturate || policy.div_by_zero_null {
      return Ok(anydb_expr::eval_batch_mask_with_policy(
        &plan_ref.expr,
        *expr,
        chunk,
        &param_li,
        policy,
        &mut self.scratch,
      )?);
    }
    if let Some(mask) = anydb_expr::eval_batch_mask(&plan_ref.expr, *expr, chunk, &param_li)? {
      return Ok(Some(mask));
    }
    Ok(anydb_expr::eval_batch_mask_with_policy(
      &plan_ref.expr,
      *expr,
      chunk,
      &param_li,
      policy,
      &mut self.scratch,
    )?)
  }

  /// Collects input columns referenced by a bound predicate when static
  /// enumeration is possible.
  fn used_col_li(&self) -> Option<Vec<usize>> {
    let Predicate::Bound(ScalarExpr::Bound(bound)) = &*self.pred else {
      return None;
    };
    if !Self::pure_slot(&bound.slot) {
      return None;
    }
    let plan_ref = PlanIr::as_ref(&bound.plan);
    let mut out = Vec::new();
    let mut stack = vec![bound.expr];
    while let Some(id) = stack.pop() {
      let node = plan_ref.expr.node(id)?;
      if let ExprNode::Column(col) = node {
        let col = *col as usize;
        if !out.contains(&col) {
          out.push(col);
        }
      }
      plan_ref.expr.for_each_child(node, |child| stack.push(child));
    }
    Some(out)
  }

  /// Whether the predicate is a pure bound expression.
  fn pure_bound(&self) -> bool {
    let Predicate::Bound(ScalarExpr::Bound(bound)) = &*self.pred else {
      return false;
    };
    let BoundScalar { plan, expr, slot } = &**bound;
    Self::pure_slot(slot) && anydb_expr::is_pure_vectorizable(&PlanIr::as_ref(plan).expr, *expr)
  }

  /// Whether the evaluation slot carries no outer or subquery state.
  fn pure_slot(slot: &SlotValue) -> bool {
    slot.outer_li.is_empty()
      && slot.subquery_li.is_empty()
      && slot.subquery_shared.is_none()
      && slot.outer_shared.is_none()
      && slot.col_map.is_none()
  }

  /// Evaluates a pure predicate row by row without a replay guard.
  fn scalar_mask<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    chunk: &DataChunk,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<Vec<u64>> {
    let row_cnt = chunk.row_len();
    let needs_row = self.pred.needs_row();
    let used_cols = (!needs_row).then(|| self.used_col_li()).flatten();
    let mut datum_li = vec![Datum::Null; chunk.col_len()];
    let mut value_li = if needs_row {
      vec![OwnedDatum::Null; chunk.col_len()]
    } else {
      Vec::new()
    };
    let mut mask = vec![0u64; row_cnt.div_ceil(64)];
    for row in 0..row_cnt {
      ctx.tick(row)?;
      let matched = if needs_row {
        value_li.fill(OwnedDatum::Null);
        for col in 0..value_li.len() {
          if let Some(value) = chunk.owned(row, col)
            && let Some(slot) = value_li.get_mut(col)
          {
            *slot = value;
          }
        }
        self.pred.matches_in(&value_li, ctx)?
      } else {
        if let Some(cols) = &used_cols {
          let phys = chunk.physical_row(row);
          for &col in cols {
            if let Some(slot) = datum_li.get_mut(col) {
              *slot = phys
                .and_then(|p| chunk.lane(col).and_then(|l| l.datum(p)))
                .unwrap_or(Datum::Null);
            }
          }
        } else {
          chunk.datum_li_into(row, &mut datum_li)?;
        }
        self.pred.holds_with_col_li_in(&[], &datum_li, ctx)?
      };
      if matched && let Some(word) = mask.get_mut(row / 64) {
        *word |= 1_u64 << (row % 64);
      }
    }
    Ok(mask)
  }

  /// Evaluates an impure predicate with the per-row replay guard.
  async fn replay_mask<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    chunk: &DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Vec<u64>> {
    let row_cnt = chunk.row_len();
    let needs_row = self.pred.needs_row();
    let used_cols = (!needs_row).then(|| self.used_col_li()).flatten();
    let mut datum_li = vec![Datum::Null; chunk.col_len()];
    let mut value_li = if needs_row {
      vec![OwnedDatum::Null; chunk.col_len()]
    } else {
      Vec::new()
    };
    let mut mask = vec![0u64; row_cnt.div_ceil(64)];
    eval_batch_async(ctx, row_cnt, |ctx, row| {
      let matched = if needs_row {
        value_li.fill(OwnedDatum::Null);
        for col in 0..value_li.len() {
          if let Some(value) = chunk.owned(row, col)
            && let Some(slot) = value_li.get_mut(col)
          {
            *slot = value;
          }
        }
        self.pred.matches_in(&value_li, ctx)?
      } else {
        if let Some(cols) = &used_cols {
          let phys = chunk.physical_row(row);
          for &col in cols {
            if let Some(slot) = datum_li.get_mut(col) {
              *slot = phys
                .and_then(|p| chunk.lane(col).and_then(|l| l.datum(p)))
                .unwrap_or(Datum::Null);
            }
          }
        } else {
          chunk.datum_li_into(row, &mut datum_li)?;
        }
        self.pred.holds_with_col_li_in(&[], &datum_li, ctx)?
      };
      if matched && let Some(word) = mask.get_mut(row / 64) {
        *word |= 1_u64 << (row % 64);
      }
      Ok(())
    })
    .await?;
    Ok(mask)
  }

  /// Restarts the input scan.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()
  }
}

impl<B: KvClient> ExecutorMeta for FilterExec<B> {
  fn name(&self) -> &'static str {
    "Filter"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
