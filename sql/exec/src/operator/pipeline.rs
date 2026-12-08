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

/// One physical operator.
#[enum_dispatch(ExecutorMeta)]
pub enum PhysExec {
  /// One row with no columns.
  SingleRow(SingleRowExec),
  /// Literal rows.
  Values(ValuesExec),
  /// Data-modifying CTE materialized once per statement.
  Cte(CteExec),
  /// Row filter.
  Filter(FilterExec),
  /// Projection.
  Project(ProjectExec),
  /// Row limit and offset.
  Limit(LimitExec),
  /// Exact duplicate removal.
  Distinct(DistinctExec),
  /// External merge sort.
  Sort(SortedExec),
  /// Hash join with a static runtime filter.
  HashJoin(HashJoinExec),
  /// Batched primary-key lookup join against an unpartitioned base table.
  PkLookupJoin(Box<PkLookupJoinExec>),
  /// Sort-merge join.
  MergeJoin(MergeJoinExec),
  /// Aggregation.
  Aggregate(AggregateExec),
  /// Window evaluation.
  Window(WindowExec),
  /// Set operation.
  SetOp(SetOpExec),
  /// Recursive CTE work-table iteration.
  Recursive(RecursiveExec),
  /// Pre-executed scalar, `EXISTS` and `IN` subqueries.
  Subquery(SubqueryExec),
  /// Per-row correlated scalar, `EXISTS` and `IN` subqueries.
  CorrelatedSubquery(Box<CorrelatedSubqueryExec>),
  /// Correlated `LATERAL` join.
  LateralJoin(LateralJoinExec),
  /// Recursive CTE work-table iteration rebuilt from the plan.
  RecursiveCte(RecursiveCteExec),
  /// One recursive work-table snapshot.
  Delta(DeltaExec),
  /// Scan source.
  Scan(Box<ScanExec>),
  /// `INSERT`.
  Insert(InsertExec),
  /// `UPDATE`.
  Update(UpdateExec),
  /// `DELETE`.
  Delete(DeleteExec),
  /// `MERGE`.
  Merge(Box<MergeExec>),
  /// `ANALYZE`.
  Analyze(Box<AnalyzeExec>),
  /// `START WITH ... CONNECT BY` traversal.
  Hierarchy(Box<HierarchyExec>),
  /// Dialect sequence pseudocolumn projection.
  Sequence(SequenceExec),
}

/// Boxes one child pull.
///
/// The executor tree is recursive, so the compiler would otherwise need an
/// infinitely sized future. Only the hand-off is boxed; the hot loop itself
/// still dispatches through `match self`. `ANALYZE` and the scan variants use
/// the same hand-off because their debug-profile futures are several hundred
/// kilobytes, which would otherwise exceed the default 2 MiB test stack.
pub(crate) type PullFut<'a> = Pin<Box<dyn Future<Output = Result<Option<DataChunk>>> + 'a>>;

pub(crate) fn next_boxed<'a, D: SqlDialect, P: SysViewHostSpi>(
  input: &'a mut PhysExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(input.next_chunk(ctx))
}

impl PhysExec {
  /// Root-only pull applying extended-protocol `max_row` truncation.
  ///
  /// Internal operators pull through [`PhysExec::next_chunk`], which never
  /// touches the portal buffer, so row limits apply to the whole result and
  /// not to an intermediate input of a parent operator.
  pub async fn pull_portal<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    loop {
      if ctx.suspended {
        return Ok(None);
      }
      if let Some(buffer) = ctx.take_portal_buffer() {
        let (chunk, _) = ctx.apply_portal(buffer);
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
      let (chunk, _) = ctx.apply_portal(chunk);
      if !chunk.is_empty() {
        return Ok(Some(chunk));
      }
    }
  }

  /// Pulls the next whole batch, or `None` once the operator is exhausted.
  pub async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    match self {
      Self::SingleRow(exec) => exec.next_chunk(ctx).await,
      Self::Values(exec) => exec.next_chunk(ctx).await,
      Self::Cte(exec) => exec.next_chunk(ctx).await,
      Self::Filter(exec) => exec.next_chunk(ctx).await,
      Self::Project(exec) => exec.next_chunk(ctx).await,
      Self::Limit(exec) => exec.next_chunk(ctx).await,
      Self::Distinct(exec) => box_distinct(exec, ctx).await,
      Self::Sort(exec) => box_sort(exec, ctx).await,
      Self::HashJoin(exec) => box_hash_join(exec, ctx).await,
      Self::PkLookupJoin(exec) => box_pk_lookup(exec, ctx).await,
      Self::MergeJoin(exec) => box_merge_join(exec, ctx).await,
      Self::Aggregate(exec) => box_aggregate(exec, ctx).await,
      Self::Window(exec) => box_window(exec, ctx).await,
      Self::SetOp(exec) => box_set_op(exec, ctx).await,
      Self::Recursive(exec) => box_recursive(exec, ctx).await,
      Self::Subquery(exec) => box_subquery(exec, ctx).await,
      Self::CorrelatedSubquery(exec) => box_correlated(exec, ctx).await,
      Self::LateralJoin(exec) => box_lateral_join(exec, ctx).await,
      Self::RecursiveCte(exec) => box_recursive_cte(exec, ctx).await,
      Self::Delta(exec) => box_delta(exec, ctx).await,
      Self::Scan(exec) => exec.next_chunk(ctx).await,
      Self::Insert(exec) => box_insert(exec, ctx).await,
      Self::Update(exec) => box_update(exec, ctx).await,
      Self::Delete(exec) => box_delete(exec, ctx).await,
      Self::Merge(exec) => box_merge(exec, ctx).await,
      Self::Analyze(exec) => box_analyze(exec, ctx).await,
      Self::Hierarchy(exec) => box_hierarchy(exec, ctx).await,
      Self::Sequence(exec) => box_sequence(exec, ctx).await,
    }
  }

  /// Output schema of the operator.
  pub fn schema(&self) -> &[SqlType] {
    self.out_ty()
  }
}

#[inline(never)]
fn box_distinct<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut DistinctExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_sort<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut SortedExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_hash_join<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut HashJoinExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_merge_join<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut MergeJoinExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_aggregate<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut AggregateExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_window<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut WindowExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_set_op<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut SetOpExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_recursive<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut RecursiveExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_subquery<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut SubqueryExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_lateral_join<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut LateralJoinExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_recursive_cte<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut RecursiveCteExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_delta<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut DeltaExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_insert<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut InsertExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_update<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut UpdateExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_delete<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut DeleteExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_merge<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut MergeExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_analyze<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut AnalyzeExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_hierarchy<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut HierarchyExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_sequence<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut SequenceExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_correlated<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut CorrelatedSubqueryExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_pk_lookup<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut PkLookupJoinExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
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

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if self.emitted {
      return Ok(None);
    }
    self.emitted = true;
    let row = vec![OwnedDatum::Null; self.out_ty.len()];
    Ok(Some(DataChunk::from_row_li(
      self.out_ty.clone(),
      vec![row],
    )?))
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

/// One data-modifying CTE materialized on first pull and replayed afterwards.
pub struct CteExec {
  inner: Option<Box<PhysExec>>,
  state: Rc<RefCell<Option<Vec<DataRow>>>>,
  out_ty: Vec<SqlType>,
  cursor: usize,
}

impl CteExec {
  /// Creates the operator over the DML plan and its shared row buffer.
  pub fn new(
    inner: Option<Box<PhysExec>>,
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
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if self.state.borrow().is_none() {
      let Some(inner) = self.inner.as_mut() else {
        return Ok(None);
      };
      let mut row_li = Vec::new();
      while let Some(chunk) = next_boxed(inner, ctx).await? {
        row_li.extend(chunk.into_row_li());
      }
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
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out_li)?))
  }
}

impl ExecutorMeta for CteExec {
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
}

impl ValuesExec {
  /// Creates the operator from already evaluated rows.
  pub fn new(out_ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Self {
    Self {
      out_ty,
      row_li,
      expr_row_li: Vec::new(),
    }
  }

  /// Creates the operator from scalar expressions evaluated on pull.
  pub fn from_expr_li(out_ty: Vec<SqlType>, expr_row_li: Vec<Vec<ScalarExpr>>) -> Self {
    Self {
      out_ty,
      row_li: Vec::new(),
      expr_row_li,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if !self.expr_row_li.is_empty() {
      let expr_row_li = take(&mut self.expr_row_li);
      let mut row_li = Vec::with_capacity(expr_row_li.len());
      for expr_row in expr_row_li {
        let mut out = Vec::with_capacity(expr_row.len());
        for expr in &expr_row {
          out.push(eval_row_async(ctx, |ctx| expr.eval_in(&[], ctx)).await?);
        }
        row_li.push(out);
      }
      return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
    }
    if self.row_li.is_empty() {
      return Ok(None);
    }
    let row_li = take(&mut self.row_li);
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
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
pub struct FilterExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  pred: Box<Predicate>,
}

impl FilterExec {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec>, pred: Predicate, out_ty: Vec<SqlType>) -> Self {
    Self {
      out_ty,
      input,
      pred: Box::new(pred),
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
        return Ok(None);
      };
      let row_li = chunk.into_row_li();
      let mut keep = Vec::with_capacity(row_li.len());
      for row in row_li {
        if eval_row_async(ctx, |ctx| self.pred.matches_in(&row, ctx)).await? {
          keep.push(row);
        }
      }
      if !keep.is_empty() {
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), keep)?));
      }
    }
  }
}

impl ExecutorMeta for FilterExec {
  fn name(&self) -> &'static str {
    "Filter"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One materialized projection column.
enum ProjectColumn {
  /// A scalar value repeated across every expanded row.
  Scalar(OwnedDatum),
  /// Elements of a set-returning expression.
  Spread(Vec<OwnedDatum>),
}

/// Decomposes one unnested array datum into its elements.
///
/// SQL `NULL` and non-array values produce no rows, matching PostgreSQL's
/// `unnest` on a null array.
pub fn unnest_item_li(value: OwnedDatum) -> Vec<OwnedDatum> {
  match value {
    OwnedDatum::Array(arr) => {
      let view = arr.as_ref();
      (0..view.len())
        .map(|idx| view.get_owned(idx).unwrap_or(OwnedDatum::Null))
        .collect()
    }
    _ => Vec::new(),
  }
}

/// Projection.
pub struct ProjectExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  item_li: Vec<ScalarExpr>,
  has_unnest: bool,
}

impl ProjectExec {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec>, item_li: Vec<ScalarExpr>, out_ty: Vec<SqlType>) -> Self {
    let has_unnest = item_li.iter().any(|item| item.unnest_arg().is_some());
    Self {
      out_ty,
      input,
      item_li,
      has_unnest,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
      return Ok(None);
    };
    let mut out = Vec::with_capacity(chunk.row_len());
    for row in chunk.into_row_li() {
      if !self.has_unnest {
        let mut projected = Vec::with_capacity(self.item_li.len());
        for item in &self.item_li {
          projected.push(eval_row_async(ctx, |ctx| item.eval_in(&row, ctx)).await?);
        }
        out.push(projected);
        continue;
      }
      let mut column_li = Vec::with_capacity(self.item_li.len());
      let mut row_cnt = 0usize;
      for item in &self.item_li {
        let value = match item.unnest_arg() {
          Some(inner) => eval_row_async(ctx, |ctx| inner.eval_in(&row, ctx)).await?,
          None => eval_row_async(ctx, |ctx| item.eval_in(&row, ctx)).await?,
        };
        if item.unnest_arg().is_some() {
          let item_li = unnest_item_li(value);
          row_cnt = row_cnt.max(item_li.len());
          column_li.push(ProjectColumn::Spread(item_li));
        } else {
          column_li.push(ProjectColumn::Scalar(value));
        }
      }
      for index in 0..row_cnt {
        let mut projected = Vec::with_capacity(column_li.len());
        for column in &column_li {
          projected.push(match column {
            ProjectColumn::Scalar(value) => value.clone(),
            ProjectColumn::Spread(item_li) => {
              item_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
            }
          });
        }
        out.push(projected);
      }
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?))
  }
}

impl ExecutorMeta for ProjectExec {
  fn name(&self) -> &'static str {
    "Project"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Row limit with an optional offset.
pub struct LimitExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  limit: usize,
  offset: usize,
  skipped: usize,
  emitted: usize,
}

impl LimitExec {
  /// Creates the operator.
  pub const fn new(
    input: Box<PhysExec>,
    out_ty: Vec<SqlType>,
    limit: usize,
    offset: usize,
  ) -> Self {
    Self {
      out_ty,
      input,
      limit,
      offset,
      skipped: 0,
      emitted: 0,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    while self.emitted < self.limit {
      ctx.checkpoint().await?;
      let Some(mut chunk) = next_boxed(&mut self.input, ctx).await? else {
        return Ok(None);
      };
      if self.skipped < self.offset {
        let remaining = self.offset - self.skipped;
        if let Some(head) = chunk.split_off_front(remaining)? {
          self.skipped += head.row_len();
        }
        if self.skipped < self.offset {
          continue;
        }
      }
      let allowed = self.limit - self.emitted;
      if chunk.row_len() > allowed {
        chunk.truncate(allowed);
      }
      self.emitted += chunk.row_len();
      if chunk.is_empty() {
        continue;
      }
      return Ok(Some(chunk));
    }
    Ok(None)
  }
}

impl ExecutorMeta for LimitExec {
  fn name(&self) -> &'static str {
    "Limit"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Appends one key value in canonical hash-table encoding.
trait KeySink {
  fn clear_buf(&mut self);
  fn push_byte(&mut self, b: u8);
  fn extend_slice(&mut self, slice: &[u8]);
}

impl KeySink for Vec<u8> {
  #[inline]
  fn clear_buf(&mut self) {
    self.clear();
  }
  #[inline]
  fn push_byte(&mut self, b: u8) {
    self.push(b);
  }
  #[inline]
  fn extend_slice(&mut self, slice: &[u8]) {
    self.extend_from_slice(slice);
  }
}
