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
  /// Sort-merge join.
  MergeJoin(Box<MergeJoinExec<B>>),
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
  }

  /// Pulls the next whole batch, or `None` once the operator is exhausted.
  pub async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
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
      Self::MergeJoin(exec) => exec.next_chunk(ctx).await,
      Self::Aggregate(exec) => exec.next_chunk(ctx).await,
      Self::Window(exec) => exec.next_chunk(ctx).await,
      Self::SetOp(exec) => exec.next_chunk(ctx).await,
      Self::Subquery(exec) => exec.next_chunk(ctx).await,
      Self::CorrelatedSubquery(exec) => exec.next_chunk(ctx).await,
      Self::LateralJoin(exec) => exec.next_chunk(ctx).await,
      Self::RecursiveCte(exec) => exec.next_chunk(ctx).await,
      Self::Delta(exec) => exec.next_chunk(ctx).await,
      Self::Scan(exec) => exec.next_chunk(ctx).await,
      Self::Insert(_) | Self::Update(_) | Self::Delete(_) | Self::Merge(_) => Err(Error::Invalid(
        "data-modifying execution requires an explicit DML host",
      )),
      Self::CopyTo(exec) => exec.next_chunk(ctx).await,
      Self::Analyze(exec) => exec.next_chunk(ctx).await,
      Self::Hierarchy(exec) => exec.next_chunk(ctx).await,
      Self::Sequence(exec) => exec.next_chunk(ctx).await,
      Self::TableFunc(exec) => exec.next_chunk(ctx).await,
    }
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
    match self {
      Self::Insert(exec) => exec.next_chunk_with_host(ctx, host).await,
      Self::Update(exec) => exec.next_chunk_with_host(ctx, host).await,
      Self::Delete(exec) => exec.next_chunk_with_host(ctx, host).await,
      Self::Merge(exec) => exec.next_chunk_with_host(ctx, host).await,
      _ => self.next_chunk(ctx).await,
    }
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
      Self::MergeJoin(exec) => exec.reset(),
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
    let row = vec![OwnedDatum::Null; self.out_ty.len()];
    Ok(Some(DataChunk::from_row_li(
      self.out_ty.clone(),
      vec![row],
    )?))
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

/// One data-modifying CTE materialized on first pull and replayed afterwards.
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

  /// Replays the materialized rows from the start.
  pub fn reset(&mut self) -> Result<()> {
    if let Some(inner) = self.inner.as_mut() {
      inner.reset()?;
    }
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
      for expr_row in &self.expr_row_li {
        let mut out = Vec::with_capacity(expr_row.len());
        for expr in expr_row {
          out.push(eval_row_async(ctx, |ctx| expr.eval_in(&[], ctx)).await?);
        }
        row_li.push(out);
      }
      return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
    }
    if self.row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(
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
}

impl<B: KvClient> FilterExec<B> {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec<B>>, pred: Predicate, out_ty: Vec<SqlType>) -> Self {
    Self {
      out_ty,
      input,
      pred: Box::new(pred),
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
      let mut value_li = vec![OwnedDatum::Null; chunk.col_len()];
      let mut keep = Vec::with_capacity(chunk.row_len());
      for row in 0..chunk.row_len() {
        for (col, slot) in value_li.iter_mut().enumerate() {
          *slot = chunk.value(row, col).cloned().unwrap_or(OwnedDatum::Null);
        }
        if eval_row_async(ctx, |ctx| self.pred.matches_in(&value_li, ctx)).await? {
          keep.push(row);
        }
      }
      if !keep.is_empty() {
        if self.out_ty.is_empty() {
          return Ok(Some(DataChunk::from_row_li(
            Vec::new(),
            vec![Vec::new(); keep.len()],
          )?));
        }
        let mut col_li: Vec<Vec<OwnedDatum>> = Vec::with_capacity(chunk.col_len());
        for col in 0..chunk.col_len() {
          let lane = chunk.col_slice(col).unwrap_or(&[]);
          col_li.push(
            keep
              .iter()
              .map(|&row| lane.get(row).cloned().unwrap_or(OwnedDatum::Null))
              .collect(),
          );
        }
        return Ok(Some(DataChunk::from_column(self.out_ty.clone(), col_li)?));
      }
    }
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
pub struct ProjectExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  item_li: Vec<ScalarExpr>,
  has_unnest: bool,
}

impl<B: KvClient> ProjectExec<B> {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec<B>>, item_li: Vec<ScalarExpr>, out_ty: Vec<SqlType>) -> Self {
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
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
      return Ok(None);
    };
    let mut out_col_li: Vec<Vec<OwnedDatum>> = (0..self.item_li.len())
      .map(|_| Vec::with_capacity(chunk.row_len()))
      .collect();
    let mut value_li = vec![OwnedDatum::Null; chunk.col_len()];
    for row in 0..chunk.row_len() {
      for (col, slot) in value_li.iter_mut().enumerate() {
        *slot = chunk.value(row, col).cloned().unwrap_or(OwnedDatum::Null);
      }
      if !self.has_unnest {
        for (item, col) in self.item_li.iter().zip(out_col_li.iter_mut()) {
          col.push(eval_row_async(ctx, |ctx| item.eval_in(&value_li, ctx)).await?);
        }
        continue;
      }
      let mut column_li = Vec::with_capacity(self.item_li.len());
      let mut row_cnt = 0usize;
      for item in &self.item_li {
        let value = match item.unnest_arg() {
          Some(inner) => eval_row_async(ctx, |ctx| inner.eval_in(&value_li, ctx)).await?,
          None => eval_row_async(ctx, |ctx| item.eval_in(&value_li, ctx)).await?,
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
        for (column, out) in column_li.iter().zip(out_col_li.iter_mut()) {
          out.push(match column {
            ProjectColumn::Scalar(value) => value.clone(),
            ProjectColumn::Spread(item_li) => {
              item_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
            }
          });
        }
      }
    }
    if self.out_ty.is_empty() {
      let row_cnt = out_col_li.first().map_or(chunk.row_len(), Vec::len);
      return Ok(Some(DataChunk::from_row_li(
        Vec::new(),
        vec![Vec::new(); row_cnt],
      )?));
    }
    Ok(Some(DataChunk::from_column(self.out_ty.clone(), out_col_li)?))
  }

  /// Restarts the input scan.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()
  }
}

impl<B: KvClient> ExecutorMeta for ProjectExec<B> {
  fn name(&self) -> &'static str {
    "Project"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Row limit with an optional offset.
pub struct LimitExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  limit: usize,
  offset: usize,
  skipped: usize,
  emitted: usize,
}

impl<B: KvClient> LimitExec<B> {
  /// Creates the operator.
  pub const fn new(
    input: Box<PhysExec<B>>,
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
    ctx: &mut ExecContext<D, P, B>,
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

  /// Restarts the input scan and the limit counters.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.skipped = 0;
    self.emitted = 0;
    Ok(())
  }
}

impl<B: KvClient> ExecutorMeta for LimitExec<B> {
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
