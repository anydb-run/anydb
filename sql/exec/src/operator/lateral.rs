/// Evaluates `left [NOT] IN (subquery rows)` under three-valued logic.
fn in_value<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left: &OwnedDatum,
  row_li: &[DataRow],
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  // SQL 3VL: `NULL IN ()` is FALSE; an empty candidate set is never NULL.
  if row_li.is_empty() {
    return Ok(OwnedDatum::Bool(false));
  }
  if left.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let mut saw_null = false;
  for (index, row) in row_li.iter().enumerate() {
    ctx.tick(index)?;
    let Some(candidate) = row.first() else {
      continue;
    };
    if candidate.is_null() {
      saw_null = true;
      continue;
    }
    if cmp_datum(left, candidate) == Ordering::Equal {
      return Ok(OwnedDatum::Bool(true));
    }
  }
  Ok(if saw_null {
    OwnedDatum::Null
  } else {
    OwnedDatum::Bool(false)
  })
}

/// Compares an already evaluated left tuple against candidate rows with SQL
/// three-valued logic.
///
/// Taking values instead of expressions lets a caller evaluate a volatile
/// left tuple exactly once and still decide every candidate batch against it.
fn row_in_value<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left_val_li: &[OwnedDatum],
  row_li: &[DataRow],
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  // SQL 3VL: `NULL IN ()` is FALSE; an empty candidate set is never NULL.
  if row_li.is_empty() {
    return Ok(OwnedDatum::Bool(false));
  }
  let mut saw_null = false;
  for (index, candidate) in row_li.iter().enumerate() {
    ctx.tick(index)?;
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
  Ok(if saw_null {
    OwnedDatum::Null
  } else {
    OwnedDatum::Bool(false)
  })
}

/// Collects the first column of every subquery row into one array.
fn array_value<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  elem_ty: SqlType,
  row_li: &[DataRow],
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let mut item_li = Vec::with_capacity(row_li.len());
  for (index, row) in row_li.iter().enumerate() {
    ctx.tick(index)?;
    let first = match row.first() {
      Some(value) => value.clone(),
      None => OwnedDatum::Null,
    };
    item_li.push(first);
  }
  Ok(OwnedDatum::Array(SqlArray::from_owned_slice(
    elem_ty, &item_li,
  )?))
}

/// Depth guard of a recursive CTE.
const RECURSIVE_MAX_DEPTH: u32 = 1_000;

/// Charges one lateral output row against the shared effective budget.
fn push_lateral_row(
  output_li: &mut Vec<DataRow>,
  used_byte: &mut usize,
  row: DataRow,
  budget: usize,
) -> Result<()> {
  *used_byte = used_byte.saturating_add(row_work_mem_byte(&row));
  ensure_work_mem(*used_byte, budget)?;
  output_li.push(row);
  Ok(())
}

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

/// Nested-loop join whose right input reads the current left row.
///
/// The right pipeline is compiled once. Its table-function arguments and join
/// predicates hold the shared outer-row cell, so a per-row [`PhysExec::reset`]
/// re-evaluates them against the new left row without rebuilding any operator.
pub struct LateralJoinExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec<B>>,
  right: Box<PhysExec<B>>,
  on: Option<Predicate>,
  outer: OuterRowCell,
  kind: JoinKind,
  right_width: usize,
  work_mem: usize,
  output_li: Vec<DataRow>,
  cursor: usize,
  /// Partially consumed left batch, kept across pulls.
  left_chunk: Option<DataChunk>,
  /// Next left row inside the held batch.
  left_row: usize,
  /// Whether the left side is exhausted.
  left_done: bool,
}

impl<B: KvClient> LateralJoinExec<B> {
  /// Creates the operator.
  pub fn new(
    left: Box<PhysExec<B>>,
    right: Box<PhysExec<B>>,
    on: Option<Predicate>,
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
      right,
      on,
      outer,
      kind,
      right_width,
      work_mem: usize::MAX,
      output_li: Vec::new(),
      cursor: 0,
      left_chunk: None,
      left_row: 0,
      left_done: false,
    }
  }

  /// Replaces the memory budget of the lateral output buffer.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  /// Restarts both inputs and clears the materialized join output.
  pub fn reset(&mut self) -> Result<()> {
    self.left.reset()?;
    self.right.reset()?;
    self.output_li.clear();
    self.cursor = 0;
    self.left_chunk = None;
    self.left_row = 0;
    self.left_done = false;
    Ok(())
  }

  /// Expands the next left row into the output buffer.
  ///
  /// The enclosing scope stack is rebuilt per row: the current row is
  /// prepended to the parent rows already held by the shared cell, and the
  /// guard restores it on every exit path, including an error returned while
  /// rebuilding a right side or evaluating its predicates.
  async fn expand_left_row<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    left_row: DataRow,
    parent_stack: &[DataRow],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let _scope = OuterScopeGuard {
      cell: Rc::clone(&self.outer),
      saved: parent_stack.to_vec(),
    };
    let mut stack = Vec::with_capacity(parent_stack.len().saturating_add(1));
    stack.push(left_row.clone());
    stack.extend(parent_stack.iter().cloned());
    *self.outer.borrow_mut() = stack;
    self.right.reset()?;
    let budget = effective_work_mem(self.work_mem, ctx);
    // The right side and the combined output share one effective budget: a
    // nested pipeline larger than the budget reports `WorkMemExceeded` instead
    // of growing without bound.
    let right_li = collect_work_mem_async(&mut self.right, ctx, budget).await?;
    let mut right_remaining = right_li.iter().fold(0usize, |used, row| {
      used.saturating_add(row_work_mem_byte(row))
    });
    let mut out_byte = 0usize;
    let mut found = false;
    for (index, right_row) in right_li.into_iter().enumerate() {
      ctx.tick(index)?;
      let right_byte = row_work_mem_byte(&right_row);
      right_remaining = right_remaining.saturating_sub(right_byte);
      let mut combined = left_row.clone();
      combined.extend(right_row);
      let keep = match &self.on {
        Some(pred) => eval_row_async(ctx, |ctx| pred.matches_in(&combined, ctx)).await?,
        None => true,
      };
      if !keep {
        continue;
      }
      found = true;
      if matches!(
        self.kind,
        JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
      ) {
        break;
      }
      let combined_byte = row_work_mem_byte(&combined);
      let next_byte = right_remaining
        .saturating_add(out_byte)
        .saturating_add(combined_byte);
      ensure_work_mem(next_byte, budget)?;
      out_byte = out_byte.saturating_add(combined_byte);
      self.output_li.push(combined);
    }
    match self.kind {
      JoinKind::Semi if found => {
        push_lateral_row(&mut self.output_li, &mut out_byte, left_row, budget)?;
      }
      JoinKind::Anti | JoinKind::AntiNullAware if !found => {
        push_lateral_row(&mut self.output_li, &mut out_byte, left_row, budget)?;
      }
      JoinKind::Left if !found => {
        let mut row = left_row;
        row.extend(repeat_n(OwnedDatum::Null, self.right_width));
        push_lateral_row(&mut self.output_li, &mut out_byte, row, budget)?;
      }
      _ => {}
    }
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    loop {
      if let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) {
        return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?));
      }
      if self.left_done {
        return Ok(None);
      }
      // Advance to the next left row, pulling the next left batch on the way.
      let ready = loop {
        let has_row = self
          .left_chunk
          .as_ref()
          .is_some_and(|chunk| self.left_row < chunk.row_len());
        if has_row {
          break true;
        }
        let Some(chunk) = next_boxed(&mut self.left, ctx).await? else {
          break false;
        };
        self.left_chunk = Some(chunk);
        self.left_row = 0;
      };
      if !ready {
        self.left_done = true;
        self.left_chunk = None;
        continue;
      }
      let chunk = self.left_chunk.as_ref().ok_or(Error::RowWidth)?;
      let row = self.left_row;
      self.left_row = self.left_row.saturating_add(1);
      let mut left_row = Vec::with_capacity(chunk.col_len());
      for col in 0..chunk.col_len() {
        left_row.push(chunk.owned(row, col).unwrap_or(OwnedDatum::Null));
      }
      let parent_stack = self.outer.borrow().clone();
      self.expand_left_row(left_row, &parent_stack, ctx).await?;
    }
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
    let mut run = RecursiveRun::new(self.out_ty.len(), self.union_all, ctx.work_mem);
    let seed = collect_work_mem_async(&mut self.seed, ctx, ctx.work_mem).await?;
    run.seed(seed, ctx)?;
    let mut depth = 0_u32;
    while !run.delta.is_empty() {
      ctx.checkpoint().await?;
      if depth >= RECURSIVE_MAX_DEPTH {
        return Err(Error::Invalid("recursive CTE exceeded its depth guard"));
      }
      *self.delta.borrow_mut() = take(&mut run.delta);
      self.step.reset()?;
      let remaining = ctx.work_mem.saturating_sub(run.retained_byte);
      let next = collect_work_mem_async(&mut self.step, ctx, remaining).await?;
      self.delta.borrow_mut().clear();
      run.accept(next, ctx)?;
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
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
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
  /// Rows already emitted from the current snapshot.
  cursor: usize,
  emitted: bool,
}

impl DeltaExec {
  /// Creates the operator.
  pub fn new(delta: Rc<RefCell<Vec<DataRow>>>, out_ty: Vec<SqlType>) -> Self {
    Self {
      out_ty,
      delta,
      cursor: 0,
      emitted: false,
    }
  }

  /// Re-emits the current work-table snapshot from its first row.
  pub fn reset(&mut self) {
    self.cursor = 0;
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
    // Each pull copies one bounded window of the snapshot instead of cloning
    // the whole work table into a single batch.
    let end = self.cursor.saturating_add(DEFAULT_CHUNK_ROW_CNT);
    let (row_li, drained) = {
      let delta = self.delta.borrow();
      let end = end.min(delta.len());
      (delta[self.cursor..end].to_vec(), end >= delta.len())
    };
    self.cursor = self.cursor.saturating_add(row_li.len());
    if drained {
      self.emitted = true;
    }
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_owned_row_li(
      self.out_ty.clone(),
      row_li,
    )?))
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
