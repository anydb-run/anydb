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
  output_li: Vec<DataRow>,
  cursor: usize,
  initialized: bool,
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
      output_li: Vec::new(),
      cursor: 0,
      initialized: false,
    }
  }

  /// Restarts both inputs and clears the materialized join output.
  pub fn reset(&mut self) -> Result<()> {
    self.left.reset()?;
    self.right.reset()?;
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
      self.right.reset()?;
      let right_li = Box::pin(collect_all_async(&mut self.right, ctx)).await?;
      let mut found = false;
      for right_row in right_li {
        let mut combined = left_row.clone();
        combined.extend(right_row);
        if let Some(pred) = &self.on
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
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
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
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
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
