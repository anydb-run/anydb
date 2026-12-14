impl<B: KvClient> MergeJoinExec<B> {
  /// Creates the operator.
  pub fn new(
    left: Box<PhysExec<B>>,
    right: Box<PhysExec<B>>,
    left_key_li: Vec<ScalarExpr>,
    right_key_li: Vec<ScalarExpr>,
    kind: JoinKind,
    out_ty: Vec<SqlType>,
  ) -> Self {
    let left_width = left.schema().len();
    let right_width = right.schema().len();
    Self {
      out_ty,
      left,
      right,
      left_key_li,
      right_key_li,
      kind,
      left_width,
      right_width,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    // Materialize both sides under `work_mem`, failing fast while collecting
    // instead of after the whole relation is resident.
    let mut left_row_li = collect_work_mem_async(&mut self.left, ctx, ctx.work_mem).await?;
    let mut right_row_li = collect_work_mem_async(&mut self.right, ctx, ctx.work_mem).await?;
    // `NOT IN` is not an equi-join: a right row that is only `UNKNOWN`
    // against a left row still excludes it, so the merge key order cannot
    // decide the result. Evaluate the per-column three-valued comparison
    // directly, matching `HashJoinExec`.
    if self.kind == JoinKind::AntiNullAware {
      let mut out = Vec::new();
      for left_row in &left_row_li {
        let mut excluded = false;
        for right_row in &right_row_li {
          if self.anti_excluded(left_row, right_row, ctx)? {
            excluded = true;
            break;
          }
        }
        if !excluded {
          out.push(left_row.clone());
        }
      }
      self.output_li = out;
      self.initialized = true;
      return Ok(());
    }
    sort_by_expr(&mut left_row_li, &self.left_key_li, ctx)?;
    sort_by_expr(&mut right_row_li, &self.right_key_li, ctx)?;
    let mut out = Vec::new();
    let mut left_hit = vec![false; left_row_li.len()];
    let mut right_hit = vec![false; right_row_li.len()];
    let mut left_index = 0usize;
    let mut right_index = 0usize;
    while left_index < left_row_li.len() && right_index < right_row_li.len() {
      ctx.checkpoint().await?;
      let Some(left_row) = left_row_li.get(left_index) else {
        break;
      };
      let Some(right_row) = right_row_li.get(right_index) else {
        break;
      };
      let order = self.cmp_key(left_row, right_row, ctx)?;
      match order {
        Ordering::Less => {
          if matches!(self.kind, JoinKind::Left | JoinKind::Full) {
            out.push(self.left_join(left_row, None));
            if let Some(slot) = left_hit.get_mut(left_index) {
              *slot = true;
            }
          }
          left_index += 1;
        }
        Ordering::Greater => {
          if matches!(self.kind, JoinKind::Right | JoinKind::Full) {
            out.push(self.right_join(None, right_row));
          }
          if let Some(slot) = right_hit.get_mut(right_index) {
            *slot = true;
          }
          right_index += 1;
        }
        Ordering::Equal => {
          if !self.key_match(left_row, right_row, ctx)? {
            // A `NULL` on either side never satisfies an equi-join. Advance
            // both cursors so the null groups terminate without matching.
            left_index += 1;
            right_index += 1;
            continue;
          }
          let left_end = self.group_end(&left_row_li, left_index, ctx)?;
          let right_end = self.group_end_right(&right_row_li, right_index, ctx)?;
          for li in left_index..left_end {
            for ri in right_index..right_end {
              let Some(left_row) = left_row_li.get(li) else {
                continue;
              };
              let Some(right_row) = right_row_li.get(ri) else {
                continue;
              };
              if let Some(slot) = left_hit.get_mut(li) {
                *slot = true;
              }
              if let Some(slot) = right_hit.get_mut(ri) {
                *slot = true;
              }
              if !matches!(
                self.kind,
                JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
              ) {
                out.push(self.left_join(left_row, Some(right_row)));
              }
            }
            if self.kind == JoinKind::Semi
              && let Some(left_row) = left_row_li.get(li)
            {
              out.push(left_row.clone());
            }
          }
          left_index = left_end;
          right_index = right_end;
        }
      }
    }
    match self.kind {
      JoinKind::Left | JoinKind::Full => {
        for (index, row) in left_row_li.iter().enumerate() {
          if !left_hit[index] {
            out.push(self.left_join(row, None));
          }
        }
        if self.kind == JoinKind::Full {
          for (index, row) in right_row_li.iter().enumerate() {
            if !right_hit[index] {
              out.push(self.right_join(None, row));
            }
          }
        }
      }
      JoinKind::Anti => {
        for (index, row) in left_row_li.iter().enumerate() {
          if !left_hit[index] {
            out.push(row.clone());
          }
        }
      }
      JoinKind::Right => {
        for (index, row) in right_row_li.iter().enumerate() {
          if !right_hit[index] {
            out.push(self.right_join(None, row));
          }
        }
      }
      _ => {}
    }
    self.output_li = out;
    self.initialized = true;
    Ok(())
  }

  fn cmp_key<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    left_row: &[OwnedDatum],
    right_row: &[OwnedDatum],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<Ordering> {
    for (left_key, right_key) in self.left_key_li.iter().zip(&self.right_key_li) {
      let left = left_key.eval_in(left_row, ctx)?;
      let right = right_key.eval_in(right_row, ctx)?;
      match (left.is_null(), right.is_null()) {
        (true, true) => {}
        // PostgreSQL's ascending default places `NULL` last.
        (true, false) => return Ok(Ordering::Greater),
        (false, true) => return Ok(Ordering::Less),
        (false, false) => {
          let order = cmp_datum(&left, &right);
          if order != Ordering::Equal {
            return Ok(order);
          }
        }
      }
    }
    Ok(Ordering::Equal)
  }

  /// Whether a `NOT IN` probe row is excluded by one right row.
  ///
  /// A row comparison yields TRUE when every column pair is equal, UNKNOWN
  /// when some pair is `NULL` and no other pair differs, and FALSE only when
  /// a non-null pair differs. `NOT IN` keeps a probe row only against FALSE.
  fn anti_excluded<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    left_row: &[OwnedDatum],
    right_row: &[OwnedDatum],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<bool> {
    for (left_key, right_key) in self.left_key_li.iter().zip(&self.right_key_li) {
      let left = left_key.eval_in(left_row, ctx)?;
      let right = right_key.eval_in(right_row, ctx)?;
      if left.is_null() || right.is_null() {
        continue;
      }
      if cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    Ok(true)
  }

  /// Whether two rows with equal sort keys may actually join.
  fn key_match<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    left_row: &[OwnedDatum],
    right_row: &[OwnedDatum],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<bool> {
    for (left_key, right_key) in self.left_key_li.iter().zip(&self.right_key_li) {
      let left = left_key.eval_in(left_row, ctx)?;
      let right = right_key.eval_in(right_row, ctx)?;
      if left.is_null() || right.is_null() || cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    Ok(true)
  }

  fn group_end<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row_li: &[DataRow],
    start: usize,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<usize> {
    let Some(row) = row_li.get(start) else {
      return Ok(start);
    };
    let mut end = start + 1;
    while let Some(next) = row_li.get(end) {
      if self.cmp_left_key(row, next, ctx)? != Ordering::Equal {
        break;
      }
      end += 1;
    }
    Ok(end)
  }

  fn group_end_right<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row_li: &[DataRow],
    start: usize,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<usize> {
    let Some(row) = row_li.get(start) else {
      return Ok(start);
    };
    let mut end = start + 1;
    while let Some(next) = row_li.get(end) {
      if self.cmp_right_key(row, next, ctx)? != Ordering::Equal {
        break;
      }
      end += 1;
    }
    Ok(end)
  }

  fn cmp_left_key<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    left_row: &[OwnedDatum],
    right_row: &[OwnedDatum],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<Ordering> {
    for key in &self.left_key_li {
      let left = key.eval_in(left_row, ctx)?;
      let right = key.eval_in(right_row, ctx)?;
      match (left.is_null(), right.is_null()) {
        (true, true) => {}
        // PostgreSQL's ascending default places `NULL` last.
        (true, false) => return Ok(Ordering::Greater),
        (false, true) => return Ok(Ordering::Less),
        (false, false) => {
          let order = cmp_datum(&left, &right);
          if order != Ordering::Equal {
            return Ok(order);
          }
        }
      }
    }
    Ok(Ordering::Equal)
  }

  fn cmp_right_key<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    left_row: &[OwnedDatum],
    right_row: &[OwnedDatum],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<Ordering> {
    for key in &self.right_key_li {
      let left = key.eval_in(left_row, ctx)?;
      let right = key.eval_in(right_row, ctx)?;
      match (left.is_null(), right.is_null()) {
        (true, true) => {}
        // PostgreSQL's ascending default places `NULL` last.
        (true, false) => return Ok(Ordering::Greater),
        (false, true) => return Ok(Ordering::Less),
        (false, false) => {
          let order = cmp_datum(&left, &right);
          if order != Ordering::Equal {
            return Ok(order);
          }
        }
      }
    }
    Ok(Ordering::Equal)
  }

  fn left_join(&self, left: &[OwnedDatum], right: Option<&DataRow>) -> DataRow {
    let mut out = Vec::with_capacity(left.len().saturating_add(self.right_width));
    out.extend_from_slice(left);
    match right {
      Some(row) => out.extend(row.iter().cloned()),
      None => out.extend(repeat_n(OwnedDatum::Null, self.right_width)),
    }
    out
  }

  fn right_join(&self, left: Option<&DataRow>, right: &[OwnedDatum]) -> DataRow {
    let mut out = Vec::with_capacity(self.left_width.saturating_add(right.len()));
    match left {
      Some(row) => out.extend(row.iter().cloned()),
      None => out.extend(repeat_n(OwnedDatum::Null, self.left_width)),
    }
    out.extend_from_slice(right);
    out
  }

  /// Restarts both inputs and clears the materialized join output.
  pub fn reset(&mut self) -> Result<()> {
    self.left.reset()?;
    self.right.reset()?;
    self.initialized = false;
    self.output_li.clear();
    self.cursor = 0;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) else {
      return Ok(None);
    };
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
  }
}

impl<B: KvClient> ExecutorMeta for MergeJoinExec<B> {
  fn name(&self) -> &'static str {
    "MergeJoin"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Collects every row of an input operator.
pub async fn collect_all_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  input: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = next_boxed(input, ctx).await? {
    ctx.checkpoint().await?;
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

/// Collects every row while charging each materialized row against `work_mem`.
pub(crate) async fn collect_work_mem_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  input: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
  limit_byte: usize,
) -> Result<Vec<DataRow>> {
  let mut out = Vec::new();
  let mut used_byte = 0usize;
  while let Some(chunk) = next_boxed(input, ctx).await? {
    ctx.checkpoint().await?;
    for row in chunk.row_iter() {
      used_byte = used_byte.saturating_add(row_work_mem_byte(&row));
      ensure_work_mem(used_byte, limit_byte)?;
      out.push(row);
    }
  }
  Ok(out)
}

/// Collects at most `max` rows, stopping once the bound is reached.
pub async fn collect_bounded_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  input: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
  max: usize,
) -> Result<Vec<DataRow>> {
  let mut out = Vec::new();
  while out.len() < max {
    let Some(chunk) = next_boxed(input, ctx).await? else {
      break;
    };
    ctx.checkpoint().await?;
    for row in chunk.row_iter() {
      out.push(row);
      if out.len() >= max {
        break;
      }
    }
  }
  Ok(out)
}

fn sort_by_expr<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  row_li: &mut [DataRow],
  key_li: &[ScalarExpr],
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let mut decorated: Vec<(Vec<OwnedDatum>, usize)> = Vec::with_capacity(row_li.len());
  for (index, row) in row_li.iter().enumerate() {
    let mut key = Vec::with_capacity(key_li.len());
    for expr in key_li {
      key.push(expr.eval_in(row, ctx)?);
    }
    decorated.push((key, index));
  }
  decorated.sort_by(|left, right| {
    for (left_value, right_value) in left.0.iter().zip(&right.0) {
      match (left_value.is_null(), right_value.is_null()) {
        (true, true) => {}
        (true, false) => return Ordering::Greater,
        (false, true) => return Ordering::Less,
        (false, false) => {
          let order = cmp_datum(left_value, right_value);
          if order != Ordering::Equal {
            return order;
          }
        }
      }
    }
    left.1.cmp(&right.1)
  });
  let original = row_li.to_vec();
  let mut slot_li: Vec<Option<DataRow>> = original.into_iter().map(Some).collect();
  for (position, (_, index)) in decorated.into_iter().enumerate() {
    if let Some(row) = slot_li.get_mut(index).and_then(Option::take)
      && let Some(slot) = row_li.get_mut(position)
    {
      *slot = row;
    }
  }
  Ok(())
}

/// Set operation over two inputs with exact duplicate handling.
pub struct SetOpExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec<B>>,
  right: Box<PhysExec<B>>,
  kind: SetOpKind,
  all: bool,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
  left_done: bool,
}

impl<B: KvClient> SetOpExec<B> {
  /// Creates the operator.
  pub fn new(
    left: Box<PhysExec<B>>,
    right: Box<PhysExec<B>>,
    kind: SetOpKind,
    all: bool,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      left,
      right,
      kind,
      all,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
      left_done: false,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let left_row_li = collect_work_mem_async(&mut self.left, ctx, ctx.work_mem).await?;
    let right_row_li = collect_work_mem_async(&mut self.right, ctx, ctx.work_mem).await?;
    let width = self.out_ty.len();
    let key_li: Vec<usize> = (0..width).collect();
    let mut seen: HashSet<Vec<u8>> = HashSet::default();
    let mut out = Vec::new();
    match self.kind {
      SetOpKind::Union => {
        for row in left_row_li.into_iter().chain(right_row_li) {
          let key = row_key(&row, &key_li)?;
          if self.all || seen.insert(key) {
            out.push(row);
          }
        }
      }
      SetOpKind::Intersect => {
        let mut right_cnt: HashMap<Vec<u8>, usize> = HashMap::default();
        for row in &right_row_li {
          *right_cnt.entry(row_key(row, &key_li)?).or_insert(0) += 1;
        }
        for row in left_row_li {
          let key = row_key(&row, &key_li)?;
          if self.all {
            if let Some(cnt) = right_cnt.get_mut(&key)
              && *cnt > 0
            {
              *cnt -= 1;
              out.push(row);
            }
          } else if right_cnt.contains_key(&key) && seen.insert(key) {
            out.push(row);
          }
        }
      }
      SetOpKind::Except => {
        let mut right_cnt: HashMap<Vec<u8>, usize> = HashMap::default();
        for row in &right_row_li {
          *right_cnt.entry(row_key(row, &key_li)?).or_insert(0) += 1;
        }
        for row in left_row_li {
          let key = row_key(&row, &key_li)?;
          if self.all {
            if let Some(cnt) = right_cnt.get_mut(&key)
              && *cnt > 0
            {
              *cnt -= 1;
              continue;
            }
            out.push(row);
          } else if !right_cnt.contains_key(&key) && seen.insert(key) {
            out.push(row);
          }
        }
      }
    }
    self.output_li = out;
    self.initialized = true;
    Ok(())
  }

  /// Restarts both inputs and clears the set-operation output.
  pub fn reset(&mut self) -> Result<()> {
    self.left.reset()?;
    self.right.reset()?;
    self.initialized = false;
    self.output_li.clear();
    self.cursor = 0;
    self.left_done = false;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    // `UNION ALL` streams both inputs in O(1) space; no dedup set is needed.
    if self.kind == SetOpKind::Union && self.all {
      loop {
        if !self.left_done {
          match next_boxed(&mut self.left, ctx).await? {
            Some(chunk) if !chunk.is_empty() => return Ok(Some(chunk)),
            Some(_) => continue,
            None => self.left_done = true,
          }
        }
        // The pull hands off through a box because the child future is
        // type-recursive through `PhysExec::next_chunk`.
        return Box::pin(self.right.next_chunk(ctx)).await;
      }
    }
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) else {
      return Ok(None);
    };
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
  }
}

impl<B: KvClient> ExecutorMeta for SetOpExec<B> {
  fn name(&self) -> &'static str {
    "SetOp"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One pre-bound subquery executed before the enclosing plan emits rows.
pub struct SubqueryPlan<B: KvClient = TiKvClient> {
  /// Evaluation kind.
  pub kind: SubqueryKind,
  /// Left operands of an `IN` / row-`IN` test.
  pub left_li: Vec<ScalarExpr>,
  /// Element type collected by an `ARRAY(SELECT ...)` subquery.
  pub elem_ty: SqlType,
  /// Subquery plan.
  pub child: Box<PhysExec<B>>,
  /// Index into [`SlotValue::subquery_li`], the plan identifier.
  pub index: usize,
}

/// Publishes scalar subquery results into the cell shared by every bound
/// expression, then streams the wrapped plan unchanged.
pub struct SubqueryExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  plan_li: Vec<SubqueryPlan<B>>,
  subquery: SubqueryCell,
  initialized: bool,
}

impl<B: KvClient> SubqueryExec<B> {
  /// Creates the operator.
  pub fn new(
    input: Box<PhysExec<B>>,
    plan_li: Vec<SubqueryPlan<B>>,
    subquery: SubqueryCell,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      input,
      plan_li,
      subquery,
      initialized: false,
    }
  }

  /// Restarts the input and every pre-executed subquery plan.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    for plan in &mut self.plan_li {
      plan.child.reset()?;
    }
    self.subquery.borrow_mut().clear();
    self.initialized = false;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialized = true;
      // Scalar and EXISTS results are published before any `IN` comparison so
      // `(SELECT expr) IN (SELECT ...)` sees the already-evaluated left value.
      // Update the shared cell in place per slot so nested `SubqueryExec` nodes
      // sharing `self.subquery` do not have their populated slots overwritten.
      for in_pass in [false, true] {
        for plan in &mut self.plan_li {
          if (plan.kind == SubqueryKind::In) != in_pass {
            continue;
          }
          ctx.checkpoint().await?;
          let value = match plan.kind {
            SubqueryKind::Scalar => {
              let row_li = collect_bounded_async(&mut plan.child, ctx, 2).await?;
              if row_li.len() > 1 {
                return Err(Error::CardinalityViolation(
                  "more than one row returned by a subquery used as an expression",
                ));
              }
              row_li
                .first()
                .and_then(|row| row.first())
                .cloned()
                .unwrap_or(OwnedDatum::Null)
            }
            SubqueryKind::Exists => {
              let row_li = collect_bounded_async(&mut plan.child, ctx, 1).await?;
              OwnedDatum::Bool(!row_li.is_empty())
            }
            SubqueryKind::In => match plan.left_li.first() {
              // A correlated `IN` operand depends on the outer row, which this
              // pre-pass cannot see; it stays `NULL` instead of guessing.
              Some(left) => {
                let left_value = left.eval_in(&[], ctx)?;
                in_probe_async(&left_value, &mut plan.child, ctx).await?
              }
              None => OwnedDatum::Null,
            },
            SubqueryKind::RowIn => {
              row_in_probe_async(&plan.left_li, &[], &mut plan.child, ctx).await?
            }
            SubqueryKind::Array => {
              // The array payload is the one shape that must materialize;
              // charge every row so an oversized set fails fast.
              let row_li = collect_work_mem_async(&mut plan.child, ctx, ctx.work_mem).await?;
              array_value(plan.elem_ty, &row_li)?
            }
          };
          let mut shared = self.subquery.borrow_mut();
          if shared.len() <= plan.index {
            shared.resize(plan.index.saturating_add(1), OwnedDatum::Null);
          }
          if let Some(slot) = shared.get_mut(plan.index) {
            *slot = value;
          }
        }
      }
    }
    // Same type-recursive hand-off as every parent-child pull.
    Box::pin(self.input.next_chunk(ctx)).await
  }
}

impl<B: KvClient> ExecutorMeta for SubqueryExec<B> {
  fn name(&self) -> &'static str {
    "Subquery"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
