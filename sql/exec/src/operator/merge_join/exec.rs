// Sort-merge join execution.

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
      let mut pair_step = 0usize;
      for (left_index, left_row) in left_row_li.iter().enumerate() {
        ctx.tick(left_index)?;
        let mut excluded = false;
        for right_row in &right_row_li {
          ctx.tick(pair_step)?;
          pair_step = pair_step.saturating_add(1);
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
    let mut pair_step = 0usize;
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
              ctx.tick(pair_step)?;
              pair_step = pair_step.saturating_add(1);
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
          ctx.tick(index)?;
          if !left_hit[index] {
            out.push(self.left_join(row, None));
          }
        }
        if self.kind == JoinKind::Full {
          for (index, row) in right_row_li.iter().enumerate() {
            ctx.tick(index)?;
            if !right_hit[index] {
              out.push(self.right_join(None, row));
            }
          }
        }
      }
      JoinKind::Anti => {
        for (index, row) in left_row_li.iter().enumerate() {
          ctx.tick(index)?;
          if !left_hit[index] {
            out.push(row.clone());
          }
        }
      }
      JoinKind::Right => {
        for (index, row) in right_row_li.iter().enumerate() {
          ctx.tick(index)?;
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
    for (index, (left_key, right_key)) in
      self.left_key_li.iter().zip(&self.right_key_li).enumerate()
    {
      ctx.tick(index)?;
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
    for (index, (left_key, right_key)) in
      self.left_key_li.iter().zip(&self.right_key_li).enumerate()
    {
      ctx.tick(index)?;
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
    for (index, (left_key, right_key)) in
      self.left_key_li.iter().zip(&self.right_key_li).enumerate()
    {
      ctx.tick(index)?;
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
      ctx.tick(end)?;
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
      ctx.tick(end)?;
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
