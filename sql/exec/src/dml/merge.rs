/// One `MERGE` action.
#[derive(Clone, Debug)]
pub enum MergeActionSpec {
  /// `DO NOTHING`.
  Nothing,
  /// `UPDATE SET ...` over target row slots.
  Update {
    /// Target slot and replacement expression evaluated over target ++ source.
    set_li: Vec<(usize, ScalarExpr)>,
  },
  /// `INSERT (columns) VALUES (...)`.
  Insert {
    /// Target slots receiving a value.
    col_li: Vec<usize>,
    /// Expressions evaluated over the source row.
    value_li: Vec<ScalarExpr>,
  },
  /// `DELETE`.
  Delete,
}

/// Selected `MERGE` action, per-branch `USING` filter, `WITH CHECK` predicate
/// and the clause condition that selected it.
type PickedAction = (
  MergeActionSpec,
  Option<Predicate>,
  Option<Predicate>,
  Option<Predicate>,
  Option<Predicate>,
);

/// One bound `MERGE` `WHEN` clause.
#[derive(Clone, Debug)]
pub struct MergeWhen {
  /// Match side of the clause.
  pub matched: MergeMatch,
  /// Optional `AND` condition.
  pub condition: Option<Predicate>,
  /// Per-branch row-security `USING` predicate evaluated over the target row.
  pub using_filter: Option<Predicate>,
  /// Row-security `WITH CHECK` over the rewritten target row.
  pub check: Option<Predicate>,
  /// Oracle post-update `DELETE WHERE` predicate over `updated target ++ source`.
  ///
  /// The row is deleted only when the predicate is `TRUE`; `FALSE` and `NULL`
  /// both keep the update.
  pub delete_where: Option<Predicate>,
  /// Action taken when the clause is selected.
  pub action: MergeActionSpec,
}

/// Static schema of one `MERGE` target.
#[derive(Clone, Debug)]
pub struct MergeCfg {
  /// Projected target columns in row order.
  pub target_projection: Vec<ColId>,
  /// Target primary-key columns in key order (composite keys included).
  pub pk_col_li: Vec<ColId>,
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
  /// Predicate re-evaluated against the freshly locked row (EPQ).
  pub where_pred: Option<Predicate>,
}

impl MergeCfg {
  /// Builds a configuration over the full target projection.
  pub fn full(store: &TableStore, out_ty: Vec<SqlType>) -> Result<Self> {
    Ok(Self {
      target_projection: store.full_projection(),
      pk_col_li: declared_pk_col_li(store)?,
      out_ty,
      where_pred: None,
    })
  }
}

/// Rows visible to one `MERGE` action.
struct MergeRow<'a> {
  target: Option<&'a DataRow>,
  source: Option<&'a DataRow>,
  combined: &'a [OwnedDatum],
  using_filter: Option<&'a Predicate>,
  check: Option<&'a Predicate>,
  condition: Option<&'a Predicate>,
  /// Post-update `DELETE WHERE` predicate of an Oracle `MERGE`.
  delete_where: Option<&'a Predicate>,
}

/// PG 19 `MERGE` executor.
pub struct MergeExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  store: Rc<TableStore>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  target: Box<PhysExec<B>>,
  source: Box<PhysExec<B>>,
  on: Predicate,
  when_li: Vec<MergeWhen>,
  cfg: Box<MergeCfg>,
  returning: Option<Box<ReturningSpec>>,
  using_filter: Option<Predicate>,
  branch_using_update: Option<Predicate>,
  branch_using_delete: Option<Predicate>,
  probe_li: Vec<UniqueProbe>,
  correlated: Option<Box<DmlCorrelatedSubquery<B>>>,
  /// Visible target rows, indexed by the match bookkeeping below.
  target_row_li: Vec<DataRow>,
  /// Source rows left to merge, drained one row per pull window.
  source_li: Option<Vec<DataRow>>,
  source_cursor: usize,
  /// Target rows left for the `NOT MATCHED BY SOURCE` pass.
  target_cursor: usize,
  matched_li: Vec<bool>,
  touched_li: Vec<bool>,
  equi: Option<(usize, usize)>,
  /// Target row positions keyed by their encoded equi column.
  index: HashMap<Vec<u8>, Vec<usize>>,
  /// `RETURNING` rows waiting for a bounded batch.
  returning_row_li: Vec<DataRow>,
  returning_cursor: usize,
  begun: bool,
  flushed: bool,
  done: bool,
}

impl<B: KvClient> MergeExec<B> {
  /// Creates the merge operator.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    target: Box<PhysExec<B>>,
    source: Box<PhysExec<B>>,
    on: Predicate,
    cfg: MergeCfg,
  ) -> Self {
    Self {
      out_ty: cfg.out_ty.clone(),
      store: Rc::new(store),
      txn,
      target,
      source,
      on,
      when_li: Vec::new(),
      cfg: Box::new(cfg),
      returning: None,
      using_filter: None,
      branch_using_update: None,
      branch_using_delete: None,
      probe_li: Vec::new(),
      correlated: None,
      target_row_li: Vec::new(),
      source_li: None,
      source_cursor: 0,
      target_cursor: 0,
      matched_li: Vec::new(),
      touched_li: Vec::new(),
      equi: None,
      index: HashMap::default(),
      returning_row_li: Vec::new(),
      returning_cursor: 0,
      begun: false,
      flushed: false,
      done: false,
    }
  }

  /// Attaches the ordered `WHEN` clauses.
  pub fn with_when_li(mut self, when_li: Vec<MergeWhen>) -> Self {
    self.when_li = when_li;
    self
  }

  /// Statement-level events present in the merge plan, in PostgreSQL order.
  fn stmt_event_li(&self) -> Vec<DmlEvent> {
    let mut has_insert = false;
    let mut has_update = false;
    let mut has_delete = false;
    for when in &self.when_li {
      match when.action {
        MergeActionSpec::Insert { .. } => has_insert = true,
        MergeActionSpec::Update { .. } => has_update = true,
        MergeActionSpec::Delete => has_delete = true,
        MergeActionSpec::Nothing => {}
      }
    }
    let mut out = Vec::with_capacity(3);
    if has_insert {
      out.push(DmlEvent::Insert);
    }
    if has_update {
      out.push(DmlEvent::Update);
    }
    if has_delete {
      out.push(DmlEvent::Delete);
    }
    out
  }

  /// Attaches the row-security `USING` predicate over target rows.
  pub fn with_using_filter(mut self, pred: Predicate) -> Self {
    self.using_filter = Some(pred);
    self
  }

  /// Attaches per-branch `UPDATE`/`DELETE` row-security `USING` predicates.
  pub fn with_branch_using(
    mut self,
    update_using: Option<Predicate>,
    delete_using: Option<Predicate>,
  ) -> Self {
    self.branch_using_update = update_using;
    self.branch_using_delete = delete_using;
    self
  }

  /// Attaches a `RETURNING` projection.
  pub fn with_returning(mut self, returning: ReturningSpec) -> Self {
    self.returning = Some(Box::new(returning));
    self
  }

  /// Attaches the correlated subqueries re-evaluated against every locked row.
  #[must_use]
  pub fn with_correlated(mut self, corr: DmlCorrelatedSubquery<B>) -> Self {
    self.correlated = Some(Box::new(corr));
    self
  }

  /// Restarts both inputs and clears the statement state.
  pub fn reset(&mut self) -> Result<()> {
    self.target.reset()?;
    self.source.reset()?;
    self.target_row_li.clear();
    self.source_li = None;
    self.source_cursor = 0;
    self.target_cursor = 0;
    self.matched_li.clear();
    self.touched_li.clear();
    self.equi = None;
    self.index.clear();
    self.returning_row_li.clear();
    self.returning_cursor = 0;
    self.begun = false;
    self.flushed = false;
    self.done = false;
    Ok(())
  }

  /// Store handle the statement writes through.
  pub fn store_handle(&self) -> Rc<TableStore> {
    Rc::clone(&self.store)
  }

  /// Pulls the next batch through an explicit host implementation.
  ///
  /// Both sides materialize once under `work_mem`, source rows merge one at a
  /// time, and `RETURNING` output drains in bounded batches.
  pub async fn next_chunk_with_host<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    if !self.begun {
      self.begun = true;
      ensure_writable(&self.store)?;
      // `apply_action` reads the transaction xid per row, so no snapshot here.
      for event in self.stmt_event_li() {
        host.before_stmt(event).await?;
      }
      if self.probe_li.is_empty() {
        self.probe_li = compile_probe_li(&self.store, &self.store.full_projection())?;
      }
      let target_row_li = collect_work_mem_async(&mut self.target, ctx, ctx.work_mem).await?;
      let target_row_li = match &self.using_filter {
        Some(pred) => {
          let mut visible = Vec::with_capacity(target_row_li.len());
          for row in target_row_li {
            if let Some(corr) = &mut self.correlated {
              corr.refresh(ctx, &row).await?;
            }
            if eval_pred_row(ctx, pred, &row).await? {
              visible.push(row);
            }
          }
          visible
        }
        None => target_row_li,
      };
      let source_li = collect_work_mem_async(&mut self.source, ctx, ctx.work_mem).await?;
      self.matched_li = vec![false; target_row_li.len()];
      self.touched_li = vec![false; target_row_li.len()];
      self.equi = equi_col(&self.on, self.cfg.target_projection.len());
      if let Some((target_col, _)) = self.equi {
        for (position, row) in target_row_li.iter().enumerate() {
          if let Some(key) = row.get(target_col).and_then(canonical_key) {
            self.index.entry(key).or_default().push(position);
          }
        }
      }
      self.target_row_li = target_row_li;
      self.source_li = Some(source_li);
    }
    let mut out = Vec::new();
    // Phase one: every source row against its indexed target candidates.
    let source_len = self.source_li.as_ref().map_or(0, Vec::len);
    while self.source_cursor < source_len {
      ctx.checkpoint().await?;
      let source_row = {
        let source_li = self
          .source_li
          .as_mut()
          .ok_or(Error::Invalid("merge source is missing"))?;
        let row = take(&mut source_li[self.source_cursor]);
        self.source_cursor = self.source_cursor.saturating_add(1);
        row
      };
      let mut any_match = false;
      let candidate_li: Vec<usize> = match self.equi {
        Some((_, source_col)) => source_row
          .get(source_col)
          .and_then(canonical_key)
          .and_then(|key| self.index.get(&key).cloned())
          .unwrap_or_default(),
        None => (0..self.target_row_li.len()).collect(),
      };
      for target_pos in candidate_li {
        let combined = {
          let target_row = self
            .target_row_li
            .get(target_pos)
            .ok_or(Error::Invalid("merge target index is out of range"))?;
          // A primary-key-less scan appends the handle after the projected
          // columns; expressions bind against the projected width only.
          let target_width = self.cfg.target_projection.len();
          let mut combined = target_row
            .get(..target_width)
            .unwrap_or(target_row.as_slice())
            .to_vec();
          combined.extend(source_row.iter().cloned());
          combined
        };
        if let Some(corr) = &mut self.correlated {
          corr.refresh(ctx, &combined).await?;
        }
        if !eval_pred_row(ctx, &self.on, &combined).await? {
          continue;
        }
        any_match = true;
        if let Some(slot) = self.matched_li.get_mut(target_pos) {
          *slot = true;
        }
        let Some((action, using_filter, check, condition, delete_where)) = self
          .pick_action(MergeMatch::Matched, &combined, ctx)
          .await?
        else {
          continue;
        };
        if matches!(
          action,
          MergeActionSpec::Update { .. } | MergeActionSpec::Delete
        ) {
          if self.touched_li.get(target_pos).copied().unwrap_or(false) {
            return Err(Error::MultipleMergeMatch);
          }
          if let Some(slot) = self.touched_li.get_mut(target_pos) {
            *slot = true;
          }
        }
        let target_row = self
          .target_row_li
          .get(target_pos)
          .ok_or(Error::Invalid("merge target index is out of range"))?
          .clone();
        self
          .apply_action(
            action,
            MergeRow {
              target: Some(&target_row),
              source: Some(&source_row),
              combined: &combined,
              using_filter: using_filter.as_ref(),
              check: check.as_ref(),
              condition: condition.as_ref(),
              delete_where: delete_where.as_ref(),
            },
            &mut out,
            ctx,
            host,
          )
          .await?;
      }
      if !any_match {
        // `WHEN NOT MATCHED` predicates and `INSERT` values bind against the
        // same `target ++ source` layout as every other arm, so an absent
        // target contributes NULLs instead of shifting the source columns.
        let mut padded = vec![OwnedDatum::Null; self.cfg.target_projection.len()];
        padded.extend(source_row.iter().cloned());
        if let Some((action, using_filter, check, condition, delete_where)) = self
          .pick_action(MergeMatch::NotMatchedByTarget, &padded, ctx)
          .await?
        {
          self
            .apply_action(
              action,
              MergeRow {
                target: None,
                source: Some(&source_row),
                combined: &padded,
                using_filter: using_filter.as_ref(),
                check: check.as_ref(),
                condition: condition.as_ref(),
                delete_where: delete_where.as_ref(),
              },
              &mut out,
              ctx,
              host,
            )
            .await?;
        }
      }
      self.returning_row_li.append(&mut out);
      if self.pending_returning_row() >= DEFAULT_CHUNK_ROW_CNT {
        return self.take_returning_batch();
      }
    }
    // Phase two: target rows no source row matched.
    while self.target_cursor < self.target_row_li.len() {
      let target_pos = self.target_cursor;
      self.target_cursor = self.target_cursor.saturating_add(1);
      if self.matched_li.get(target_pos).copied().unwrap_or(true) {
        continue;
      }
      // The row leaves the buffer so the action can borrow it freely.
      let target_row = take(&mut self.target_row_li[target_pos]);
      // `WHEN NOT MATCHED BY SOURCE` predicates bind against the projected
      // target width; the implicit trailing handle slot must not shift them.
      let target_width = self.cfg.target_projection.len();
      let projected = target_row
        .get(..target_width)
        .unwrap_or(target_row.as_slice())
        .to_vec();
      let Some((action, using_filter, check, condition, delete_where)) = self
        .pick_action(MergeMatch::NotMatchedBySource, &projected, ctx)
        .await?
      else {
        continue;
      };
      ctx.checkpoint().await?;
      self
        .apply_action(
          action,
          MergeRow {
            target: Some(&target_row),
            source: None,
            combined: &projected,
            using_filter: using_filter.as_ref(),
            check: check.as_ref(),
            condition: condition.as_ref(),
            delete_where: delete_where.as_ref(),
          },
          &mut out,
          ctx,
          host,
        )
        .await?;
      self.returning_row_li.append(&mut out);
      if self.pending_returning_row() >= DEFAULT_CHUNK_ROW_CNT {
        return self.take_returning_batch();
      }
    }
    if !self.flushed {
      self.flushed = true;
      let event_li = self.stmt_event_li();
      host.after_stmt_li(&event_li).await?;
      return self.take_returning_batch();
    }
    self.done = true;
    self.take_returning_batch()
  }

  /// Rows produced but not yet exposed by a `RETURNING` batch.
  fn pending_returning_row(&self) -> usize {
    self
      .returning_row_li
      .len()
      .saturating_sub(self.returning_cursor)
  }

  /// Moves the next bounded `RETURNING` batch out, or ends the statement.
  fn take_returning_batch(&mut self) -> Result<Option<DataChunk>> {
    match take_row_slice(&mut self.returning_row_li, &mut self.returning_cursor) {
      Some(row_li) => Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?)),
      None => {
        self.done = true;
        Ok(None)
      }
    }
  }

  async fn pick_action<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    matched: MergeMatch,
    row: &[OwnedDatum],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<PickedAction>> {
    if let Some(corr) = &mut self.correlated {
      corr.refresh(ctx, row).await?;
    }
    for when in &self.when_li {
      if when.matched != matched {
        continue;
      }
      if let Some(condition) = &when.condition
        && !eval_pred_row(ctx, condition, row).await?
      {
        continue;
      }
      return Ok(Some((
        when.action.clone(),
        when.using_filter.clone(),
        when.check.clone(),
        when.condition.clone(),
        when.delete_where.clone(),
      )));
    }
    Ok(None)
  }
}

impl<B: KvClient> ExecutorMeta for MergeExec<B> {
  fn name(&self) -> &'static str {
    "Merge"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Extracts one equi-join column pair from `target = source`.
fn equi_col(pred: &Predicate, target_width: usize) -> Option<(usize, usize)> {
  let Predicate::Eq(left, right) = pred else {
    return None;
  };
  let (ScalarExpr::Col(left), ScalarExpr::Col(right)) = (left, right) else {
    return None;
  };
  if *left < target_width && *right >= target_width {
    Some((*left, right.saturating_sub(target_width)))
  } else if *right < target_width && *left >= target_width {
    Some((*right, left.saturating_sub(target_width)))
  } else {
    None
  }
}

fn canonical_key(value: &OwnedDatum) -> Option<Vec<u8>> {
  if value.is_null() {
    return None;
  }
  canonical_encode(value, SqlType::Unknown)
}
