/// One recursive step over the delta produced by the previous iteration.
pub type RecursiveStep = Box<dyn FnMut(&[DataRow]) -> Result<Vec<DataRow>>>;

/// Work-table state shared by both recursive CTE operators.
///
/// The seed is emitted immediately; each iteration dedups the new rows against
/// the whole result and keeps only the fresh rows as the next delta.
struct RecursiveRun {
  union_all: bool,
  key_li: Vec<usize>,
  seen: HashSet<Vec<u8>>,
  output: Vec<DataRow>,
  delta: Vec<DataRow>,
}

impl RecursiveRun {
  fn new(out_col_cnt: usize, union_all: bool) -> Self {
    Self {
      union_all,
      key_li: (0..out_col_cnt).collect(),
      seen: HashSet::default(),
      output: Vec::new(),
      delta: Vec::new(),
    }
  }

  fn seed(&mut self, row_li: Vec<DataRow>) -> Result<()> {
    for row in row_li {
      if self.union_all || self.seen.insert(row_key(&row, &self.key_li)?) {
        self.output.push(row.clone());
        self.delta.push(row);
      }
    }
    Ok(())
  }

  /// Accepts one step result, records fresh rows and returns the new delta.
  fn accept(&mut self, row_li: Vec<DataRow>) -> Result<&[DataRow]> {
    let mut fresh: Vec<DataRow> = Vec::new();
    for row in row_li {
      if self.union_all || self.seen.insert(row_key(&row, &self.key_li)?) {
        fresh.push(row);
      }
    }
    self.output.extend(fresh.iter().cloned());
    self.delta = fresh;
    Ok(&self.delta)
  }

  fn finish(self) -> Vec<DataRow> {
    self.output
  }
}

/// Recursive CTE work-table iteration.
pub struct RecursiveExec {
  out_ty: Vec<SqlType>,
  seed: Box<PhysExec>,
  step: Rc<RefCell<RecursiveStep>>,
  union_all: bool,
  max_depth: u32,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
}

impl RecursiveExec {
  /// Creates the operator.
  pub fn new(
    seed: Box<PhysExec>,
    step: RecursiveStep,
    union_all: bool,
    max_depth: u32,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      seed,
      step: Rc::new(RefCell::new(step)),
      union_all,
      max_depth,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut run = RecursiveRun::new(self.out_ty.len(), self.union_all);
    run.seed(collect_all_async(&mut self.seed, ctx).await?)?;
    let mut depth = 0u32;
    while !run.delta.is_empty() {
      ctx.checkpoint().await?;
      if depth >= self.max_depth {
        return Err(Error::Invalid("recursive CTE exceeded its depth guard"));
      }
      let next = {
        let mut step = self.step.borrow_mut();
        step(&run.delta)?
      };
      run.accept(next)?;
      depth = depth.saturating_add(1);
    }
    self.output_li = run.finish();
    self.initialized = true;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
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
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for RecursiveExec {
  fn name(&self) -> &'static str {
    "Recursive"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Source of one primary-key column value fed into [`PkLookupJoinExec`].
#[derive(Debug, Clone)]
pub enum PkKeySource {
  /// Read the key value from slot `usize` of the outer row.
  OuterCol(usize),
  /// Fixed constant or bound parameter value.
  Const(OwnedDatum),
}

/// Batched primary-key lookup join (`batch_get` in 256-row batches) over an inner [`TableStore`].
pub struct PkLookupJoinExec {
  outer: Box<PhysExec>,
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  projection: Vec<ColId>,
  pk_source_li: Vec<PkKeySource>,
  inner_scan_residual: Option<Predicate>,
  inner_right_residual: Option<Predicate>,
  join_residual: Option<Predicate>,
  swap_output: bool,
  out_ty: Vec<SqlType>,
  batch_size: usize,
  outer_buf: VecDeque<DataRow>,
  outer_done: bool,
}

/// Static configuration for constructing [`PkLookupJoinExec`].
pub struct PkLookupJoinCfg {
  /// Projected columns of the inner table.
  pub projection: Vec<ColId>,
  /// Primary-key component sources ordered identically to `pk_col_li(store.meta())`.
  pub pk_source_li: Vec<PkKeySource>,
  /// Original scan-level residual predicate on inner rows.
  pub inner_scan_residual: Option<Predicate>,
  /// Pushed-down single-side predicate on inner rows.
  pub inner_right_residual: Option<Predicate>,
  /// Join predicate evaluated against assembled `(left || right)` rows.
  pub join_residual: Option<Predicate>,
  /// When `true`, inner columns precede outer columns in output rows (`left` was inner).
  pub swap_output: bool,
  /// Combined output column types.
  pub out_ty: Vec<SqlType>,
}

impl PkLookupJoinExec {
  /// Creates a batched PK lookup join operator with the default 256-row batch size.
  pub fn new(
    outer: Box<PhysExec>,
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    cfg: PkLookupJoinCfg,
  ) -> Self {
    Self {
      outer,
      store: Box::new(store),
      txn,
      projection: cfg.projection,
      pk_source_li: cfg.pk_source_li,
      inner_scan_residual: cfg.inner_scan_residual,
      inner_right_residual: cfg.inner_right_residual,
      join_residual: cfg.join_residual,
      swap_output: cfg.swap_output,
      out_ty: cfg.out_ty,
      batch_size: 256,
      outer_buf: VecDeque::new(),
      outer_done: false,
    }
  }

  async fn fill_outer_batch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Vec<DataRow>> {
    let target = self.batch_size.max(1);
    while self.outer_buf.len() < target && !self.outer_done {
      match next_boxed(&mut self.outer, ctx).await? {
        Some(chunk) => self.outer_buf.extend(chunk.into_row_li()),
        None => self.outer_done = true,
      }
    }
    let take_cnt = self.outer_buf.len().min(target);
    Ok(self.outer_buf.drain(..take_cnt).collect())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      let outer_batch = self.fill_outer_batch(ctx).await?;
      if outer_batch.is_empty() {
        return Ok(None);
      }
      let meta = self.store.meta();
      let phys_table_id = meta.phys_table_id;
      let scope_id = meta.scope_id;
      let mut unique_handle_li: Vec<Handle> = Vec::with_capacity(outer_batch.len());
      let mut row_slot_li: Vec<Option<usize>> = Vec::with_capacity(outer_batch.len());
      {
        let mut handle_map: HashMap<Vec<u8>, usize> = HashMap::with_capacity(outer_batch.len());
        let mut key_val_li: SmallVec<[&OwnedDatum; 8]> =
          SmallVec::with_capacity(self.pk_source_li.len());
        for outer_row in &outer_batch {
          key_val_li.clear();
          let mut valid = true;
          for src in &self.pk_source_li {
            let val = match src {
              PkKeySource::OuterCol(col) => match outer_row.get(*col) {
                Some(v) => v,
                None => {
                  valid = false;
                  break;
                }
              },
              PkKeySource::Const(v) => v,
            };
            if val.is_null() {
              valid = false;
              break;
            }
            key_val_li.push(val);
          }
          let handle_idx =
            if valid && let Some(handle) = encode_pk_handle_ordered(meta, &key_val_li) {
              let enc = handle.encode_handle();
              if let Some(&idx) = handle_map.get(&enc) {
                Some(idx)
              } else {
                let idx = unique_handle_li.len();
                unique_handle_li.push(handle);
                handle_map.insert(enc, idx);
                Some(idx)
              }
            } else {
              None
            };
          row_slot_li.push(handle_idx);
        }
      }
      if unique_handle_li.is_empty() {
        continue;
      }
      let fetched_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        if txn.isolation().is_serializable() {
          ctx
            .race(txn.track_epoch(phys_table_id, scope_id))
            .await?
            .map_err(Error::Store)?;
        }
        ctx
          .race(
            self
              .store
              .batch_get_projected_row_li(&mut txn, &unique_handle_li, &self.projection),
          )
          .await?
          .map_err(Error::Store)?
      };
      let mut resolved_li: Vec<Option<DataRow>> = Vec::with_capacity(fetched_li.len());
      for row_opt in fetched_li {
        let Some(inner_row) = row_opt else {
          resolved_li.push(None);
          continue;
        };
        if let Some(pred) = &self.inner_scan_residual
          && !pred.matches_in(&inner_row, ctx)?
        {
          resolved_li.push(None);
          continue;
        }
        if let Some(pred) = &self.inner_right_residual
          && !pred.matches_in(&inner_row, ctx)?
        {
          resolved_li.push(None);
          continue;
        }
        resolved_li.push(Some(inner_row));
      }
      let mut out_row_li = Vec::with_capacity(outer_batch.len());
      for (outer_row, slot_opt) in outer_batch.into_iter().zip(row_slot_li) {
        let Some(slot_idx) = slot_opt else {
          continue;
        };
        let Some(inner_row) = resolved_li.get(slot_idx).and_then(Option::as_ref) else {
          continue;
        };
        let mut combined = Vec::with_capacity(outer_row.len() + inner_row.len());
        if self.swap_output {
          combined.extend(inner_row.iter().cloned());
          combined.extend(outer_row);
        } else {
          combined.extend(outer_row);
          combined.extend(inner_row.iter().cloned());
        }
        if let Some(pred) = &self.join_residual
          && !pred.matches_in(&combined, ctx)?
        {
          continue;
        }
        out_row_li.push(combined);
      }
      if !out_row_li.is_empty() {
        return Ok(Some(DataChunk::from_row_li(
          self.out_ty.clone(),
          out_row_li,
        )?));
      }
    }
  }
}

impl ExecutorMeta for PkLookupJoinExec {
  fn name(&self) -> &'static str {
    "PkLookupJoin"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

impl ExecutorMeta for Box<PkLookupJoinExec> {
  fn name(&self) -> &'static str {
    (**self).name()
  }
  fn out_ty(&self) -> &[SqlType] {
    (**self).out_ty()
  }
}
