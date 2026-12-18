/// Physical key-order comparison for deduplicating merged row handles.
fn cmp_handle(left: &Handle, right: &Handle) -> Ordering {
  match (left, right) {
    (Handle::Int(a), Handle::Int(b)) => a.cmp(b),
    (Handle::Common(a), Handle::Common(b)) => a.cmp(b),
    _ => left.encode_handle().cmp(&right.encode_handle()),
  }
}

fn handle_mem_bytes(handle: &Handle) -> usize {
  size_of::<Handle>()
    + match handle {
      Handle::Int(_) => 0,
      Handle::Common(raw) => raw.capacity(),
    }
}

fn key_range_bounds(range: &KeyRange) -> (Vec<u8>, Vec<u8>) {
  let start = match &range.begin {
    KeyBound::Included(key) => key.clone(),
    KeyBound::Excluded(key) => strinc(key).unwrap_or_else(|| key.clone()),
    KeyBound::Unbounded => Vec::new(),
  };
  let stop = match &range.end {
    KeyBound::Included(key) => strinc(key).unwrap_or_default(),
    KeyBound::Excluded(key) => key.clone(),
    KeyBound::Unbounded => Vec::new(),
  };
  (start, stop)
}

/// One branch scanned by [`IndexMergeExec`].
enum IndexMergeBranchExec {
  /// Secondary-index key-range scan.
  Secondary {
    spec: Box<IndexSpec>,
    range_li: Vec<KeyPair>,
  },
  /// Primary-key handle-range scan.
  PrimaryKey {
    range_li: Vec<KeyPair>,
  },
}

/// Multi-index `OR` union scan executor.
///
/// Scans each disjunctive index or primary-key branch under the active
/// transaction snapshot and local write overlay, sorts and deduplicates the
/// resulting row handles in physical key order within `work_mem`, and
/// batch-fetches base-table rows via `batch_get_projected_row_li`.
pub struct IndexMergeExec<B: KvClient = TiKvClient> {
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  branch_li: Vec<IndexMergeBranchExec>,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  residual: Option<Predicate>,
  batch_size: usize,
  limit: Option<usize>,
  work_mem: usize,
  emitted: usize,
  cursor: usize,
  handle_li: Vec<Handle>,
  handles_ready: bool,
}

impl<B: KvClient> IndexMergeExec<B> {
  /// Creates an empty `IndexMerge` executor; add branches with
  /// [`Self::with_branch_index`] and [`Self::with_branch_pk`].
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      store: Box::new(store),
      txn,
      branch_li: Vec::new(),
      projection,
      out_ty,
      residual: None,
      batch_size: 256,
      limit: None,
      work_mem: 64 * 1024 * 1024,
      emitted: 0,
      cursor: 0,
      handle_li: Vec::new(),
      handles_ready: false,
    }
  }

  /// Builds an `IndexMerge` executor from a planned [`anydb_plan::IndexMergePlan`].
  pub fn from_plan(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    merge: &IndexMergePlan,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Result<Self> {
    let mut exec = Self::new(store, txn, projection, out_ty);
    let meta = exec.store.meta().clone();
    for branch in &merge.branch_li {
      match branch.index_id {
        Some(index_id) => {
          let index = meta
            .index_li
            .iter()
            .find(|item| item.index_id == index_id)
            .cloned()
            .ok_or(Error::Invalid("index merge branch references missing index"))?;
          let range_li: Vec<KeyPair> = if branch.range_li.is_empty() {
            vec![key_range_bounds(&exec.store.index_range(&index)?)]
          } else {
            branch.range_li.iter().map(key_range_bounds).collect()
          };
          exec = exec.with_branch_index(index, range_li)?;
        }
        None => {
          let range_li: Vec<KeyPair> = branch.range_li.iter().map(key_range_bounds).collect();
          exec = exec.with_branch_pk(range_li);
        }
      }
    }
    Ok(exec)
  }

  /// Appends a secondary-index branch scanning `range_li` (full index prefix if empty).
  pub fn with_branch_index(
    mut self,
    index: IndexMeta,
    mut range_li: Vec<KeyPair>,
  ) -> Result<Self> {
    let meta = self.store.meta();
    let slot_col_li = self.store.full_projection();
    let pred = index
      .pred_raw
      .as_deref()
      .map(|raw| compile_expr(raw, slot_col_li.clone()))
      .transpose()?;
    let expr = index
      .expr_raw
      .as_deref()
      .map(|raw| compile_expr(raw, slot_col_li))
      .transpose()?;
    let spec = IndexSpec::from_meta(
      meta.org_id,
      meta.phys_table_id,
      meta.scope_id,
      &index,
      pred,
      expr,
    )?
    .with_handle_kind(meta.handle_kind());
    if range_li.is_empty() {
      range_li.push(key_range_bounds(&self.store.index_range(&index)?));
    }
    self
      .branch_li
      .push(IndexMergeBranchExec::Secondary {
        spec: Box::new(spec),
        range_li,
      });
    Ok(self)
  }

  /// Appends a primary-key handle-range branch scanning `range_li`.
  ///
  /// `TableStore::row_span` already prepends `cached_row_prefix` (including any
  /// Mode A scope prefix), so an empty range list maps to `(None, None)`
  /// instead of an explicit `scope_range`.
  pub fn with_branch_pk(mut self, mut range_li: Vec<KeyPair>) -> Self {
    if range_li.is_empty() {
      range_li.push((Vec::new(), Vec::new()));
    }
    self
      .branch_li
      .push(IndexMergeBranchExec::PrimaryKey { range_li });
    self
  }

  /// Attaches a residual predicate evaluated on each fetched base-table row.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Sets the base-table `batch_get` batch size.
  pub const fn with_batch_size(mut self, batch_size: usize) -> Self {
    self.batch_size = batch_size;
    self
  }

  /// Caps total emitted rows; `0` emits nothing.
  pub fn with_limit(mut self, limit: usize) -> Self {
    self.limit = Some(limit);
    self
  }

  /// Sets the memory budget for collecting and deduplicating handles.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  /// Resets the merged handle cursor so re-execution scans branches freshly.
  pub fn reset(&mut self) {
    self.emitted = 0;
    self.cursor = 0;
    self.handle_li.clear();
    self.handles_ready = false;
  }

  fn dedup_and_check_budget(&mut self, budget: usize, used_bytes: &mut usize) -> Result<()> {
    self.handle_li.sort_unstable_by(cmp_handle);
    self.handle_li.dedup();
    *used_bytes = self.handle_li.iter().map(handle_mem_bytes).sum();
    if *used_bytes > budget {
      return Err(Error::WorkMemExceeded);
    }
    Ok(())
  }

  async fn collect_handles<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.handle_li.clear();
    let budget = self.work_mem.min(ctx.work_mem).max(1);
    let mut used_bytes = 0usize;
    let meta = self.store.meta().clone();

    let branch_cnt = self.branch_li.len();
    for branch_idx in 0..branch_cnt {
      let is_sec = matches!(
        self.branch_li.get(branch_idx),
        Some(IndexMergeBranchExec::Secondary { .. })
      );
      if is_sec {
        let range_li = match self.branch_li.get(branch_idx) {
          Some(IndexMergeBranchExec::Secondary { range_li, .. }) => range_li.clone(),
          _ => continue,
        };
        for (orig_start, orig_stop) in range_li {
          let mut cur_start = orig_start;
          let mut page_size = 64usize;
          loop {
            ctx.checkpoint().await?;
            if !orig_stop.is_empty() && cur_start >= orig_stop {
              break;
            }
            let lim = u32::try_from(page_size).unwrap_or(u32::MAX);
            let pair_li = {
              let mut txn = ctx.race(self.txn.lock()).await?;
              ctx
                .race(txn.scan_scoped(
                  (meta.phys_table_id, meta.scope_id),
                  (&cur_start, &orig_stop),
                  lim,
                  false,
                ))
                .await?
                .map_err(Error::from)?
            };
            let Some((last_key, _)) = pair_li.last() else {
              break;
            };
            let last_key = last_key.clone();
            let page_cnt = pair_li.len();
            for (step, (key, value)) in pair_li.into_iter().enumerate() {
              ctx.tick(step)?;
              let decoded = match self.branch_li.get(branch_idx) {
                Some(IndexMergeBranchExec::Secondary { spec, .. }) => {
                  spec.decode(&IndexEntry { key, value })?
                }
                _ => break,
              };
              used_bytes = used_bytes.saturating_add(handle_mem_bytes(&decoded.handle));
              self.handle_li.push(decoded.handle);
              if used_bytes > budget {
                self.dedup_and_check_budget(budget, &mut used_bytes)?;
              }
            }
            if page_cnt < page_size {
              break;
            }
            let mut next = last_key;
            next.push(0);
            if next <= cur_start || (!orig_stop.is_empty() && next >= orig_stop) {
              break;
            }
            cur_start = next;
            page_size = (page_size.saturating_mul(2)).min(1024);
          }
        }
      } else {
        let range_li = match self.branch_li.get(branch_idx) {
          Some(IndexMergeBranchExec::PrimaryKey { range_li }) => range_li.clone(),
          _ => continue,
        };
        for (orig_start, orig_stop) in range_li {
          let mut cur_start = orig_start;
          let mut page_size = 64usize;
          loop {
            ctx.checkpoint().await?;
            if !orig_stop.is_empty() && cur_start >= orig_stop {
              break;
            }
            let start_opt = (!cur_start.is_empty()).then_some(cur_start.as_slice());
            let stop_opt = (!orig_stop.is_empty()).then_some(orig_stop.as_slice());
            let lim = u32::try_from(page_size).unwrap_or(u32::MAX);
            let pair_li = {
              let mut txn = ctx.race(self.txn.lock()).await?;
              ctx
                .race(cold_stack(self.store.scan_raw_dir(
                  &mut txn,
                  (start_opt, stop_opt),
                  lim,
                  false,
                )))
                .await?
                .map_err(Error::from)?
            };
            let Some((last_key, _)) = pair_li.last() else {
              break;
            };
            let last_key = last_key.clone();
            let page_cnt = pair_li.len();
            for (step, (raw_key, _)) in pair_li.into_iter().enumerate() {
              ctx.tick(step)?;
              let handle = self
                .store
                .decode_row_handle(&raw_key)
                .map_err(Error::from)?;
              used_bytes = used_bytes.saturating_add(handle_mem_bytes(&handle));
              self.handle_li.push(handle);
              if used_bytes > budget {
                self.dedup_and_check_budget(budget, &mut used_bytes)?;
              }
            }
            if page_cnt < page_size {
              break;
            }
            let mut next = self
              .store
              .decode_row_handle(&last_key)
              .map_err(Error::from)?
              .encode_handle();
            next.push(0);
            if next <= cur_start || (!orig_stop.is_empty() && next >= orig_stop) {
              break;
            }
            cur_start = next;
            page_size = (page_size.saturating_mul(2)).min(1024);
          }
        }
      }
    }

    self.dedup_and_check_budget(budget, &mut used_bytes)?;
    self.cursor = 0;
    self.handles_ready = true;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if !self.handles_ready {
      self.collect_handles(ctx).await?;
    }
    loop {
      ctx.checkpoint().await?;
      if let Some(limit) = self.limit
        && self.emitted >= limit
      {
        return Ok(None);
      }
      if self.cursor >= self.handle_li.len() {
        return Ok(None);
      }
      let mut take = (self.handle_li.len() - self.cursor).min(self.batch_size.max(1));
      if self.residual.is_none()
        && let Some(limit) = self.limit
      {
        take = take.min(limit.saturating_sub(self.emitted));
      }
      if take == 0 {
        return Ok(None);
      }
      let end = self.cursor + take;
      let batch_handles = &self.handle_li[self.cursor..end];
      self.cursor = end;

      let value_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(
            self
              .store
              .batch_get_projected_row_li(&mut txn, batch_handles, &self.projection),
          )
          .await?
          .map_err(Error::from)?
      };

      let mut chunk = DataChunk::with_lane_capacity(self.out_ty.clone(), value_li.len());
      let mut row_cnt = 0usize;
      for (step, row) in value_li.into_iter().flatten().enumerate() {
        ctx.tick(step)?;
        if let Some(residual) = &self.residual
          && !residual.matches_in(&row, ctx)?
        {
          continue;
        }
        chunk.push_owned_li(&row)?;
        row_cnt = row_cnt.saturating_add(1);
        if let Some(limit) = self.limit
          && self.emitted.saturating_add(row_cnt) >= limit
        {
          break;
        }
      }
      if row_cnt == 0 {
        continue;
      }
      self.emitted = self.emitted.saturating_add(row_cnt);
      return Ok(Some(chunk));
    }
  }
}
