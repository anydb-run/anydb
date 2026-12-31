/// Streaming index side of a two-stage lookup.
struct IndexSide {
  spec: IndexSpec,
  meta: anydb_catalog::IndexMeta,
  start: Vec<u8>,
  stop: Vec<u8>,
  /// Range the side was built with; pagination walks `start` forward, so a
  /// re-execution restores it from here.
  origin_start: Vec<u8>,
  origin_stop: Vec<u8>,
  reverse: bool,
  dedupe: bool,
  /// Exact set of integer handles already emitted by this index side.
  seen_int: HashSet<i64>,
  /// Exact set of common handles already emitted by this index side.
  seen_common: HashSet<Box<[u8]>>,
  /// Tracked byte footprint of seen handles enforced against `work_mem`.
  seen_bytes: usize,
  page_size: usize,
  max_page_size: usize,
  done: bool,
}

impl IndexSide {
  /// Records `handle` into the seen set for non-unique index deduplication
  /// without allocating on duplicate hits or probing twice on inserts.
  fn record_seen_ref(&mut self, handle: HandleRef<'_>, budget: usize) -> Result<bool> {
    if !self.dedupe {
      return Ok(true);
    }
    let bytes = match handle {
      HandleRef::Int(val) => {
        if !self.seen_int.insert(val) {
          return Ok(false);
        }
        size_of::<i64>()
      }
      HandleRef::Common(raw) => {
        let mut inserted = false;
        let stored = self.seen_common.get_or_insert_with(raw, |slice| {
          inserted = true;
          Box::from(slice)
        });
        if !inserted {
          return Ok(false);
        }
        size_of::<Box<[u8]>>().saturating_add(stored.len())
      }
    };
    self.seen_bytes = self.seen_bytes.saturating_add(bytes);
    if self.seen_bytes > budget {
      return Err(Error::WorkMemExceeded);
    }
    Ok(true)
  }

  /// Whether the current half-open scan range is empty.
  fn range_is_empty(&self) -> bool {
    !self.stop.is_empty() && self.start >= self.stop
  }

  /// Advances the local KV scan cursor after a page ending at `last_key`.
  fn advance_page(&mut self, last_key: Vec<u8>) {
    if self.reverse {
      if last_key <= self.start || (!self.stop.is_empty() && last_key >= self.stop) {
        self.done = true;
      } else {
        self.stop = last_key;
      }
    } else {
      let mut next = last_key;
      next.push(0);
      if next <= self.start || (!self.stop.is_empty() && next >= self.stop) {
        self.done = true;
      } else {
        self.start = next;
      }
    }
    self.page_size = (self.page_size.saturating_mul(2)).min(self.max_page_size);
  }
}

/// Two-stage index lookup: sorted handles feed a bounded `batch_get`.
///
/// The index side can either receive an already materialized handle list or
/// stream key-only index pages itself. Streamed pages ramp their size and keep
/// an exact seen-handle set for non-unique indexes, yielding one bounded table
/// batch per pull so a large index never materializes every handle before the
/// first row appears.
pub struct IndexLookUpExec<B: KvStore> {
  store: Box<TableStore>,
  txn: SqlTxnHandle<B>,
  handle_li: Vec<Handle>,
  projection: Vec<ColId>,
  out_ty: SharedColTy,
  residual: Option<Predicate>,
  batch_size: usize,
  limit: Option<u32>,
  work_mem: usize,
  emitted: usize,
  cursor: usize,
  index: Option<Box<IndexSide>>,
  pending: Vec<Handle>,
  covering: Option<Box<CoveringExecState>>,
}

impl<B: KvStore> IndexLookUpExec<B> {
  /// Creates the two-stage executor over a materialized handle list.
  pub fn new(
    store: TableStore,
    txn: SqlTxnHandle<B>,
    handle_li: Vec<Handle>,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      store: Box::new(store),
      txn,
      handle_li,
      projection,
      out_ty: SharedColTy::from_vec(out_ty),
      residual: None,
      batch_size: 256,
      limit: None,
      work_mem: 64 * 1024 * 1024,
      emitted: 0,
      cursor: 0,
      index: None,
      pending: Vec::new(),
      covering: None,
    }
  }

  /// Creates the two-stage executor driven by a streaming index scan.
  pub fn from_index(
    store: TableStore,
    txn: SqlTxnHandle<B>,
    index: IndexMeta,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Result<Self> {
    let meta = store.meta();
    let (pred, expr) = match (index.pred_raw.as_deref(), index.expr_raw.as_deref()) {
      (None, None) => (None, None),
      (Some(raw), None) => (
        Some(compile_expr_slice(raw, &store.full_projection())?),
        None,
      ),
      (None, Some(raw)) => (
        None,
        Some(compile_expr_slice(raw, &store.full_projection())?),
      ),
      (Some(pred_raw), Some(expr_raw)) => {
        let slot_col_li = store.full_projection();
        (
          Some(compile_expr_slice(pred_raw, &slot_col_li)?),
          Some(compile_expr_slice(expr_raw, &slot_col_li)?),
        )
      }
    };
    let spec = IndexSpec::from_meta(meta.org_id, meta.phys_table_id, &index, pred, expr)?
      .with_handle_kind(store.handle_layout().handle_kind());
    let (start, stop) = key_range_pair(&store.index_range(&index)?);
    let dedupe = !index.unique;
    let side = IndexSide {
      spec,
      meta: index,
      origin_start: start.clone(),
      origin_stop: stop.clone(),
      start,
      stop,
      reverse: false,
      dedupe,
      seen_int: HashSet::default(),
      seen_common: HashSet::default(),
      seen_bytes: 0,
      page_size: 64,
      max_page_size: 1024,
      done: false,
    };
    Ok(Self {
      store: Box::new(store),
      txn,
      handle_li: Vec::new(),
      projection,
      out_ty: SharedColTy::from_vec(out_ty),
      residual: None,
      batch_size: 256,
      limit: None,
      work_mem: 64 * 1024 * 1024,
      emitted: 0,
      cursor: 0,
      index: Some(Box::new(side)),
      pending: Vec::new(),
      covering: None,
    })
  }

  /// Restricts the streaming index scan to `[start, stop)` within its prefix.
  pub fn with_range(mut self, start: Vec<u8>, stop: Vec<u8>) -> Self {
    if let Some(index) = &mut self.index {
      if start > index.start {
        index.start = start;
      }
      if !stop.is_empty() && (index.stop.is_empty() || stop < index.stop) {
        index.stop = stop;
      }
      if index.range_is_empty() {
        index.done = true;
        // Collapse to a degenerate range so overlay scans never see reversed bounds.
        index.start.clone_from(&index.stop);
      }
      // The narrowed range is the scan the caller asked for, so a later
      // reset re-streams it instead of the pre-narrowing prefix.
      index.origin_start.clone_from(&index.start);
      index.origin_stop.clone_from(&index.stop);
    }
    self
  }

  /// Scans the secondary index in descending key order when `reverse` is true.
  pub fn with_reverse(mut self, reverse: bool) -> Self {
    if let Some(index) = &mut self.index {
      index.reverse = reverse;
    }
    self
  }

  /// Caps total emitted rows for pushed `LIMIT` queries; zero emits nothing.
  pub fn with_limit(mut self, limit: u32) -> Self {
    self.limit = Some(limit);
    self
  }

  /// Attaches a residual predicate.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Sets the lookup batch size.
  pub const fn with_batch_size(mut self, batch_size: usize) -> Self {
    self.batch_size = batch_size;
    self
  }

  /// Sets the memory budget for non-unique index handle deduplication.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  /// Sets the initial and maximum index page sizes.
  pub fn with_index_page(mut self, page_size: usize, max_page_size: usize) -> Self {
    if let Some(index) = &mut self.index {
      index.page_size = page_size.max(1);
      index.max_page_size = max_page_size.max(index.page_size);
    }
    self
  }

  /// Restarts the handle cursor and the streaming index side.
  pub fn reset(&mut self) {
    self.emitted = 0;
    self.cursor = 0;
    self.pending.clear();
    if let Some(index) = &mut self.index {
      index.start.clone_from(&index.origin_start);
      index.stop.clone_from(&index.origin_stop);
      index.done = index.range_is_empty();
      index.seen_int.clear();
      index.seen_common.clear();
      index.seen_bytes = 0;
    }
    if let Some(cov) = &mut self.covering {
      cov.reset();
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.covering.is_some() {
      return self.next_covering_chunk(ctx).await;
    }
    loop {
      ctx.checkpoint().await?;
      if let Some(limit) = self.limit
        && self.emitted >= limit as usize
      {
        return Ok(None);
      }
      self.fill_pending(ctx).await?;
      let src = if self.index.is_none() {
        &self.handle_li
      } else {
        &self.pending
      };
      if self.cursor >= src.len() {
        return Ok(None);
      }
      let mut take = (src.len() - self.cursor).min(self.batch_size.max(1));
      if self.residual.is_none()
        && let Some(limit) = self.limit
      {
        take = take.min((limit as usize).saturating_sub(self.emitted));
      }
      let end = self.cursor + take;
      let value_li = {
        ctx.checkpoint().await?;
        let mut txn = self.txn.lease().map_err(Error::from)?;
        ctx.record_scan_request();
        ctx
          .race(self.store.batch_get_projected_row_li(
            &mut txn,
            &src[self.cursor..end],
            &self.projection,
          ))
          .await?
          .map_err(Error::from)?
      };
      self.cursor = end;
      let value_len = value_li.len();
      let mut chunk: Option<DataChunk> = None;
      let mut row_cnt = 0usize;
      for (idx, row) in value_li.into_iter().enumerate() {
        let Some(row) = row else {
          continue;
        };
        if let Some(residual) = &self.residual
          && !residual.matches_in(&row, ctx)?
        {
          continue;
        }
        let target = chunk.get_or_insert_with(|| {
          DataChunk::with_lane_capacity_shared(&self.out_ty, value_len - idx)
        });
        target.push_owned_li(&row)?;
        row_cnt = row_cnt.saturating_add(1);
        if let Some(limit) = self.limit
          && self.emitted.saturating_add(row_cnt) >= limit as usize
        {
          break;
        }
      }
      let Some(chunk) = chunk else {
        continue;
      };
      self.emitted = self.emitted.saturating_add(row_cnt);
      return Ok(Some(chunk));
    }
  }

  /// Refills the pending handle buffer from the streaming index side.
  ///
  /// Preloaded handle lists are sliced directly in `next_chunk` via `cursor`.
  async fn fill_pending<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if self.index.is_none() || self.cursor < self.pending.len() {
      return Ok(());
    }
    self.pending.clear();
    self.cursor = 0;
    let budget = self.work_mem.min(ctx.work_mem).max(1);
    let Some(index) = &mut self.index else {
      return Ok(());
    };
    while self.pending.is_empty() && !index.done {
      ctx.checkpoint().await?;
      if index.range_is_empty() {
        index.done = true;
        break;
      }
      let page_size = if self.residual.is_none()
        && let Some(limit) = self.limit
      {
        index
          .page_size
          .min((limit as usize).saturating_sub(self.emitted).max(1))
      } else {
        index.page_size
      };
      let meta = self.store.meta();
      let pair_li = {
        ctx.checkpoint().await?;
        let mut txn = self.txn.lease().map_err(Error::from)?;
        let lim = u32::try_from(page_size).map_err(|_| Error::ChunkOverflow)?;
        ctx.record_scan_request();
        ctx
          .race(txn.scan_scoped(
            meta.phys_table_id,
            (&index.start, &index.stop),
            lim,
            index.reverse,
          ))
          .await?
          .map_err(Error::from)?
      };
      if pair_li.is_empty() {
        index.done = true;
        break;
      }
      let last_idx = pair_li.len() - 1;
      let mut last_key = None;
      for (idx, (key, value)) in pair_li.into_iter().enumerate() {
        let handle = index.spec.decode_handle_ref(&key, &value)?;
        if !index.dedupe || index.record_seen_ref(handle, budget)? {
          self.pending.push(handle.to_owned_handle());
        }
        if idx == last_idx {
          last_key = Some(key);
        }
      }
      if let Some(last_key) = last_key {
        index.advance_page(last_key);
      }
    }
    Ok(())
  }
}

include!("covering.rs");
