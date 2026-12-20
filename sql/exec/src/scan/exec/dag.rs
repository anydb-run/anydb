// TiKV coprocessor DAG scan.

/// One half-open logical key range.
type KeyPair = (Vec<u8>, Vec<u8>);

/// SSI predicate epoch source of one DAG scan.
type EpochSource<B> = (Rc<Mutex<SqlTxn<B>>>, i64, Option<anydb_base::ScopeId>);

/// TiKV coprocessor DAG pull.
///
/// One [`CoprStream::next_page`] call fetches at most one page, so the source
/// never materialises the whole table and a `LIMIT` above it stops pulling
/// early. Rows beyond [`DEFAULT_CHUNK_ROW_CNT`] are buffered and emitted batch
/// by batch; once a stream is exhausted the next configured range is opened.
pub struct TiKvDagExec<B: KvClient = TiKvClient> {
  client: Rc<CoprClient<B>>,
  read_mode: ReadMode,
  busy_threshold_ms: u32,
  plan: DagPlan,
  range_li: Vec<KeyPair>,
  range_index: usize,
  cursor: Vec<u8>,
  start_ts: u64,
  out_ty: Vec<SqlType>,
  field_li: Vec<FieldType>,
  /// Declared scale of each `numeric` output column.
  numeric_scale_li: Vec<Option<u16>>,
  epoch: Option<EpochSource<B>>,
  paging_size: u32,
  is_cop_cache: bool,
  active_batch: Option<CoprBatch>,
  batch_cursor: usize,
  stream: Option<CoprStream<B>>,
}

impl<B: KvClient> TiKvDagExec<B> {
  /// Creates a DAG executor over one keyspace range.
  pub fn new(
    backend: B,
    plan: DagPlan,
    begin: Vec<u8>,
    end: Vec<u8>,
    start_ts: u64,
    out_ty: Vec<SqlType>,
  ) -> Self {
    // TiKV only encodes the columns projected by the pushed DAG; trailing
    // implicit system columns in `out_ty` stay unread and are backfilled as
    // `NULL` by `copr_chunk_slice`.
    let wire_col_cnt = plan.out_col_cnt().min(out_ty.len());
    let field_li = out_ty[..wire_col_cnt]
      .iter()
      .map(|ty| storage_field_type(*ty))
      .collect();
    Self {
      client: Rc::new(CoprClient::new(backend)),
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      plan,
      range_li: vec![(begin.clone(), end)],
      range_index: 0,
      cursor: begin,
      start_ts,
      numeric_scale_li: vec![None; out_ty.len()],
      out_ty,
      field_li,
      epoch: None,
      paging_size: 0,
      is_cop_cache: false,
      active_batch: None,
      batch_cursor: 0,
      stream: None,
    }
  }

  /// Wire output field descriptors passed to the coprocessor chunk decoder.
  #[inline]
  pub fn out_field_li(&self) -> &[FieldType] {
    &self.field_li
  }

  /// Supplies the declared scale of every output column.
  pub fn with_numeric_scale_li(mut self, scale_li: Vec<Option<u16>>) -> Self {
    self.numeric_scale_li = scale_li;
    self
  }

  /// Shares a pre-built coprocessor client across queries on this core.
  pub fn with_client(mut self, client: Rc<CoprClient<B>>) -> Self {
    self.client = client;
    self
  }

  /// Sets the TiKV read routing mode forwarded in [`CoprOpt`].
  pub const fn with_read_mode(mut self, mode: ReadMode) -> Self {
    self.read_mode = mode;
    self
  }

  /// Sets the follower-read hedge busy threshold forwarded in [`CoprOpt`].
  pub const fn with_busy_threshold_ms(mut self, ms: u32) -> Self {
    self.busy_threshold_ms = ms;
    self
  }

  /// Sets the page size selected by the splitter; zero disables paging.
  pub const fn with_paging_size(mut self, paging_size: u32) -> Self {
    self.paging_size = paging_size;
    self
  }

  /// Enables the client-side coprocessor cache for this DAG scan.
  pub const fn with_cop_cache(mut self, enabled: bool) -> Self {
    self.is_cop_cache = enabled;
    self
  }

  /// Page size actually sent to TiKV.
  ///
  /// A `TopN`, a `Limit` or a partial aggregate must see the complete input
  /// stream before truncating, so the executor disables paging above them even
  /// when the splitter selected a page size.
  pub fn paging_size(&self) -> u32 {
    if self.plan.disables_paging() || plan_has_partial_agg(&self.plan.root) {
      0
    } else {
      self.paging_size
    }
  }

  /// Streams several adjacent ranges in order.
  pub fn with_range_li(mut self, range_li: Vec<KeyPair>) -> Self {
    if !range_li.is_empty() {
      self.cursor = range_li
        .first()
        .map_or_else(Vec::new, |pair| pair.0.clone());
      self.range_li = range_li;
      self.range_index = 0;
    }
    self
  }

  /// Registers the SSI epoch source used to track each scanned range.
  pub fn with_epoch(
    mut self,
    txn: Rc<Mutex<SqlTxn<B>>>,
    phys_table_id: i64,
    scope_id: Option<anydb_base::ScopeId>,
  ) -> Self {
    self.epoch = Some((txn, phys_table_id, scope_id));
    self
  }

  fn range_start(&self) -> Vec<u8> {
    self
      .range_li
      .get(self.range_index)
      .map_or_else(Vec::new, |pair| pair.0.clone())
  }

  fn range_end(&self) -> Vec<u8> {
    self
      .range_li
      .get(self.range_index)
      .map_or_else(Vec::new, |pair| pair.1.clone())
  }

  fn advance_range(&mut self) {
    self.range_index = self.range_index.saturating_add(1);
    self.cursor = self.range_start();
  }

  async fn track_range<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    begin: &[u8],
    end: &[u8],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some((txn, phys_table_id, scope_id)) = &self.epoch else {
      return Ok(());
    };
    let mut txn = ctx.race(txn.lock()).await?;
    ctx
      .race(txn.track_range_epoch(*phys_table_id, *scope_id, begin, end))
      .await?
      .map_err(Error::from)?;
    Ok(())
  }

  /// Restarts the DAG stream from the first range.
  pub fn reset(&mut self) {
    self.range_index = 0;
    self.cursor = self.range_start();
    self.active_batch = None;
    self.batch_cursor = 0;
    self.stream = None;
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      if let Some(batch) = self.active_batch.as_ref() {
        let total = batch.row_cnt();
        let remaining = total.saturating_sub(self.batch_cursor);
        let take = DEFAULT_CHUNK_ROW_CNT.min(remaining);
        let chunk = copr_chunk_slice(
          batch,
          self.batch_cursor,
          take,
          &self.out_ty,
          &[],
          &self.numeric_scale_li,
        )?;
        self.batch_cursor = self.batch_cursor.saturating_add(take);
        if self.batch_cursor >= total {
          self.active_batch = None;
          self.batch_cursor = 0;
        }
        return Ok(Some(chunk));
      }
      if self.range_index >= self.range_li.len() {
        return Ok(None);
      }
      ctx.checkpoint().await?;
      let budget: TimeoutBudget = ctx.budget;
      if self.stream.is_none() {
        let opt = CoprOpt {
          is_cache_enabled: self.is_cop_cache,
          cache_if_match_version: 0,
          paging_size: u64::from(self.paging_size()),
          read_mode: self.read_mode,
          busy_threshold_ms: self.busy_threshold_ms,
          ..CoprOpt::new().with_work_mem(ctx.work_mem)
        };
        let remaining_li = &self.range_li[self.range_index..];
        let use_multi = remaining_li.len() > 1 && is_sorted_disjoint(remaining_li);
        if use_multi {
          for (begin, end) in remaining_li {
            self.track_range(begin, end, ctx).await?;
          }
          let begin = remaining_li[0].0.clone();
          let end = remaining_li[remaining_li.len() - 1].1.clone();
          let run = CoprRun {
            plan: &self.plan,
            begin: &begin,
            end: &end,
            start_ts: self.start_ts,
            opt,
            out_field_li: self.field_li.clone(),
            budget,
            now: Instant::now(),
          };
          self.stream = Some(self.client.open_stream_ranges(run, remaining_li));
          self.range_index = self.range_li.len().saturating_sub(1);
        } else {
          let begin = self.cursor.clone();
          let end = self.range_end();
          self.track_range(&begin, &end, ctx).await?;
          let run = CoprRun {
            plan: &self.plan,
            begin: &begin,
            end: &end,
            start_ts: self.start_ts,
            opt,
            out_field_li: self.field_li.clone(),
            budget,
            now: Instant::now(),
          };
          self.stream = Some(self.client.open_stream(run));
        }
      }
      let Some(stream) = self.stream.as_mut() else {
        return Ok(None);
      };
      let page = ctx
        .race(stream.next_page(budget, Instant::now()))
        .await?
        .map_err(Error::from)?;
      let Some(batch) = page else {
        self.stream = None;
        self.advance_range();
        continue;
      };
      ctx.usage.record_rpc(batch.usage, Some("external"));
      record_dag_stat(ctx, &batch, self.read_mode, self.paging_size() != 0);
      if batch.row_cnt() == 0 {
        continue;
      }
      self.active_batch = Some(batch);
      self.batch_cursor = 0;
      // A stream only advances its own cursor; do not advance the logical range
      // here or the remaining pages of this range would be skipped.
    }
  }
}

fn is_sorted_disjoint(range_li: &[KeyPair]) -> bool {
  range_li.windows(2).all(|pair| {
    let left_end = &pair[0].1;
    let right_start = &pair[1].0;
    !left_end.is_empty() && left_end.as_slice() <= right_start.as_slice()
  })
}

fn plan_has_partial_agg(node: &anydb_kv::ExecNode) -> bool {
  use anydb_kv::ExecNode;
  match node {
    ExecNode::Aggregation { .. } => true,
    ExecNode::Selection { child, .. }
    | ExecNode::Projection { child, .. }
    | ExecNode::TopN { child, .. }
    | ExecNode::Limit { child, .. } => plan_has_partial_agg(child),
    ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => false,
  }
}

/// Folds one coprocessor page into the shared DAG runtime counters.
fn record_dag_stat<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  ctx: &ExecContext<D, P, B>,
  batch: &CoprBatch,
  read_mode: ReadMode,
  paging_enabled: bool,
) {
  let Some(sink) = &ctx.dag_stat else {
    return;
  };
  let mut stat = sink.borrow_mut();
  stat.region_cnt = stat
    .region_cnt
    .saturating_add(u32::try_from(batch.region_cnt).unwrap_or(u32::MAX));
  stat.request_cnt = stat.request_cnt.saturating_add(1);
  stat.total_ms = stat.total_ms.saturating_add(batch.rtt_us / 1_000);
  if batch.cache_stat.is_zero() {
    // Backends without a client cache (for example the in-process mock) only
    // report the boolean hit flag, so keep the legacy accounting for them.
    if batch.is_cache_hit {
      stat.cache_hit = stat.cache_hit.saturating_add(1);
    } else {
      stat.cache_miss = stat.cache_miss.saturating_add(1);
    }
  } else {
    let cache = batch.cache_stat;
    stat.cache_hit = stat.cache_hit.saturating_add(cache.hit);
    stat.cache_miss = stat.cache_miss.saturating_add(cache.miss);
    stat.cache_evict = stat.cache_evict.saturating_add(cache.evict);
    stat.cache_read_byte = stat.cache_read_byte.saturating_add(cache.read_byte);
    stat.cache_write_byte = stat.cache_write_byte.saturating_add(cache.write_byte);
  }
  stat.processed_version_cnt = stat
    .processed_version_cnt
    .saturating_add(batch.usage.processed_key_cnt);
  stat.key_scanned = stat
    .key_scanned
    .saturating_add(batch.usage.processed_key_cnt);
  stat.byte_read = stat
    .byte_read
    .saturating_add(batch.usage.processed_byte_cnt);
  stat.tikv_cpu_us = stat
    .tikv_cpu_us
    .saturating_add(batch.usage.tikv_cpu_ns / 1_000);
  if read_mode.is_follower() {
    stat.follower_read = stat.follower_read.saturating_add(1);
  } else {
    stat.leader_read = stat.leader_read.saturating_add(1);
  }
  if paging_enabled && batch.paging_size > 0 {
    stat.paging_round = stat.paging_round.saturating_add(1);
    if stat.paging_first_batch_row == 0 {
      stat.paging_first_batch_row = batch.paging_size;
    }
    stat.paging_max_batch_row = stat.paging_max_batch_row.max(batch.paging_size);
  }
}
