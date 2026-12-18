impl<B: KvClient> TableSampleExec<B> {
  /// Creates the sampling executor over one table store.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    method: SampleMethod,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self::from_part(
      TableSamplePart {
        store_li: vec![store],
        parent_meta: None,
        txn,
        projection,
        out_ty,
        sys_col_li: Vec::new(),
      },
      method,
    )
  }

  /// Builds the executor from the pieces of one compiled table scan.
  pub(crate) fn from_part(part: TableSamplePart<B>, method: SampleMethod) -> Self {
    Self {
      store_li: part.store_li,
      store_idx: 0,
      parent_meta: part.parent_meta,
      txn: part.txn,
      method,
      projection: part.projection,
      out_ty: part.out_ty,
      sys_col_li: part.sys_col_li,
      residual: None,
      seed: 0,
      range_li: Vec::new(),
      range_index: 0,
      page_start: Vec::new(),
      cached_region: false,
      initialized: false,
      store_ready: false,
      proj_cache: HashMap::default(),
    }
  }

  /// Attaches a residual predicate.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Fixes the deterministic sampling seed.
  pub fn with_seed(mut self, seed: u64) -> Self {
    self.seed = seed;
    self
  }

  /// Appends implicit PostgreSQL system columns after the user projection.
  pub fn with_sys_col_li(mut self, sys_col_li: Vec<SystemColumn>) -> Self {
    self.sys_col_li = sys_col_li;
    self
  }

  /// Replaces the scanned stores, used for partitioned relations.
  pub fn with_store_li(mut self, store_li: Vec<TableStore>) -> Self {
    self.store_li = store_li;
    self.store_idx = 0;
    self
  }

  /// Attaches the parent schema of a partitioned relation.
  pub fn with_parent_meta(mut self, parent_meta: TableMeta) -> Self {
    self.parent_meta = Some(parent_meta);
    self
  }

  /// Replaces the region layout with the cached boundaries of one table.
  pub fn with_region_cache(
    mut self,
    cache: &LocalRegionCache,
    codec: &KeyspaceCodec,
  ) -> Result<Self> {
    let Some(store) = self.store_li.first() else {
      return Ok(self);
    };
    let (begin, end) = table_span(store);
    let packed = codec.pack_range(&begin, &end);
    let mut range_li = Vec::new();
    for meta in cache.region_li() {
      // Intersect in the packed keyspace first: a region may start before or
      // end after the table, and stripping such a boundary would widen the
      // scan back to a phantom full-table range.
      let packed_begin = if meta.start_key.is_empty() {
        packed.start.clone()
      } else {
        packed.start.clone().max(meta.start_key.clone())
      };
      let packed_end = if meta.end_key.is_empty() {
        packed.end.clone()
      } else {
        packed.end.clone().min(meta.end_key.clone())
      };
      if packed_begin >= packed_end {
        continue;
      }
      let Ok(raw_start) = codec.strip_key(&packed_begin) else {
        continue;
      };
      let Ok(raw_end) = codec.strip_key(&packed_end) else {
        continue;
      };
      let start = raw_start.to_vec().max(begin.clone());
      let stop = raw_end.to_vec().min(end.clone());
      if start < stop {
        range_li.push((start, stop));
      }
    }
    if range_li.is_empty() {
      range_li.push((begin, end));
    }
    self.range_li = range_li;
    self.cached_region = true;
    Ok(self)
  }

  /// Restarts the sampled ranges from their first page.
  pub fn reset(&mut self) {
    self.initialized = false;
    self.store_idx = 0;
    self.range_index = 0;
    self.store_ready = false;
    self.page_start.clear();
    self.proj_cache.clear();
    if !self.cached_region {
      self.range_li.clear();
    }
  }

  /// Loads the current store's full range when no explicit region layout exists.
  fn prepare_store(&mut self) {
    if self.store_ready {
      return;
    }
    self.store_ready = true;
    if !self.range_li.is_empty() {
      return;
    }
    let Some(store) = self.store_li.get(self.store_idx) else {
      return;
    };
    self.range_li.push(table_span(store));
  }

  fn initialize(&mut self) {
    if self.initialized {
      return;
    }
    self.initialized = true;
    self.prepare_store();
    if let SampleMethod::System(rate) = self.method {
      if self.cached_region {
        self.range_li.retain(|(start, _)| keep(rate, start, self.seed));
      } else {
        // Without region metadata, approximate block sampling per row instead
        // of degenerating into an all-or-nothing whole-table decision.
        self.method = SampleMethod::Bernoulli(rate);
      }
    }
    self.page_start = self
      .range_li
      .first()
      .map_or_else(Vec::new, |(start, _)| start.clone());
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    self.initialize();
    let mut chunk = DataChunk::with_lane_capacity(self.out_ty.clone(), DEFAULT_CHUNK_ROW_CNT);
    let mut row_cnt = 0usize;
    while row_cnt < DEFAULT_CHUNK_ROW_CNT && self.store_idx < self.store_li.len() {
      if !self.store_ready {
        self.prepare_store();
        self.page_start = self
          .range_li
          .first()
          .map_or_else(Vec::new, |(start, _)| start.clone());
      }
      if self.range_index >= self.range_li.len() {
        self.advance_store();
        continue;
      }
      ctx.checkpoint().await?;
      let Some((_, end)) = self.range_li.get(self.range_index).cloned() else {
        break;
      };
      let begin = self.page_start.clone();
      if begin >= end {
        self.advance_range();
        continue;
      }
      let limit = match self.method {
        SampleMethod::Regions => 1,
        _ => u32::try_from(DEFAULT_CHUNK_ROW_CNT).unwrap_or(u32::MAX),
      };
      let store_idx = self.store_idx;
      let outcome = {
        let Self {
          store_li,
          proj_cache,
          txn,
          projection,
          parent_meta,
          sys_col_li,
          residual,
          method,
          seed,
          ..
        } = self;
        if let Some(store) = store_li.get(store_idx) {
          let meta = store.meta();
          let target = (meta.phys_table_id, meta.scope_id);
          let oid = meta.pg_oid;
          let eff_proj = effective_projection::<D>(
            projection,
            parent_meta.as_ref(),
            store,
            proj_cache,
          )?;
          let pair_li = {
            let mut txn = ctx.race(txn.lock()).await?;
            ctx
              .race(txn.scan_scoped(target, (&begin, &end), limit, false))
              .await?
              .map_err(Error::from)?
          };
          let pair_cnt = pair_li.len();
          let mut last_seen = None;
          let mut row_seq = 0u64;
          for (key, raw) in pair_li {
            last_seen = Some(key.clone());
            if let SampleMethod::Bernoulli(rate) = *method
              && !keep(rate, &key, *seed)
            {
              continue;
            }
            let (mut row, xmin) = store
              .decode_projected_with_xmin(&raw, eff_proj.as_ref())
              .map_err(Error::from)?;
            row_seq = row_seq.saturating_add(1);
            append_sys_col(&mut row, sys_col_li, oid, row_seq, xmin);
            if let Some(residual) = residual.as_ref()
              && !eval_row_async(ctx, |ctx| residual.matches_in(&row, ctx)).await?
            {
              continue;
            }
            chunk.push_owned_li(&row)?;
            row_cnt = row_cnt.saturating_add(1);
            if row_cnt >= DEFAULT_CHUNK_ROW_CNT {
              break;
            }
          }
          Some((pair_cnt, last_seen))
        } else {
          None
        }
      };
      let Some((pair_cnt, last_seen)) = outcome else {
        self.advance_store();
        continue;
      };
      if pair_cnt == 0 {
        self.advance_range();
        continue;
      }
      match self.method {
        SampleMethod::Regions => self.advance_range(),
        _ => {
          let mut next = last_seen.unwrap_or_default();
          next.push(0);
          if next <= begin || next >= end {
            self.advance_range();
          } else {
            self.page_start = next;
          }
        }
      }
    }
    if row_cnt == 0 {
      return Ok(None);
    }
    Ok(Some(chunk))
  }

  fn advance_range(&mut self) {
    self.range_index = self.range_index.saturating_add(1);
    self.page_start = self
      .range_li
      .get(self.range_index)
      .map_or_else(Vec::new, |(start, _)| start.clone());
  }

  fn advance_store(&mut self) {
    self.store_idx = self.store_idx.saturating_add(1);
    self.range_index = 0;
    self.store_ready = false;
    self.page_start.clear();
    if !self.cached_region {
      self.range_li.clear();
    }
    self.prepare_store();
    if let Some((start, _)) = self.range_li.first() {
      self.page_start = start.clone();
    }
  }
}

impl<B: KvClient> ExecutorMeta for TableSampleExec<B> {
  fn name(&self) -> &'static str {
    "TableSample"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Alias matching the operator name used by the planner.
pub type TableSampleExecutor<B = TiKvClient> = TableSampleExec<B>;

/// Converts one key range into its inclusive start and exclusive end.
fn key_range_pair(range: &KeyRange) -> (Vec<u8>, Vec<u8>) {
  let begin = match &range.begin {
    KeyBound::Included(key) | KeyBound::Excluded(key) => key.clone(),
    KeyBound::Unbounded => Vec::new(),
  };
  let end = match &range.end {
    KeyBound::Included(key) | KeyBound::Excluded(key) => key.clone(),
    KeyBound::Unbounded => Vec::new(),
  };
  (begin, end)
}

/// Half-open row-key span of one table store.
fn table_span(store: &TableStore) -> (Vec<u8>, Vec<u8>) {
  let begin = store.row_prefix();
  let end = strinc(&begin).unwrap_or_default();
  (begin, end)
}

/// Mixes one 64-bit value with the SplitMix64 finalizer.
fn mix_seed(mut x: u64) -> u64 {
  x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
  x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  x ^ (x >> 31)
}

/// Keeps a row or region with probability `rate` under one seed.
fn keep(rate: f64, key: &[u8], seed: u64) -> bool {
  if rate >= 1.0 {
    return true;
  }
  if rate <= 0.0 {
    return false;
  }
  let hash = mix_seed(ihash::hash64(key) ^ seed);
  (hash as f64 / u64::MAX as f64) < rate
}

/// Virtual system view scan streaming batches from the linked provider.
///
/// The scan itself is provider-agnostic: materialization, session clamping and
/// relation resolution belong to the linked [`SysViewProviderSpi`]. The
/// executor only owns the open handle and pulls one bounded batch at a time.
pub struct SysScanExec {
  out_ty: Vec<SqlType>,
  view_id: u32,
  /// Optional point-lookup key pushed into the provider, such as `attrelid`.
  attrelid: Option<u32>,
  /// Open cursor; dropping it closes the scan even on early termination.
  handle: Option<SysScanHandle>,
}

impl SysScanExec {
  /// Closes the open cursor so the next pull opens a fresh scan.
  pub fn reset(&mut self) {
    self.handle = None;
  }

  /// Opens a scan over one virtual relation.
  pub fn new(view_id: u32, out_ty: Vec<SqlType>) -> Result<Self> {
    Ok(Self {
      out_ty,
      view_id,
      attrelid: None,
      handle: None,
    })
  }

  /// Pushes an optional `attrelid` point lookup into the provider.
  #[must_use]
  pub const fn with_attrelid(mut self, attrelid: u32) -> Self {
    self.attrelid = Some(attrelid);
    self
  }

  /// Opens a scan over a billing view, rejecting other relations.
  pub fn billing<P: SysViewProviderSpi>(view_id: u32, out_ty: Vec<SqlType>) -> Result<Self> {
    if !P::is_billing_view(view_id) {
      return Err(Error::Unsupported("relation is not a billing view"));
    }
    Self::new(view_id, out_ty)
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if self.handle.is_none() {
      let host = ctx
        .sys_host
        .as_ref()
        .ok_or(Error::Invalid("system context is missing"))?;
      let row_li = host.materialize_scan(self.view_id, self.attrelid)?;
      if row_li.is_empty() {
        return Ok(None);
      }
      self.handle = Some(host.scan_reg.open(row_li));
    }
    let Some(handle) = self.handle.as_ref() else {
      return Ok(None);
    };
    let row_li = handle.next_batch(DEFAULT_CHUNK_ROW_CNT);
    if row_li.is_empty() {
      self.handle = None;
      return Ok(None);
    }
    Ok(Some(DataChunk::from_owned_row_li(
      self.out_ty.clone(),
      row_li,
    )?))
  }
}

/// Explicit limit used by callers that never cap the scan.
const UNBOUNDED_SCAN_LIMIT: u32 = u32::MAX;

/// Key-range bounds pair for [`TableScanExec::with_range_li`].
pub type TableRangeLi = Vec<(Option<Vec<u8>>, Option<Vec<u8>>)>;

/// Extracted components of an unbounded plain [`TableScanExec`].
pub type PlainScanPart<B = TiKvClient> = (
  TableStore,
  Rc<Mutex<SqlTxn<B>>>,
  Vec<ColId>,
  Option<Predicate>,
  Vec<SqlType>,
);

/// Transactional table scan backed by `TableStore` and [`SqlTxn`].
///
/// Works identically against both mock clusters and real TiKV, always merges
/// uncommitted [`SqlTxn`] overlay writes, and supports scanning across a list
/// of child partition stores or multiple key ranges in order.
pub struct TableScanExec<B: KvClient = TiKvClient> {
  store_li: Vec<TableStore>,
  store_idx: usize,
  parent_meta: Option<TableMeta>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  projection: Vec<ColId>,
  decode_slot_li: Option<Vec<usize>>,
  filter_slot_li: Vec<usize>,
  out_ty: Vec<SqlType>,
  sys_col_li: Vec<SystemColumn>,
  residual: Option<Predicate>,
  lock: Option<(LockStrength, LockWait)>,
  start: Option<Vec<u8>>,
  stop: Option<Vec<u8>>,
  range_li: TableRangeLi,
  range_idx: usize,
  reverse: bool,
  limit: u32,
  emitted: usize,
  pending: DataChunk,
  page_cursor: Option<Vec<u8>>,
  /// Effective projection of every partition child, keyed by logical table id.
  proj_cache: HashMap<TableId, Rc<[ColId]>>,
  /// Monotonic physical row counter backing `ctid`.
  row_seq: u64,
  done: bool,
}

impl<B: KvClient> TableScanExec<B> {
  /// Releases the scan pieces a `TABLESAMPLE` executor wraps.
  pub(crate) fn into_sample_part(self) -> TableSamplePart<B> {
    TableSamplePart {
      store_li: self.store_li,
      parent_meta: self.parent_meta,
      txn: self.txn,
      projection: self.projection,
      out_ty: self.out_ty,
      sys_col_li: self.sys_col_li,
    }
  }
}
