use crate::eval::SysScanLease;

impl<B: KvStore> TableSampleExec<B> {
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
        range_li: Vec::new(),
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
      inject_range_li: part.range_li,
      range_index: 0,
      page_start: Vec::new(),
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

  /// Injects the physical key ranges the sample is taken from.
  ///
  /// Every range is an inclusive start and exclusive end key of the sampled
  /// store, expressed in the table key domain returned by
  /// `TableStore::row_span`. Empty bounds fall back to the store span, and a
  /// range that escapes it is rejected instead of being clamped. An empty list
  /// keeps the single range covering the whole store. Explicit ranges need a
  /// single store, so a partitioned relation reports an error rather than
  /// guessing which child a range belongs to.
  pub fn with_range_li(mut self, range_li: Vec<KeyPair>) -> Self {
    self.inject_range_li = range_li;
    self.range_li.clear();
    self.range_index = 0;
    self.store_ready = false;
    self
  }

  /// Restarts the sampled ranges from their first page.
  pub fn reset(&mut self) {
    self.initialized = false;
    self.store_idx = 0;
    self.range_index = 0;
    self.store_ready = false;
    self.page_start.clear();
    self.proj_cache.clear();
    self.range_li.clear();
  }

  /// Builds the physical key ranges of the current store.
  ///
  /// Injected ranges keep their order and are bounded by the store span; when
  /// nothing was injected the whole store is one range, which is the single
  /// segment contract of the storage layer rather than a fabricated
  /// multi-range split.
  fn prepare_store(&mut self) -> Result<()> {
    if self.store_ready {
      return Ok(());
    }
    self.store_ready = true;
    self.range_li.clear();
    let Some(store) = self.store_li.get(self.store_idx) else {
      return Ok(());
    };
    let span = table_span(store);
    if self.inject_range_li.is_empty() {
      self.range_li.push(span);
      return Ok(());
    }
    for (start, end) in &self.inject_range_li {
      let start = if start.is_empty() {
        span.0.clone()
      } else {
        start.clone()
      };
      let end = if end.is_empty() {
        span.1.clone()
      } else {
        end.clone()
      };
      let escapes = start < span.0
        || (!end.is_empty() && start >= end)
        || (!span.1.is_empty() && (start > span.1 || end > span.1));
      if escapes {
        return Err(Error::Invalid(
          "TABLESAMPLE key range escapes the table store",
        ));
      }
      self.range_li.push((start, end));
    }
    Ok(())
  }

  fn initialize(&mut self) -> Result<()> {
    if self.initialized {
      return Ok(());
    }
    self.initialized = true;
    if !self.inject_range_li.is_empty() && self.store_li.len() > 1 {
      return Err(Error::Unsupported(
        "TABLESAMPLE explicit key ranges require a single table store",
      ));
    }
    self.prepare_store()?;
    self.page_start = self
      .range_li
      .first()
      .map_or_else(Vec::new, |(start, _)| start.clone());
    Ok(())
  }

  /// Decides whether one physical range takes part in the sample.
  ///
  /// `System` hashes the range start under the seed and skips a rejected
  /// range without issuing any storage scan, so the request count follows the
  /// sampling rate. `Bernoulli` and `Ranges` always visit their ranges.
  fn range_selected(&self, range_start: &[u8]) -> bool {
    match self.method {
      SampleMethod::System(rate) => keep(rate, range_start, self.seed),
      SampleMethod::Bernoulli(_) | SampleMethod::Ranges => true,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    self.initialize()?;
    let mut chunk = DataChunk::with_lane_capacity(self.out_ty.clone(), DEFAULT_CHUNK_ROW_CNT);
    let mut row_cnt = 0usize;
    while row_cnt < DEFAULT_CHUNK_ROW_CNT && self.store_idx < self.store_li.len() {
      if !self.store_ready {
        self.prepare_store()?;
        self.page_start = self
          .range_li
          .first()
          .map_or_else(Vec::new, |(start, _)| start.clone());
      }
      if self.range_index >= self.range_li.len() {
        self.advance_store()?;
        continue;
      }
      ctx.checkpoint().await?;
      let Some((range_start, end)) = self.range_li.get(self.range_index).cloned() else {
        break;
      };
      if !self.range_selected(&range_start) {
        self.advance_range();
        continue;
      }
      let begin = self.page_start.clone();
      if !end.is_empty() && begin >= end {
        self.advance_range();
        continue;
      }
      let page_max = match self.method {
        SampleMethod::Ranges => 1,
        SampleMethod::Bernoulli(_) | SampleMethod::System(_) => DEFAULT_CHUNK_ROW_CNT,
      };
      let limit = u32::try_from(page_max).unwrap_or(u32::MAX);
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
          let target = meta.phys_table_id;
          let oid = meta.pg_oid;
          let eff_proj =
            effective_projection::<D>(projection, parent_meta.as_ref(), store, proj_cache)?;
          let (keyspace_id, pair_li) = {
            let mut txn = ctx.race(txn.lock()).await?;
            let keyspace_id = txn.keyspace_id();
            ctx.record_scan_request();
            let pair_li = ctx
              .race(txn.scan_scoped(target, (&begin, &end), limit, false))
              .await?
              .map_err(Error::from)?;
            (keyspace_id, pair_li)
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
              .decode_projected_with_xmin(
                &raw,
                eff_proj.as_ref(),
                anydb_tuple::RowKeyAad::new(keyspace_id, &key),
              )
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
        self.advance_store()?;
        continue;
      };
      if pair_cnt == 0 {
        self.advance_range();
        continue;
      }
      // A short page means the range holds nothing more, so the next pull must
      // not issue another scan for the same range.
      if pair_cnt < page_max {
        self.advance_range();
        continue;
      }
      match self.method {
        SampleMethod::Ranges => self.advance_range(),
        SampleMethod::Bernoulli(_) | SampleMethod::System(_) => {
          let mut next = last_seen.unwrap_or_default();
          next.push(0);
          if next <= begin || (!end.is_empty() && next >= end) {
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

  fn advance_store(&mut self) -> Result<()> {
    self.store_idx = self.store_idx.saturating_add(1);
    self.range_index = 0;
    self.store_ready = false;
    self.page_start.clear();
    self.range_li.clear();
    self.prepare_store()?;
    if let Some((start, _)) = self.range_li.first() {
      self.page_start = start.clone();
    }
    Ok(())
  }
}

impl<B: KvStore> ExecutorMeta for TableSampleExec<B> {
  fn name(&self) -> &'static str {
    "TableSample"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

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
  let end = prefix_end(&begin).unwrap_or_default();
  (begin, end)
}

/// Keeps one row or one whole range with probability `rate` under one seed.
fn keep(rate: f64, key: &[u8], seed: u64) -> bool {
  if rate >= 1.0 {
    return true;
  }
  if rate <= 0.0 {
    return false;
  }
  let hash = splitmix64(ihash::hash64(key) ^ seed);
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
  /// Open streaming cursor; dropping it closes the scan even on early termination.
  handle: Option<SysScanLease>,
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

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if self.handle.is_none() {
      let host = ctx
        .sys_host
        .as_ref()
        .ok_or(Error::Invalid("system context is missing"))?;
      self.handle = Some(host.open_scan(self.view_id, self.attrelid)?);
    }
    let Some(host) = ctx.sys_host.as_ref() else {
      self.handle = None;
      return Err(Error::Invalid("system context is missing"));
    };
    let Some(handle) = self.handle.as_mut() else {
      return Ok(None);
    };
    let row_li = match host.next_scan_chunk(handle, DEFAULT_CHUNK_ROW_CNT)? {
      Some(row_li) if !row_li.is_empty() => row_li,
      Some(_) => {
        self.handle = None;
        return Ok(None);
      }
      None => {
        self.handle = None;
        return Ok(None);
      }
    };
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
pub type PlainScanPart<B> = (
  TableStore,
  Rc<Mutex<SqlTxn<B>>>,
  Vec<ColId>,
  Option<Predicate>,
  Vec<SqlType>,
);

/// Transactional table scan backed by `TableStore` and [`SqlTxn`].
///
/// Merges uncommitted [`SqlTxn`] overlay writes and supports scanning across a
/// list of child partition stores or multiple key ranges in order.
pub struct TableScanExec<B: KvStore> {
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
  runtime_filter_li: Vec<ProbeFilterPred>,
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

impl<B: KvStore> TableScanExec<B> {
  /// Releases the scan pieces a `TABLESAMPLE` executor wraps.
  pub(crate) fn into_sample_part(self) -> TableSamplePart<B> {
    let range_li = match self.store_li.as_slice() {
      [store] => scan_range_li(
        store,
        &self.range_li,
        self.start.as_deref(),
        self.stop.as_deref(),
      ),
      _ => Vec::new(),
    };
    TableSamplePart {
      store_li: self.store_li,
      parent_meta: self.parent_meta,
      txn: self.txn,
      projection: self.projection,
      out_ty: self.out_ty,
      sys_col_li: self.sys_col_li,
      range_li,
    }
  }
}

/// Converts the handle ranges of one plain scan into sampled key ranges.
///
/// The scan binds its ranges to handles while the sampler hashes whole key
/// blocks, so each handle range is widened to its exact row span. A single
/// store without ranges keeps the default whole-store range.
fn scan_range_li(
  store: &TableStore,
  range_li: &TableRangeLi,
  start: Option<&[u8]>,
  stop: Option<&[u8]>,
) -> Vec<KeyPair> {
  if !range_li.is_empty() {
    return range_li
      .iter()
      .map(|(begin, end)| store.row_span(begin.as_deref(), end.as_deref()))
      .collect();
  }
  if start.is_some() || stop.is_some() {
    return vec![store.row_span(start, stop)];
  }
  Vec::new()
}
