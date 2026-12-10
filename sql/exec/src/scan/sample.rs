impl<B: KvClient> TableSampleExec<B> {
  /// Creates the sampling executor.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    method: SampleMethod,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      store: Box::new(store),
      txn,
      method,
      projection,
      out_ty,
      residual: None,
      range_li: Vec::new(),
      range_index: 0,
      page_start: Vec::new(),
      cached_region: false,
      initialized: false,
    }
  }

  /// Attaches a residual predicate.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Replaces the region layout with the cached boundaries of one table.
  pub fn with_region_cache(
    mut self,
    cache: &LocalRegionCache,
    codec: &KeyspaceCodec,
  ) -> Result<Self> {
    let (begin, end) = self.table_span();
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

  fn table_span(&self) -> (Vec<u8>, Vec<u8>) {
    let begin = self.store.row_prefix();
    let end = strinc(&begin).unwrap_or_default();
    (begin, end)
  }

  fn initialize(&mut self) {
    if self.initialized {
      return;
    }
    self.initialized = true;
    if self.range_li.is_empty() {
      let (begin, end) = self.table_span();
      self.range_li.push((begin, end));
    }
    if let SampleMethod::System(rate) = self.method {
      if self.cached_region {
        self.range_li.retain(|(start, _)| keep(rate, start));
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
    let mut row_li = Vec::new();
    while row_li.len() < DEFAULT_CHUNK_ROW_CNT && self.range_index < self.range_li.len() {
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
      let meta = self.store.meta();
      let pair_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(txn.track_epoch(meta.phys_table_id, meta.scope_id))
          .await?
          .map_err(Error::Store)?;
        ctx
          .race(txn.scan(&begin, &end, limit))
          .await?
          .map_err(Error::Store)?
      };
      if pair_li.is_empty() {
        self.advance_range();
        continue;
      }
      let mut last_seen = pair_li.last().map_or_else(Vec::new, |(key, _)| key.clone());
      for (key, raw) in pair_li {
        last_seen = key;
        if let SampleMethod::Bernoulli(rate) = self.method
          && !keep(rate, &last_seen)
        {
          continue;
        }
        let value_li = self
          .store
          .decode(&raw, &self.projection)
          .map_err(Error::Store)?;
        let row = project_row(&value_li, &self.projection);
        if let Some(residual) = &self.residual
          && !residual.matches_in(&row, ctx)?
        {
          continue;
        }
        row_li.push(row);
        if row_li.len() >= DEFAULT_CHUNK_ROW_CNT {
          break;
        }
      }
      match self.method {
        SampleMethod::Regions => self.advance_range(),
        _ => {
          let mut next = last_seen;
          next.push(0);
          if next <= begin || next >= end {
            self.advance_range();
          } else {
            self.page_start = next;
          }
        }
      }
    }
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }

  fn advance_range(&mut self) {
    self.range_index = self.range_index.saturating_add(1);
    self.page_start = self
      .range_li
      .get(self.range_index)
      .map_or_else(Vec::new, |(start, _)| start.clone());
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

/// Keeps a row or region with probability `rate`.
fn keep(rate: f64, key: &[u8]) -> bool {
  if rate >= 1.0 {
    return true;
  }
  if rate <= 0.0 {
    return false;
  }
  let hash = ihash::hash64(key);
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
  scan_id: Option<u32>,
  /// Type-erased close hook, used only when the operator is dropped before
  /// exhausting the scan.
  closer: Option<Rc<dyn ScanCloser>>,
}

/// Cold close hook of one open system scan.
trait ScanCloser {
  fn close_scan(&self, scan_id: u32);
}

impl<P: SysViewHostSpi> ScanCloser for SysEvalHost<P> {
  fn close_scan(&self, scan_id: u32) {
    SysEvalHost::close_scan(self, scan_id);
  }
}

impl Drop for SysScanExec {
  fn drop(&mut self) {
    if let (Some(scan_id), Some(closer)) = (self.scan_id.take(), self.closer.take()) {
      closer.close_scan(scan_id);
    }
  }
}

impl SysScanExec {
  /// Opens a scan over one virtual relation.
  pub fn new<P: SysViewProviderSpi>(view_id: u32, out_ty: Vec<SqlType>) -> Result<Self> {
    Ok(Self {
      out_ty,
      view_id,
      attrelid: None,
      scan_id: None,
      closer: None,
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
    Self::new::<P>(view_id, out_ty)
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    let host = Rc::clone(
      ctx
        .sys_host
        .as_ref()
        .ok_or(Error::Invalid("system context is missing"))?,
    );
    let scan_id = match self.scan_id {
      Some(scan_id) => scan_id,
      None => {
        let scan_id = host.open_scan(self.view_id, self.attrelid)?;
        self.scan_id = Some(scan_id);
        let closer = Rc::clone(&host) as Rc<dyn ScanCloser>;
        self.closer = Some(closer);
        scan_id
      }
    };
    let row_li = host.next_batch(scan_id, DEFAULT_CHUNK_ROW_CNT)?;
    if row_li.is_empty() {
      host.close_scan(scan_id);
      self.scan_id = None;
      self.closer = None;
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

/// Cold-tier reader stub compiled only with the `cold_tier` feature.
#[cfg(feature = "cold_tier")]
pub struct ColdSegmentReader {
  /// Declared output types.
  pub out_ty: Vec<SqlType>,
  /// Materialized cold rows.
  pub row_li: Vec<Vec<OwnedDatum>>,
  cursor: usize,
}

#[cfg(feature = "cold_tier")]
impl ColdSegmentReader {
  /// Wraps materialized cold rows.
  pub fn new(out_ty: Vec<SqlType>, row_li: Vec<Vec<OwnedDatum>>) -> Self {
    Self {
      out_ty,
      row_li,
      cursor: 0,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.cursor >= self.row_li.len() {
      return Ok(None);
    }
    ctx.checkpoint().await?;
    let Some(row_li) = take_row_slice(&mut self.row_li, &mut self.cursor) else {
      return Ok(None);
    };
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

#[cfg(feature = "cold_tier")]
impl ExecutorMeta for ColdSegmentReader {
  fn name(&self) -> &'static str {
    "ColdSegment"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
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
  pending: VecDeque<DataRow>,
  page_cursor: Option<Vec<u8>>,
  /// Effective projection of every partition child, keyed by logical table id.
  proj_cache: HashMap<TableId, Rc<[ColId]>>,
  /// Monotonic physical row counter backing `ctid`.
  row_seq: u64,
  done: bool,
}
