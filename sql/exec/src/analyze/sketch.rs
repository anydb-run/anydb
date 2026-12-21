use anydb_base::{MetaUsageCtx, MetaUsageDelta, TimeoutBudget};
use anydb_catalog::{CATALOG_SCAN_PAGE_ROW_MAX, Catalog, scan_range_page};

/// One half-open logical key range.
type KeyPair = (Vec<u8>, Vec<u8>);

/// Metrics label of every statistics request.
pub const REQUEST_SOURCE: &str = "internal_stats";
/// `SYS_STATS` pseudo column holding the table-level summary.
pub const TABLE_STAT_COL: i64 = -1;

const RESP_MAGIC: [u8; 4] = *b"PST0";
const RESP_VERSION: u8 = 3;
/// Number of most-common values retained per column or index.
const MCV_CNT: usize = 8;
/// Default maximum hashset size of one FM-sketch estimator.
///
/// Matches the TiDB/TiKV level-by-level FM-sketch model while bounding memory
/// per tenant and column to ~1,000 retained hashes (~3% standard error).
const FM_SKETCH_SIZE: usize = 1_000;
/// Wire `sketch_size` requested from TiKV; zero disables the sketch upstream.
const FM_SKETCH_WIRE_SIZE: i64 = FM_SKETCH_SIZE as i64;

/// Level-by-level Flajolet-Martin sketch matching the TiDB/TiKV estimator.
///
/// Retains unique 64-bit hashes whose trailing-zero pattern matches `mask`
/// (`(hash & mask) == 0`). Whenever the retained set exceeds `max_size`,
/// `mask` advances to `mask * 2 + 1` and hashes failing the new mask are
/// pruned, so `(mask + 1) * hashset.len()` estimates the distinct count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FmSketch {
  /// Binary mask tracking the current trailing-zero level (`2^r - 1`).
  pub mask: u64,
  /// Unique retained hashes matching `(hash & mask) == 0`.
  pub hashset: HashSet<u64>,
  /// Maximum retained hash count before advancing `mask`.
  pub max_size: usize,
}

impl FmSketch {
  /// Creates an empty sketch capped at `max_size` retained hashes.
  pub fn new(max_size: usize) -> Self {
    let max_size = max_size.max(1);
    Self {
      mask: 0,
      hashset: HashSet::with_capacity(max_size.min(FM_SKETCH_SIZE)),
      max_size,
    }
  }

  /// Inserts one 64-bit hash value, advancing `mask` when exceeding `max_size`.
  fn insert_hash(&mut self, hash: u64) {
    if (hash & self.mask) != 0 {
      return;
    }
    if self.hashset.contains(&hash) {
      return;
    }
    self.hashset.insert(hash);
    if self.hashset.len() > self.max_size {
      self.mask = self.mask.saturating_mul(2).saturating_add(1);
      self.filter_hashes();
    }
  }

  /// Drops retained hashes that no longer satisfy the current `mask`.
  fn filter_hashes(&mut self) {
    let mask = self.mask;
    self.hashset.retain(|&hash| (hash & mask) == 0);
  }

  /// Adds one canonical key.
  pub fn add(&mut self, key: &[u8]) {
    let mut hasher = IHasher::new();
    hasher.write(key);
    self.insert_hash(hasher.finish());
  }

  /// Builds the local sketch from a TiKV `FmSketch` protobuf payload.
  ///
  /// Retains hashes matching `(hash & mask) == 0` and advances `mask` if the
  /// incoming set exceeds [`FM_SKETCH_SIZE`].
  pub fn from_proto(mask: u64, hashset_li: &[u64]) -> Self {
    let mut sketch = Self {
      mask,
      hashset: HashSet::with_capacity(hashset_li.len().min(FM_SKETCH_SIZE)),
      max_size: FM_SKETCH_SIZE,
    };
    for &hash in hashset_li {
      sketch.insert_hash(hash);
    }
    sketch
  }

  /// Estimated distinct value count.
  pub fn ndv(&self) -> u64 {
    self
      .mask
      .saturating_add(1)
      .saturating_mul(self.hashset.len() as u64)
  }

  /// Merges another sketch by adopting the larger `mask` and inserting hashes.
  pub fn merge(&mut self, other: Self) {
    if self.mask < other.mask {
      self.mask = other.mask;
      self.filter_hashes();
    }
    for hash in other.hashset {
      self.insert_hash(hash);
    }
  }
}

/// Statistics of one analyzed column.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzeColumnResp {
  /// Analyzed column identifier.
  pub column_id: i64,
  /// Rows that carried the column.
  pub row_cnt: u64,
  /// Rows whose value was `NULL`.
  pub null_cnt: u64,
  /// Exact distinct value count of the sample.
  pub ndv: u64,
  /// Equi-height histogram over the numeric projection of the sample.
  pub histogram: Option<Histogram>,
  /// FM-sketch NDV estimator.
  pub sketch: Option<FmSketch>,
  /// Most common values with their sampled frequencies.
  pub mcv_li: Vec<(String, u64)>,
}

/// Statistics of one analyzed table.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzeResp {
  /// Physical table identifier.
  pub table_id: i64,
  /// Sampled row count.
  pub row_cnt: u64,
  /// Per-column statistics.
  pub column_li: Vec<AnalyzeColumnResp>,
}

/// Executor for one `ANALYZE` request.
pub struct AnalyzeExec<B: KvClient = TiKvClient> {
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  copr: Rc<CoprClient<B>>,
  plan: AnalyzePlan,
  meta_usage: MetaUsageCtx,
  out_ty: Vec<SqlType>,
  done: bool,
  last_req: Option<tipb::AnalyzeReq>,
  last_resp: Option<AnalyzeResp>,
}

impl<B: KvClient> AnalyzeExec<B> {
  /// Creates the analyze operator.
  ///
  /// Statistics always come from the TiKV native analyze endpoint; there is no
  /// local sampling path.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    copr: impl Into<Rc<CoprClient<B>>>,
    plan: AnalyzePlan,
  ) -> Self {
    Self {
      store: Box::new(store),
      txn,
      copr: copr.into(),
      plan,
      meta_usage: MetaUsageCtx::new(),
      out_ty: Vec::new(),
      done: false,
      last_req: None,
      last_resp: None,
    }
  }

  /// Sets the local metadata context collecting published statistics deltas.
  #[must_use]
  pub fn with_meta_usage(mut self, meta_usage: MetaUsageCtx) -> Self {
    self.meta_usage = meta_usage;
    self
  }

  /// Borrows the local metadata context receiving published statistics deltas.
  #[inline]
  pub fn meta_usage(&self) -> &MetaUsageCtx {
    &self.meta_usage
  }

  /// Native request type, always `REQ_TYPE_ANALYZE` (104).
  pub const fn req_type(&self) -> i64 {
    self.plan.req_type
  }

  /// Statistics plan carried by the executor.
  pub const fn plan(&self) -> &AnalyzePlan {
    &self.plan
  }

  /// Metrics label of the statistics request.
  pub const fn request_source(&self) -> &'static str {
    self.plan.request_source
  }

  /// Whether TiKV may fill its block cache.
  pub const fn not_fill_cache(&self) -> bool {
    self.plan.not_fill_cache
  }

  /// Native request built by the last pull, if any.
  pub fn last_request(&self) -> Option<&tipb::AnalyzeReq> {
    self.last_req.as_ref()
  }

  /// Statistics published by the last pull, if any.
  pub fn last_resp(&self) -> Option<&AnalyzeResp> {
    self.last_resp.as_ref()
  }

  /// Clears the cached request and response.
  pub fn reset(&mut self) {
    self.done = false;
    self.last_req = None;
    self.last_resp = None;
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    ctx.checkpoint().await?;
    let start_ts = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn.start_ts()
    };
    let request = self.build_request(start_ts)?;
    // An index analysis reads the index prefix, never the table row prefix:
    // passing the row prefix would analyze the base table while reporting it
    // as index statistics.
    let (begin, end) = self.analyze_prefix()?;
    let batch = ctx
      .race(self.copr.execute_analyze(AnalyzeRun {
        analyze_data: &request.encode_to_vec(),
        begin: &begin,
        end: &end,
        start_ts,
        budget: ctx.budget,
        now: Instant::now(),
      }))
      .await?
      .map_err(Error::from)?;
    ctx
      .usage
      .record_rpc(batch.usage, Some(self.plan.request_source));
    let resp = decode_native_analyze(&self.plan, &batch.raw_li)?;
    self.last_req = Some(request);
    self.persist(&resp, ctx).await?;
    self.last_resp = Some(resp);
    Ok(None)
  }

  /// Prefix one native analyze request reads.
  fn analyze_prefix(&self) -> Result<KeyPair> {
    if !self.plan.is_index() {
      let begin = self.store.row_prefix();
      let end = strinc(&begin).ok_or(Error::Analyze("table prefix has no successor"))?;
      return Ok((begin, end));
    }
    let index_id = self
      .plan
      .index_id
      .ok_or(Error::Analyze("index analyze request has no index id"))?;
    let meta = self.store.meta();
    let index = meta
      .index_li
      .iter()
      .find(|index| i64::try_from(index.index_id.get()).ok() == Some(index_id))
      .ok_or(Error::Analyze(
        "analyzed index is missing from the table metadata",
      ))?;
    let spec = IndexSpec::from_meta(meta.org_id, meta.phys_table_id, index, None, None)?;
    let begin = spec.prefix()?;
    let end = strinc(&begin).ok_or(Error::Analyze("index prefix has no successor"))?;
    Ok((begin, end))
  }

  fn build_request(&self, start_ts: u64) -> Result<tipb::AnalyzeReq> {
    let mut column_info_li = Vec::with_capacity(self.plan.column_id_li.len());
    for col in &self.plan.column_id_li {
      column_info_li.push(self.column_info(*col)?);
    }
    let sample_size = i64::try_from(self.plan.sample_size).unwrap_or(i64::MAX);
    let col_req = match self.plan.kind {
      AnalyzeKind::Index => None,
      _ => Some(Box::new(tipb::AnalyzeColumnsReq {
        bucket_size: i64::from(self.plan.bucket_cnt),
        sample_size,
        sketch_size: FM_SKETCH_WIRE_SIZE,
        column_info_li: column_info_li.clone(),
        cmsketch_depth: Some(i32::try_from(self.plan.cmsketch_depth).unwrap_or(i32::MAX)),
        cmsketch_width: Some(i32::try_from(self.plan.cmsketch_width).unwrap_or(i32::MAX)),
        primary_column_id_li: vec![i64::from(self.plan.primary_col_id.get())],
        version: None,
        primary_prefix_column_id_li: Vec::new(),
        column_group_li: Vec::new(),
        sample_rate: Some(self.plan.sample_rate),
      })),
    };
    let idx_req = match self.plan.kind {
      AnalyzeKind::Index | AnalyzeKind::Mixed => Some(Box::new(tipb::AnalyzeIndexReq {
        bucket_size: i64::from(self.plan.bucket_cnt),
        num_column: i32::try_from(column_info_li.len()).unwrap_or(i32::MAX),
        cmsketch_depth: Some(i32::try_from(self.plan.cmsketch_depth).unwrap_or(i32::MAX)),
        cmsketch_width: Some(i32::try_from(self.plan.cmsketch_width).unwrap_or(i32::MAX)),
        sample_size,
        sketch_size: FM_SKETCH_WIRE_SIZE,
        top_n_size: None,
        version: None,
      })),
      _ => None,
    };
    Ok(tipb::AnalyzeReq {
      tp: self.plan.kind.code(),
      start_ts_fallback: start_ts,
      flag: 0,
      time_zone_offset: 0,
      idx_req,
      col_req,
    })
  }

  fn column_info(&self, col: ColId) -> Result<tipb::ColumnInfo> {
    let meta = self.store.meta().column(col).ok_or(Error::Analyze(
      "analyzed column is missing from the table metadata",
    ))?;
    let kind = meta.pg_type;
    let field = anydb_kv::field_type(kind);
    Ok(tipb::ColumnInfo {
      column_id: i64::from(col.get()),
      tp: field.tp,
      collation: field.collate,
      column_len: field.flen,
      decimal: field.decimal,
      flag: i32::try_from(field.flag).unwrap_or(0),
      elem_li: Vec::new(),
      default_val: Vec::new(),
      pk_handle: meta.col_id == self.store.handle_col(),
      array: false,
    })
  }

  async fn persist<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    resp: &AnalyzeResp,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let org_id = self.store.meta().org_id;
    let db_id = self.store.meta().db_id;
    let table_key = stats_key(org_id, db_id, resp.table_id, TABLE_STAT_COL);
    let mut txn = ctx.race(self.txn.lock()).await?;
    let table_value = encode_analyze_resp(resp);
    let table_old = txn.get(&table_key).await.map_err(Error::from)?;
    let table_delta = stats_meta_delta(&table_key, table_old.as_deref(), &table_value);
    txn.put(&table_key, &table_value).map_err(Error::from)?;
    self.meta_usage.record(org_id, db_id, table_delta);
    for col in &resp.column_li {
      let single = AnalyzeResp {
        table_id: resp.table_id,
        row_cnt: resp.row_cnt,
        column_li: vec![col.clone()],
      };
      let key = stats_key(org_id, db_id, resp.table_id, col.column_id);
      let value = encode_analyze_resp(&single);
      let old = txn.get(&key).await.map_err(Error::from)?;
      let delta = stats_meta_delta(&key, old.as_deref(), &value);
      txn.put(&key, &value).map_err(Error::from)?;
      self.meta_usage.record(org_id, db_id, delta);
    }
    Ok(())
  }
}

fn stats_meta_delta(key: &[u8], old: Option<&[u8]>, value: &[u8]) -> MetaUsageDelta {
  let old_byte = old.map_or(0, |raw| key.len().saturating_add(raw.len()));
  let new_byte = key.len().saturating_add(value.len());
  let byte_delta = i64::try_from(new_byte)
    .unwrap_or(i64::MAX)
    .saturating_sub(i64::try_from(old_byte).unwrap_or(i64::MAX));
  MetaUsageDelta::new(byte_delta, 0, 0, 0)
}

impl<B: KvClient> ExecutorMeta for AnalyzeExec<B> {
  fn name(&self) -> &'static str {
    "Analyze"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Builds the `SYS_STATS` key of one table or column.
///
/// The layout mirrors every other catalog row: `b't' || table_id || b"_r"`
/// followed by unsigned big-endian org, database, table and column
/// identifiers. [`TABLE_STAT_COL`] encodes the table-level summary as
/// `u64::MAX` because column identifiers never reach that value.
pub fn stats_table_prefix(org_id: OrgId, db_id: DatabaseId, table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(35);
  out.push(b't');
  out.extend_from_slice(&encode_i64(SYS_STATS));
  out.extend_from_slice(b"_r");
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out.extend_from_slice(&u64::try_from(table_id).unwrap_or(u64::MAX).to_be_bytes());
  out
}

pub fn stats_key(org_id: OrgId, db_id: DatabaseId, table_id: i64, column_id: i64) -> Vec<u8> {
  let mut out = stats_table_prefix(org_id, db_id, table_id);
  out.extend_from_slice(&u64::try_from(column_id).unwrap_or(u64::MAX).to_be_bytes());
  out
}

/// Deletes every `SYS_STATS` row whose key starts with one physical table's
/// prefix, covering the table summary and all column keys before batch delete.
pub async fn delete_stats_table<B: KvClient>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: i64,
  budget: TimeoutBudget,
) -> Result<()> {
  let mut begin = stats_table_prefix(org_id, db_id, table_id);
  let Some(end) = strinc(&begin) else {
    return Err(Error::Analyze("SYS_STATS table prefix has no successor"));
  };
  let ts = catalog.backend().tso().await?;
  loop {
    let (pair_li, next) = scan_range_page(
      catalog.backend(),
      begin.clone(),
      end.clone(),
      ts,
      CATALOG_SCAN_PAGE_ROW_MAX,
      budget,
    )
    .await?;
    if pair_li.is_empty() {
      break;
    }
    let key_li: Vec<Vec<u8>> = pair_li.into_iter().map(|(key, _)| key).collect();
    catalog.delete_raw_li(&key_li, budget).await?;
    let Some(next) = next else {
      break;
    };
    begin = next;
  }
  Ok(())
}

impl AnalyzeResp {
  /// Deletes all `SYS_STATS` rows of one retired physical table.
  pub async fn delete_table_stats<B: KvClient>(
    catalog: &Catalog<B>,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: i64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    delete_stats_table(catalog, org_id, db_id, table_id, budget).await
  }
}

/// Encodes one statistics payload.
pub fn encode_analyze_resp(resp: &AnalyzeResp) -> Vec<u8> {
  let mut out = Vec::with_capacity(32 + resp.column_li.len() * 64);
  out.extend_from_slice(&RESP_MAGIC);
  out.push(RESP_VERSION);
  out.extend_from_slice(&resp.table_id.to_le_bytes());
  out.extend_from_slice(&resp.row_cnt.to_le_bytes());
  out.extend_from_slice(&(resp.column_li.len() as u32).to_le_bytes());
  for col in &resp.column_li {
    out.extend_from_slice(&col.column_id.to_le_bytes());
    out.extend_from_slice(&col.row_cnt.to_le_bytes());
    out.extend_from_slice(&col.null_cnt.to_le_bytes());
    out.extend_from_slice(&col.ndv.to_le_bytes());
    match &col.histogram {
      Some(hist) => {
        out.push(1);
        out.extend_from_slice(&hist.total.to_le_bytes());
        let bucket_cnt = hist.bound_li.len().min(hist.count_li.len());
        out.extend_from_slice(&(bucket_cnt as u32).to_le_bytes());
        for (bound, count) in hist.bound_li.iter().zip(&hist.count_li).take(bucket_cnt) {
          out.extend_from_slice(&bound.to_le_bytes());
          out.extend_from_slice(&count.to_le_bytes());
        }
      }
      None => out.push(0),
    }
    match &col.sketch {
      Some(sketch) => {
        out.push(1);
        out.extend_from_slice(&sketch.mask.to_le_bytes());
        out.extend_from_slice(&(sketch.hashset.len() as u32).to_le_bytes());
        for &hash in &sketch.hashset {
          out.extend_from_slice(&hash.to_le_bytes());
        }
      }
      None => out.push(0),
    }
    out.extend_from_slice(&(col.mcv_li.len() as u32).to_le_bytes());
    for (text, count) in &col.mcv_li {
      let raw = text.as_bytes();
      out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
      out.extend_from_slice(raw);
      out.extend_from_slice(&count.to_le_bytes());
    }
  }
  out
}
