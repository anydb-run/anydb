/// One half-open logical key range.
type KeyPair = (Vec<u8>, Vec<u8>);

/// Metrics label of every statistics request.
pub const REQUEST_SOURCE: &str = "internal_stats";
/// `SYS_STATS` pseudo column holding the table-level summary.
pub const TABLE_STAT_COL: i64 = -1;

const RESP_MAGIC: [u8; 4] = *b"PST0";
const RESP_VERSION: u8 = 2;
/// Number of most-common values retained per column or index.
const MCV_CNT: usize = 8;
/// Number of FM-sketch hash rows written per column.
///
/// The Flajolet-Martin estimator halves its relative error for every fourfold
/// increase in rows, so 64 rows keep the estimate useful while staying a few
/// bytes per analyzed column.
const FM_ROW_CNT: usize = 64;
/// Wire `sketch_size` requested from TiKV; zero disables the sketch upstream.
const FM_SKETCH_SIZE: i64 = FM_ROW_CNT as i64;

/// One FM-sketch counter row.
///
/// The sketch keeps the largest trailing-zero rank observed per row. Its NDV
/// estimate is exact enough for the planner and, unlike the CMSketch, needs
/// only a fixed four-byte counter per row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FmSketch {
  /// Largest rank observed per hash row.
  pub rank_li: Vec<u32>,
}

impl FmSketch {
  /// Creates an empty sketch with `row_cnt` hash rows.
  pub fn new(row_cnt: usize) -> Self {
    Self {
      rank_li: vec![0; row_cnt.max(1)],
    }
  }

  /// Adds one canonical key.
  pub fn add(&mut self, key: &[u8]) {
    for (row, rank) in self.rank_li.iter_mut().enumerate() {
      let mut hasher = IHasher::new();
      hasher.write(&(row as u64).to_le_bytes());
      hasher.write(key);
      let hash = hasher.finish();
      let observed = hash.trailing_zeros().saturating_add(1);
      *rank = (*rank).max(observed.min(u32::BITS));
    }
  }

  /// Builds the local sketch from a TiKV `FmSketch` mask.
  ///
  /// TiKV sets bit `i` of `mask` when an observed hash has `i` trailing zeros.
  /// [`Self::add`] stores that observation one-based (`i + 1`) and clamps it to
  /// the counter width, so the highest set bit index plus one is the rank the
  /// mask stands for. The distinct count is therefore the Flajolet-Martin
  /// estimate of the highest rank seen, not the number of set bits.
  pub fn from_mask(mask: u64) -> Self {
    if mask == 0 {
      return Self {
        rank_li: vec![0; FM_ROW_CNT],
      };
    }
    let top_bit = u64::BITS
      .saturating_sub(1)
      .saturating_sub(mask.leading_zeros());
    let rank = top_bit.saturating_add(1).min(u32::BITS);
    Self {
      rank_li: vec![rank; FM_ROW_CNT],
    }
  }

  /// Estimated distinct value count.
  pub fn ndv(&self) -> u64 {
    if self.rank_li.is_empty() || self.rank_li.iter().all(|rank| *rank == 0) {
      return 0;
    }
    let sum: u64 = self.rank_li.iter().map(|rank| u64::from(*rank)).sum();
    let mean = sum as f64 / self.rank_li.len() as f64;
    let estimate = 2_f64.powf(mean) * 0.773_51;
    if estimate.is_finite() && estimate >= 1.0 {
      estimate.round() as u64
    } else {
      1
    }
  }

  /// Merges another sketch of the same width, keeping the largest rank.
  pub fn merge(&mut self, other: Self) {
    if self.rank_li.len() != other.rank_li.len() {
      return;
    }
    for (left, right) in self.rank_li.iter_mut().zip(other.rank_li) {
      *left = (*left).max(right);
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
      out_ty: Vec::new(),
      done: false,
      last_req: None,
      last_resp: None,
    }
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
    let spec = IndexSpec::from_meta(
      meta.org_id,
      meta.phys_table_id,
      meta.scope_id,
      index,
      None,
      None,
    )?;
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
        sketch_size: FM_SKETCH_SIZE,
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
        sketch_size: FM_SKETCH_SIZE,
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
    txn
      .put(&table_key, &encode_analyze_resp(resp))
      .map_err(Error::from)?;
    for col in &resp.column_li {
      let single = AnalyzeResp {
        table_id: resp.table_id,
        row_cnt: resp.row_cnt,
        column_li: vec![col.clone()],
      };
      let key = stats_key(org_id, db_id, resp.table_id, col.column_id);
      txn
        .put(&key, &encode_analyze_resp(&single))
        .map_err(Error::from)?;
    }
    Ok(())
  }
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
pub fn stats_key(org_id: OrgId, db_id: DatabaseId, table_id: i64, column_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(49);
  out.push(b't');
  out.extend_from_slice(&encode_i64(SYS_STATS));
  out.extend_from_slice(b"_r");
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out.extend_from_slice(&u64::try_from(table_id).unwrap_or(u64::MAX).to_be_bytes());
  out.extend_from_slice(&u64::try_from(column_id).unwrap_or(u64::MAX).to_be_bytes());
  out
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
        out.extend_from_slice(&(sketch.rank_li.len() as u32).to_le_bytes());
        for rank in &sketch.rank_li {
          out.extend_from_slice(&rank.to_le_bytes());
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
