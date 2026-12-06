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
    let top_bit = u64::BITS.saturating_sub(1).saturating_sub(mask.leading_zeros());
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
pub struct AnalyzeExec {
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  copr: Option<CoprClient<KvBackend>>,
  plan: AnalyzePlan,
  out_ty: Vec<SqlType>,
  done: bool,
  last_req: Option<tipb::AnalyzeReq>,
  last_resp: Option<AnalyzeResp>,
}

impl AnalyzeExec {
  /// Creates the analyze operator.
  pub fn new(store: TableStore, txn: Rc<Mutex<SqlTxn>>, plan: AnalyzePlan) -> Self {
    Self {
      store: Box::new(store),
      txn,
      copr: None,
      plan,
      out_ty: Vec::new(),
      done: false,
      last_req: None,
      last_resp: None,
    }
  }

  /// Attaches the backend used to split table ranges by region.
  pub fn with_backend(mut self, backend: KvBackend) -> Self {
    self.copr = Some(CoprClient::new(backend));
    self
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

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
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
    let request = self.build_request(start_ts);
    let mut native_resp = None;
    if let Some(copr) = &self.copr
      && copr.backend().uses_encoded_plan()
    {
      // Dispatch native `REQ_TYPE_ANALYZE` against real TiKV clusters first.
      // An index analysis reads the index prefix, never the table row prefix:
      // passing the row prefix would analyze the base table while reporting it
      // as index statistics.
      let (begin, end) = match self.analyze_prefix() {
        Some(pair) => pair,
        None => {
          self.done = true;
          return Ok(None);
        }
      };
      let batch = ctx
        .race(copr.execute_analyze(AnalyzeRun {
          analyze_data: &request.encode_to_vec(),
          begin: &begin,
          end: &end,
          start_ts,
          budget: ctx.budget,
          now: Instant::now(),
        }))
        .await?
        .map_err(Error::Kv)?;
      ctx
        .usage
        .record_rpc(batch.usage, Some(self.plan.request_source));
      if !batch.raw_li.is_empty() {
        native_resp = decode_native_analyze(&self.plan, &batch.raw_li);
      }
    }
    self.last_req = Some(request);
    let resp = match native_resp {
      Some(resp) => resp,
      None => {
        let (row_li, row_cnt) = if self.plan.is_index() {
          self.sample_index(ctx).await?
        } else {
          self.sample(ctx).await?
        };
        self.build_resp(&row_li, row_cnt)
      }
    };
    self.persist(&resp, ctx).await?;
    self.last_resp = Some(resp);
    Ok(None)
  }

  /// Prefix one native analyze request reads.
  fn analyze_prefix(&self) -> Option<KeyPair> {
    if !self.plan.is_index() {
      let begin = self.store.row_prefix();
      let end = strinc(&begin)?;
      return Some((begin, end));
    }
    let index_id = self.plan.index_id?;
    let meta = self.store.meta();
    let index = meta
      .index_li
      .iter()
      .find(|index| i64::try_from(index.index_id.get()).ok() == Some(index_id))?;
    let spec = IndexSpec::from_meta(
      meta.tenant_id,
      meta.phys_table_id,
      meta.scope_id,
      index,
      None,
      None,
    )
    .ok()?;
    let begin = spec.prefix().ok()?;
    let end = strinc(&begin)?;
    Some((begin, end))
  }

  fn build_request(&self, start_ts: u64) -> tipb::AnalyzeReq {
    let column_info_li: Vec<tipb::ColumnInfo> = self
      .plan
      .column_id_li
      .iter()
      .map(|col| self.column_info(*col))
      .collect();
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
    tipb::AnalyzeReq {
      tp: self.plan.kind.code(),
      start_ts_fallback: start_ts,
      flag: 0,
      time_zone_offset: 0,
      idx_req,
      col_req,
    }
  }

  fn column_info(&self, col: ColId) -> tipb::ColumnInfo {
    let meta = self.store.meta().column(col);
    let kind = meta.map_or(SqlType::Text, |meta| meta.pg_type);
    let field = anydb_kv::field_type(kind);
    tipb::ColumnInfo {
      column_id: i64::from(col.get()),
      tp: field.tp,
      collation: field.collate,
      column_len: field.flen,
      decimal: field.decimal,
      flag: i32::try_from(field.flag).unwrap_or(0),
      elem_li: Vec::new(),
      default_val: Vec::new(),
      pk_handle: meta.is_some_and(|meta| meta.col_id == self.store.handle_col()),
      array: false,
    }
  }

  async fn sample<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<(Vec<Vec<(ColId, OwnedDatum)>>, u64)> {
    let projection = self.plan.column_id_li.clone();
    let begin = self.store.row_prefix();
    let end = strinc(&begin).unwrap_or_default();
    let mut sample = Vec::new();
    let mut seen = 0_u64;
    for (start, stop) in self.range_li(&begin, &end) {
      let mut page_start = start;
      loop {
        ctx.checkpoint().await?;
        if page_start >= stop {
          break;
        }
        let pair_li = self.scan_page(ctx, &page_start, &stop).await?;
        let page_len = pair_li.len();
        for (key, raw) in pair_li {
          seen = seen.saturating_add(1);
          let row = self.store.decode(&raw, &projection).map_err(Error::Store)?;
          reservoir_insert(
            &mut sample,
            usize::try_from(self.plan.sample_size.max(1)).unwrap_or(usize::MAX),
            seen,
            &key,
            row,
          );
          page_start = key;
        }
        if page_len < DEFAULT_CHUNK_ROW_CNT {
          break;
        }
        page_start.push(0);
      }
    }
    Ok((sample, seen))
  }

  /// Samples the secondary index prefix instead of the base-table rows.
  ///
  /// The local fallback runs before `REQ_TYPE_ANALYZE` serves index
  /// statistics, so each entry is decoded through the index codec and its key
  /// columns feed the same NDV, MCV and histogram pipeline as a table column.
  async fn sample_index<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<(Vec<Vec<(ColId, OwnedDatum)>>, u64)> {
    let Some(index_id) = self.plan.index_id else {
      return Ok((Vec::new(), 0));
    };
    let meta = self.store.meta();
    let Some(index) = meta
      .index_li
      .iter()
      .find(|index| i64::try_from(index.index_id.get()).ok() == Some(index_id))
    else {
      return Ok((Vec::new(), 0));
    };
    let slot_col_li = self.store.full_projection();
    let pred = match index.pred_raw.as_deref() {
      Some(raw) => Some(compile_expr(raw, slot_col_li.clone())?),
      None => None,
    };
    let expr = match index.expr_raw.as_deref() {
      Some(raw) => Some(compile_expr(raw, slot_col_li)?),
      None => None,
    };
    let spec = IndexSpec::from_meta(
      meta.tenant_id,
      meta.phys_table_id,
      meta.scope_id,
      index,
      pred,
      expr,
    )?;
    let begin = spec.prefix()?;
    let end = strinc(&begin).unwrap_or_default();
    let mut sample = Vec::new();
    let mut seen = 0_u64;
    for (start, stop) in self.range_li(&begin, &end) {
      let mut page_start = start;
      loop {
        ctx.checkpoint().await?;
        if page_start >= stop {
          break;
        }
        let pair_li = self.scan_page(ctx, &page_start, &stop).await?;
        let page_len = pair_li.len();
        for (key, raw) in pair_li {
          seen = seen.saturating_add(1);
          let decoded = spec.decode(&IndexEntry {
            key: key.clone(),
            value: raw,
          })?;
          let mut row = Vec::with_capacity(self.plan.column_id_li.len());
          for (position, col_id) in self.plan.column_id_li.iter().enumerate() {
            let ty = meta
              .column(*col_id)
              .map_or(SqlType::Unknown, |column| column.pg_type);
            let value = decoded
              .key_li
              .get(position)
              .map_or(OwnedDatum::Null, |value| scalar_owned(value, ty));
            row.push((*col_id, value));
          }
          reservoir_insert(
            &mut sample,
            usize::try_from(self.plan.sample_size.max(1)).unwrap_or(usize::MAX),
            seen,
            &key,
            row,
          );
          page_start = key;
        }
        if page_len < DEFAULT_CHUNK_ROW_CNT {
          break;
        }
        page_start.push(0);
      }
    }
    Ok((sample, seen))
  }

  /// Scans one bounded page from the region or transaction store.
  async fn scan_page<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P>,
    start: &[u8],
    stop: &[u8],
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let limit = u32::try_from(DEFAULT_CHUNK_ROW_CNT).unwrap_or(u32::MAX);
    match &self.copr {
      Some(copr) => {
        let backend = copr.backend();
        let ts = {
          let txn = ctx.race(self.txn.lock()).await?;
          txn.start_ts()
        };
        let req = ScanReq {
          begin: start.to_vec(),
          end: stop.to_vec(),
          limit,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: self.plan.not_fill_cache,
          request_source: LocalHipStr::from(self.plan.request_source),
          budget: ctx.budget,
          now: Instant::now(),
        };
        ctx.race(backend.scan(req)).await?.map_err(Error::Kv)
      }
      None => {
        let meta = self.store.meta();
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(txn.track_epoch(meta.phys_table_id, meta.scope_id))
          .await?
          .map_err(Error::Store)?;
        ctx
          .race(txn.scan(start, stop, limit))
          .await?
          .map_err(Error::Store)
      }
    }
  }

  fn range_li(&self, begin: &[u8], end: &[u8]) -> Vec<KeyPair> {
    let Some(copr) = &self.copr else {
      return vec![(begin.to_vec(), end.to_vec())];
    };
    let backend = copr.backend();
    let codec = backend.keyspace();
    let packed = codec.pack_range(begin, end);
    let mut out = Vec::new();
    for route in backend.route(&packed.start, &packed.end) {
      let Ok(start) = codec.strip_key(&route.start) else {
        continue;
      };
      let stop = if route.end.is_empty() {
        end.to_vec()
      } else {
        match codec.strip_key(&route.end) {
          Ok(stop) => stop.to_vec(),
          Err(_) => end.to_vec(),
        }
      };
      if start < stop.as_slice() {
        out.push((start.to_vec(), stop));
      }
    }
    if out.is_empty() {
      out.push((begin.to_vec(), end.to_vec()));
    }
    out
  }

  fn build_resp(&self, row_li: &[Vec<(ColId, OwnedDatum)>], row_cnt: u64) -> AnalyzeResp {
    let column_li = self
      .plan
      .column_id_li
      .iter()
      .enumerate()
      .map(|(position, col)| {
        let mut sample_li = Vec::with_capacity(row_li.len());
        let mut value_cnt: HashMap<Vec<u8>, (u64, String)> = HashMap::new();
        let mut null_cnt = 0_u64;
        let mut sketch = FmSketch::new(FM_ROW_CNT);
        for row in row_li {
          // Decoded rows follow the projection order, so the column position
          // is exact and no per-row linear search is needed.
          let value = row
            .get(position)
            .map_or(OwnedDatum::Null, |(_, value)| value.clone());
          if value.is_null() {
            null_cnt = null_cnt.saturating_add(1);
            continue;
          }
          let raw = canonical_encode(&value, SqlType::Unknown).unwrap_or_default();
          sketch.add(&raw);
          let entry = value_cnt
            .entry(raw)
            .or_insert_with(|| (0, datum_text(&value)));
          entry.0 = entry.0.saturating_add(1);
          sample_li.push(datum_f64(&value));
        }
        let ndv = u64::try_from(value_cnt.len()).unwrap_or(u64::MAX);
        let mut mcv_li: Vec<(String, u64)> = value_cnt
          .into_values()
          .map(|(count, text)| (text, count))
          .collect();
        mcv_li
          .sort_unstable_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
        mcv_li.truncate(MCV_CNT);
        AnalyzeColumnResp {
          column_id: i64::from(col.get()),
          row_cnt,
          null_cnt,
          ndv,
          histogram: Some(Histogram::equi_height(
            sample_li,
            usize::try_from(self.plan.bucket_cnt).unwrap_or(256),
          )),
          sketch: Some(sketch),
          mcv_li,
        }
      })
      .collect();
    AnalyzeResp {
      table_id: self.plan.table_id,
      row_cnt,
      column_li,
    }
  }

  async fn persist<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    resp: &AnalyzeResp,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let tenant_id = self.store.meta().tenant_id;
    let db_id = self.store.meta().db_id;
    let table_key = stats_key(tenant_id, db_id, resp.table_id, TABLE_STAT_COL);
    let mut txn = ctx.race(self.txn.lock()).await?;
    txn
      .put(&table_key, &encode_analyze_resp(resp))
      .map_err(Error::Store)?;
    for col in &resp.column_li {
      let single = AnalyzeResp {
        table_id: resp.table_id,
        row_cnt: resp.row_cnt,
        column_li: vec![col.clone()],
      };
      let key = stats_key(tenant_id, db_id, resp.table_id, col.column_id);
      txn
        .put(&key, &encode_analyze_resp(&single))
        .map_err(Error::Store)?;
    }
    Ok(())
  }
}

impl ExecutorMeta for AnalyzeExec {
  fn name(&self) -> &'static str {
    "Analyze"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

impl ExecutorMeta for Box<AnalyzeExec> {
  fn name(&self) -> &'static str {
    (**self).name()
  }
  fn out_ty(&self) -> &[SqlType] {
    (**self).out_ty()
  }
}

/// Builds the `SYS_STATS` key of one table or column.
///
/// The layout mirrors every other catalog row: `b't' || table_id || b"_r"`
/// followed by unsigned big-endian tenant, database, table and column
/// identifiers. [`TABLE_STAT_COL`] encodes the table-level summary as
/// `u64::MAX` because column identifiers never reach that value.
pub fn stats_key(tenant_id: TenantId, db_id: DatabaseId, table_id: i64, column_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(49);
  out.push(b't');
  out.extend_from_slice(&encode_i64(SYS_STATS));
  out.extend_from_slice(b"_r");
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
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
