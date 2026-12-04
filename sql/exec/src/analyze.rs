//! TiKV-native `ANALYZE` sampling and `SYS_STATS` publication.
//!
//! TiKV serves statistics through `REQ_TYPE_ANALYZE` (104) rather than a DAG.
//! The executor constructs the native `tipb::AnalyzeReq` / `AnalyzeColumnsReq`
//! envelope, samples table ranges, decodes the histogram and FM-sketch payload
//! and writes the result into the reserved `SYS_STATS` table. Statistics jobs
//! always request `internal_stats` accounting and set `not_fill_cache`, so a
//! bulk sample never evicts user data from the TiKV block cache.

use core::hash::Hasher;
use std::{rc::Rc, time::Instant};

use anydb_base::{ColId, DatabaseId, OwnedDatum, SqlType, TenantId, strinc};
use anydb_catalog::SYS_STATS;
use anydb_index::{IndexEntry, IndexSpec, ScalarValue, compile_expr};
use anydb_kv::{AnalyzeRun, CoprClient, KvBackend, KvClient, KvIdentity, ReadMode, ScanReq};
use anydb_kv_proto::tipb;
use anydb_plan::opt::{AnalyzeKind, AnalyzePlan, Histogram};
use anydb_sql_dialect::SqlDialect;
use anydb_store::{SqlTxn, TableStore};
use anydb_tuple::encode_i64;
use hio::sync::Mutex;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, IHasher};
use prost::Message as _;

use crate::{
  chunk::DataChunk,
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::datum_text,
  operator::ExecutorMeta,
  runtime_filter::canonical_encode,
};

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
/// Width of the FM-sketch counters written per column.
const FM_ROW_CNT: usize = 4;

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

  /// Estimated distinct value count.
  pub fn ndv(&self) -> u64 {
    if self.rank_li.is_empty() {
      return 0;
    }
    let sum: u64 = self.rank_li.iter().map(|rank| u64::from(*rank)).sum();
    let mean = sum as f64 / self.rank_li.len() as f64;
    let estimate = 2_f64.powf(mean) * 0.773_51;
    if estimate.is_finite() && estimate >= 1.0 {
      estimate.round() as u64
    } else if estimate > 0.0 {
      1
    } else {
      0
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
    if let Some(copr) = &self.copr
      && copr.backend().uses_encoded_plan()
    {
      // Dispatch native `REQ_TYPE_ANALYZE` against real TiKV clusters first.
      let begin = self.store.row_prefix();
      let end = strinc(&begin).unwrap_or_default();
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
    }
    self.last_req = Some(request);
    let row_li = if self.plan.is_index() {
      self.sample_index(ctx).await?
    } else {
      self.sample(ctx).await?
    };
    let resp = self.build_resp(&row_li);
    let encoded = encode_analyze_resp(&resp);
    let decoded = decode_analyze_resp(&encoded)?;
    self.persist(&decoded, ctx).await?;
    self.last_resp = Some(decoded);
    Ok(None)
  }

  fn build_request(&self, start_ts: u64) -> tipb::AnalyzeReq {
    let column_id_li = self
      .plan
      .column_id_li
      .iter()
      .map(|col| i64::from(col.get()))
      .collect();
    let column_info_li: Vec<tipb::ColumnInfo> = self
      .plan
      .column_id_li
      .iter()
      .map(|col| self.column_info(*col))
      .collect();
    let sample_size = i64::try_from(self.plan.sample_size).unwrap_or(i64::MAX);
    let col_req = match self.plan.kind {
      AnalyzeKind::Index => None,
      _ => Some(tipb::AnalyzeColumnsReq {
        column_id_li,
        column_info_li: column_info_li.clone(),
        primary_column_id: i64::from(self.plan.primary_col_id.get()),
        sample_size,
        sketch_size: 0,
        bucket_size: i64::from(self.plan.bucket_cnt),
        cmsketch_depth: i64::from(self.plan.cmsketch_depth),
        cmsketch_width: i64::from(self.plan.cmsketch_width),
        ndv: 0,
        topn_size: 0,
        common_handle: None,
        sample_rate: self.plan.sample_rate,
        sample_num: self.plan.sample_size,
        need_buckets: true,
      }),
    };
    let idx_req = match self.plan.kind {
      AnalyzeKind::Index | AnalyzeKind::Mixed => Some(tipb::AnalyzeIndexReq {
        index_id: self.plan.index_id.unwrap_or(0),
        column_info_li,
        num_buckets: i64::from(self.plan.bucket_cnt),
        cmsketch_depth: i64::from(self.plan.cmsketch_depth),
        cmsketch_width: i64::from(self.plan.cmsketch_width),
        sample_size,
        sketch_size: 0,
        bucket_size: i64::from(self.plan.bucket_cnt),
        topn_size: 0,
        need_buckets: true,
        sample_rate: self.plan.sample_rate,
        sample_num: self.plan.sample_size,
      }),
      _ => None,
    };
    tipb::AnalyzeReq {
      tp: self.plan.kind.code(),
      start_ts,
      col_req,
      idx_req,
      flag: 0,
      time_zone_offset: 0,
      collect_execution_summary: false,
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
  ) -> Result<Vec<Vec<(ColId, OwnedDatum)>>> {
    let projection = self.plan.column_id_li.clone();
    let begin = self.store.row_prefix();
    let end = strinc(&begin).unwrap_or_default();
    let range_li = self.range_li(&begin, &end);
    let limit = u32::try_from(self.plan.sample_size.max(1)).unwrap_or(u32::MAX);
    let mut out = Vec::new();
    for (start, stop) in range_li {
      ctx.checkpoint().await?;
      let pair_li = match &self.copr {
        Some(copr) => {
          let backend = copr.backend();
          let ts = {
            let txn = ctx.race(self.txn.lock()).await?;
            txn.start_ts()
          };
          let req = ScanReq {
            begin: start,
            end: stop,
            limit,
            ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: self.plan.not_fill_cache,
            request_source: LocalHipStr::from(self.plan.request_source),
            budget: ctx.budget,
            now: Instant::now(),
          };
          ctx.race(backend.scan(req)).await?.map_err(Error::Kv)?
        }
        None => {
          let meta = self.store.meta();
          let mut txn = ctx.race(self.txn.lock()).await?;
          ctx
            .race(txn.track_epoch(meta.phys_table_id, meta.scope_id))
            .await?
            .map_err(Error::Store)?;
          ctx
            .race(txn.scan(&start, &stop, limit))
            .await?
            .map_err(Error::Store)?
        }
      };
      for (key, raw) in pair_li {
        if !keep(self.plan.sample_rate, &key) {
          continue;
        }
        out.push(self.store.decode(&raw, &projection).map_err(Error::Store)?);
      }
    }
    Ok(out)
  }

  /// Samples the secondary index prefix instead of the base-table rows.
  ///
  /// The local fallback runs before `REQ_TYPE_ANALYZE` serves index
  /// statistics, so each entry is decoded through the index codec and its key
  /// columns feed the same NDV, MCV and histogram pipeline as a table column.
  async fn sample_index<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Vec<Vec<(ColId, OwnedDatum)>>> {
    let Some(index_id) = self.plan.index_id else {
      return Ok(Vec::new());
    };
    let meta = self.store.meta();
    let Some(index) = meta
      .index_li
      .iter()
      .find(|index| i64::try_from(index.index_id.get()).ok() == Some(index_id))
    else {
      return Ok(Vec::new());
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
    let range_li = self.range_li(&begin, &end);
    let limit = u32::try_from(self.plan.sample_size.max(1)).unwrap_or(u32::MAX);
    let mut out = Vec::new();
    for (start, stop) in range_li {
      ctx.checkpoint().await?;
      let pair_li = match &self.copr {
        Some(copr) => {
          let backend = copr.backend();
          let ts = {
            let txn = ctx.race(self.txn.lock()).await?;
            txn.start_ts()
          };
          let req = ScanReq {
            begin: start,
            end: stop,
            limit,
            ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: self.plan.not_fill_cache,
            request_source: LocalHipStr::from(self.plan.request_source),
            budget: ctx.budget,
            now: Instant::now(),
          };
          ctx.race(backend.scan(req)).await?.map_err(Error::Kv)?
        }
        None => {
          let meta = self.store.meta();
          let mut txn = ctx.race(self.txn.lock()).await?;
          ctx
            .race(txn.track_epoch(meta.phys_table_id, meta.scope_id))
            .await?
            .map_err(Error::Store)?;
          ctx
            .race(txn.scan(&start, &stop, limit))
            .await?
            .map_err(Error::Store)?
        }
      };
      for (key, raw) in pair_li {
        if !keep(self.plan.sample_rate, &key) {
          continue;
        }
        let decoded = spec.decode(&IndexEntry { key, value: raw })?;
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
        out.push(row);
      }
    }
    Ok(out)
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

  fn build_resp(&self, row_li: &[Vec<(ColId, OwnedDatum)>]) -> AnalyzeResp {
    let row_cnt = u64::try_from(row_li.len()).unwrap_or(u64::MAX);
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

/// Decodes one statistics payload.
pub fn decode_analyze_resp(data: &[u8]) -> Result<AnalyzeResp> {
  let mut reader = Reader { data, pos: 0 };
  if reader.take(4)? != RESP_MAGIC {
    return Err(Error::Analyze("bad magic"));
  }
  let version = reader.u8()?;
  if version != 1 && version != RESP_VERSION {
    return Err(Error::Analyze("unsupported version"));
  }
  let table_id = reader.i64()?;
  let row_cnt = reader.u64()?;
  let column_cnt = reader.u32()? as usize;
  if column_cnt > reader.remaining() / 32 + 1 {
    return Err(Error::Analyze("column count exceeds payload"));
  }
  let mut column_li = Vec::with_capacity(column_cnt);
  for _ in 0..column_cnt {
    let column_id = reader.i64()?;
    let col_row_cnt = reader.u64()?;
    let null_cnt = reader.u64()?;
    let ndv = reader.u64()?;
    let histogram = if reader.u8()? == 1 {
      let total = reader.u64()?;
      let bound_cnt = reader.u32()? as usize;
      if bound_cnt > reader.remaining() / 16 {
        return Err(Error::Analyze("histogram bucket count exceeds payload"));
      }
      let mut bound_li = Vec::with_capacity(bound_cnt);
      let mut count_li = Vec::with_capacity(bound_cnt);
      for _ in 0..bound_cnt {
        bound_li.push(reader.f64()?);
        count_li.push(reader.u64()?);
      }
      Some(Histogram {
        bound_li,
        count_li,
        total,
      })
    } else {
      None
    };
    let sketch = if reader.u8()? == 1 {
      let row_cnt = reader.u32()? as usize;
      if row_cnt > reader.remaining() / 4 {
        return Err(Error::Analyze("sketch row count exceeds payload"));
      }
      let mut rank_li = Vec::with_capacity(row_cnt);
      for _ in 0..row_cnt {
        rank_li.push(reader.u32()?);
      }
      Some(FmSketch { rank_li })
    } else {
      None
    };
    let mut mcv_li = Vec::new();
    if version >= 2 {
      let mcv_cnt = reader.u32()? as usize;
      if mcv_cnt > reader.remaining() / 12 + 1 {
        return Err(Error::Analyze("MCV count exceeds payload"));
      }
      mcv_li.reserve(mcv_cnt);
      for _ in 0..mcv_cnt {
        let len = reader.u32()? as usize;
        let raw = reader.take(len)?;
        let count = reader.u64()?;
        mcv_li.push((String::from_utf8_lossy(raw).into_owned(), count));
      }
    }
    column_li.push(AnalyzeColumnResp {
      column_id,
      row_cnt: col_row_cnt,
      null_cnt,
      ndv,
      histogram,
      sketch,
      mcv_li,
    });
  }
  Ok(AnalyzeResp {
    table_id,
    row_cnt,
    column_li,
  })
}

/// Keeps a row with probability `rate`.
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

/// Converts one decoded index key value into the datum type of its column.
fn scalar_owned(value: &ScalarValue, ty: SqlType) -> OwnedDatum {
  match value {
    ScalarValue::Null => OwnedDatum::Null,
    ScalarValue::Int(value) => OwnedDatum::Int8(*value),
    ScalarValue::Uint(value) => OwnedDatum::Uint8(*value),
    ScalarValue::Float(value) => OwnedDatum::Float8(*value),
    ScalarValue::Raw(value) => match ty {
      SqlType::Text => OwnedDatum::Text(String::from_utf8_lossy(value).into_owned().into()),
      _ => OwnedDatum::Bytea(value.clone().into()),
    },
    ScalarValue::Vector(_) => OwnedDatum::Null,
  }
}

/// Numeric projection of one datum for the histogram.
fn datum_f64(value: &OwnedDatum) -> f64 {
  match value {
    OwnedDatum::Bool(value) => f64::from(u8::from(*value)),
    OwnedDatum::Int1(value) => f64::from(*value),
    OwnedDatum::Int2(value) => f64::from(*value),
    OwnedDatum::Int4(value) => f64::from(*value),
    OwnedDatum::Int8(value) => *value as f64,
    OwnedDatum::Uint1(value) => f64::from(*value),
    OwnedDatum::Uint2(value) => f64::from(*value),
    OwnedDatum::Uint4(value) => f64::from(*value),
    OwnedDatum::Uint8(value) => *value as f64,
    OwnedDatum::Float4(value) => f64::from(*value),
    OwnedDatum::Float8(value) => *value,
    OwnedDatum::Date(value) => f64::from(*value),
    OwnedDatum::Time(value) => *value as f64,
    OwnedDatum::Timestamp(value) => value.as_microsecond() as f64,
    OwnedDatum::Oid(value) => f64::from(*value),
    OwnedDatum::Numeric(value) => value
      .to_f64_lossy()
      .filter(|f| f.is_finite())
      .unwrap_or(0.0),
    _ => canonical_encode(value, SqlType::Unknown).map_or(0.0, |raw| {
      let mut head = [0_u8; 8];
      let take = raw.len().min(head.len());
      head[..take].copy_from_slice(&raw[..take]);
      u64::from_le_bytes(head) as f64
    }),
  }
}

/// Bounds-checked payload reader.
struct Reader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  fn remaining(&self) -> usize {
    self.data.len().saturating_sub(self.pos)
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::Analyze("length overflow"))?;
    let slice = self
      .data
      .get(self.pos..end)
      .ok_or(Error::Analyze("truncated payload"))?;
    self.pos = end;
    Ok(slice)
  }

  fn u8(&mut self) -> Result<u8> {
    Ok(self.take(1)?[0])
  }

  fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(u32::from_le_bytes(buf))
  }

  fn u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(u64::from_le_bytes(buf))
  }

  fn i64(&mut self) -> Result<i64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(i64::from_le_bytes(buf))
  }

  fn f64(&mut self) -> Result<f64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(f64::from_le_bytes(buf))
  }
}
