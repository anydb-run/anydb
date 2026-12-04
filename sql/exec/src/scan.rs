//! Static scan sources: TiKV DAG, point lookup, two-stage index lookup and
//! virtual system views.
//!
//! The source enum is static; synchronous metadata is exposed through
//! [`ExecutorMeta`], while the asynchronous pull dispatches through
//! `match self` and boxes the selected variant future. The box keeps
//! debug-profile poll frames small enough for the default 2 MiB test stack;
//! it only moves the existing per-batch hand-off allocation, it does not add
//! a second one.

use std::{borrow::Cow, collections::VecDeque, rc::Rc, time::Instant};

use anydb_base::{
  ColId, Datum, KeyBound, KeyRange, OwnedDatum, PgNumeric, SqlType, TimeoutBudget, strinc,
};
use anydb_catalog::{ConstraintKind, IndexMeta, TableMeta};
use anydb_index::{
  EXPR_MAGIC, Handle, IndexEntry, IndexKeyBuf, IndexSpec, compile_expr, encode_key_col_into,
};
use anydb_kv::{
  CoprClient, CoprOpt, CoprRow, CoprRun, CoprValue, DagPlan, KeyspaceCodec, KvBackend,
  LocalRegionCache, PagingRamp, ReadMode, decode_select, field_type,
};
use anydb_kv_proto::tipb::FieldType;
use anydb_plan::{PlanIr, SystemColumn};
use anydb_sql_dialect::{SqlDialect, SysViewProviderSpi};
use anydb_store::{LockStrength, LockWaitPolicy, SqlTxn, TableStore};
use hio::sync::Mutex;
use ihash::HashSet;
use jiff::Timestamp;

use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, datum_text},
  operator::{ExecutorMeta, PullFut},
};

/// One half-open logical key range.
type KeyPair = (Vec<u8>, Vec<u8>);

/// SSI predicate epoch source of one DAG scan.
type EpochSource = (Rc<Mutex<SqlTxn>>, i64, Option<anydb_base::ScopeId>);

/// One static scan source.
pub enum ScanExec {
  /// TiKV coprocessor DAG pull.
  Dag(TiKvDagExec),
  /// Transactional table scan backed by `TableStore` (observes local overlay).
  Table(TableScanExec),
  /// Direct point or batch point lookup.
  Point(PointGetExec),
  /// Two-stage index lookup.
  IndexLookUp(IndexLookUpExec),
  /// `TABLESAMPLE` over one table or selected regions.
  Sample(TableSampleExec),
  /// Virtual `pg_catalog` / billing relation.
  Virtual(SysScanExec),
  /// Cold-tier segment reader.
  #[cfg(feature = "cold_tier")]
  Cold(ColdSegmentReader),
}

impl ScanExec {
  /// Pulls one batch.
  pub async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    match self {
      Self::Dag(exec) => box_dag(exec, ctx).await,
      Self::Table(exec) => box_table(exec, ctx).await,
      Self::Point(exec) => box_point(exec, ctx).await,
      Self::IndexLookUp(exec) => box_index_lookup(exec, ctx).await,
      Self::Sample(exec) => box_sample(exec, ctx).await,
      Self::Virtual(exec) => box_virtual(exec, ctx).await,
      #[cfg(feature = "cold_tier")]
      Self::Cold(exec) => box_cold(exec, ctx).await,
    }
  }

  /// Rejects a cold-tier scan when the feature is not compiled.
  pub fn cold_unavailable() -> Error {
    Error::Unsupported("cold tier is not compiled into this build")
  }
}

/// Boxes one scan pull so the enum dispatch keeps a small debug stack frame.
///
/// The debug-profile future of a table or DAG scan spans several hundred
/// kilobytes; constructing it directly inside `ScanExec::next_chunk` reserves
/// that much stack per poll. The helper builds and boxes the future on its own
/// transient frame, so the dispatch state machine only stores a pointer.
#[inline(never)]
fn box_dag<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut TiKvDagExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_table<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut TableScanExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_point<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut PointGetExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_index_lookup<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut IndexLookUpExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_sample<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut TableSampleExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_virtual<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut SysScanExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[cfg(feature = "cold_tier")]
#[inline(never)]
fn box_cold<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut ColdSegmentReader,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

impl ExecutorMeta for Box<ScanExec> {
  fn name(&self) -> &'static str {
    (**self).name()
  }

  fn out_ty(&self) -> &[SqlType] {
    (**self).out_ty()
  }
}

impl ExecutorMeta for ScanExec {
  fn name(&self) -> &'static str {
    match self {
      Self::Dag(_) => "TiKvDag",
      Self::Table(_) => "TableScan",
      Self::Point(_) => "PointGet",
      Self::IndexLookUp(_) => "IndexLookUp",
      Self::Sample(_) => "TableSample",
      Self::Virtual(_) => "VirtualSys",
      #[cfg(feature = "cold_tier")]
      Self::Cold(_) => "ColdSegment",
    }
  }

  fn out_ty(&self) -> &[SqlType] {
    match self {
      Self::Dag(exec) => &exec.out_ty,
      Self::Table(exec) => &exec.out_ty,
      Self::Point(exec) => &exec.out_ty,
      Self::IndexLookUp(exec) => &exec.out_ty,
      Self::Sample(exec) => &exec.out_ty,
      Self::Virtual(exec) => &exec.out_ty,
      #[cfg(feature = "cold_tier")]
      Self::Cold(exec) => &exec.out_ty,
    }
  }
}

/// TiKV coprocessor DAG pull.
///
/// One request is one page. Rows beyond [`DEFAULT_CHUNK_ROW_CNT`] are buffered
/// and emitted batch by batch, while a full page continues the same range from
/// the last handle and grows the [`PagingRamp`]. A response that cannot expose
/// a resume key advances to the next configured range.
pub struct TiKvDagExec {
  client: Rc<CoprClient<KvBackend>>,
  cop_cache: bool,
  read_mode: ReadMode,
  busy_threshold_ms: u32,
  plan: DagPlan,
  range_li: Vec<KeyPair>,
  range_index: usize,
  cursor: Vec<u8>,
  start_ts: u64,
  out_ty: Vec<SqlType>,
  field_li: Vec<FieldType>,
  default_li: Vec<Option<OwnedDatum>>,
  epoch: Option<EpochSource>,
  pending: Vec<DataRow>,
  paging: PagingRamp,
  done: bool,
}

impl TiKvDagExec {
  /// Creates a DAG executor over one keyspace range.
  pub fn new(
    backend: KvBackend,
    plan: DagPlan,
    begin: Vec<u8>,
    end: Vec<u8>,
    start_ts: u64,
    out_ty: Vec<SqlType>,
  ) -> Self {
    let field_li = out_ty.iter().map(|ty| field_type(*ty)).collect();
    let default_li = vec![None; out_ty.len()];
    Self {
      client: Rc::new(CoprClient::new(backend)),
      cop_cache: false,
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      plan,
      range_li: vec![(begin.clone(), end)],
      range_index: 0,
      cursor: begin,
      start_ts,
      out_ty,
      field_li,
      default_li,
      epoch: None,
      pending: Vec::new(),
      paging: PagingRamp::new(64, 1024),
      done: false,
    }
  }

  /// Shares a pre-built coprocessor client across queries on this core.
  pub fn with_client(mut self, client: Rc<CoprClient<KvBackend>>) -> Self {
    self.client = client;
    self
  }

  /// Enables TiKV server-side coprocessor response caching when `enabled` is true.
  pub const fn with_cop_cache(mut self, enabled: bool) -> Self {
    self.cop_cache = enabled;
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

  /// Supplies catalog defaults for historical columns missing at the tail.
  pub fn with_default_li(mut self, default_li: Vec<Option<OwnedDatum>>) -> Self {
    self.default_li = default_li;
    self
  }

  /// Registers the SSI predicate epoch of the scanned table.
  pub fn with_epoch(
    mut self,
    txn: Rc<Mutex<SqlTxn>>,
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

  async fn track_epoch<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let Some((txn, phys_table_id, scope_id)) = &self.epoch else {
      return Ok(());
    };
    let mut txn = ctx.race(txn.lock()).await?;
    ctx
      .race(txn.track_epoch(*phys_table_id, *scope_id))
      .await?
      .map_err(Error::Store)?;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    loop {
      if !self.pending.is_empty() {
        return Ok(Some(self.drain_pending()?));
      }
      if self.done || self.range_index >= self.range_li.len() {
        return Ok(None);
      }
      ctx.checkpoint().await?;
      self.track_epoch(ctx).await?;
      let begin = self.cursor.clone();
      let end = self.range_end();
      let budget: TimeoutBudget = ctx.budget;
      let run = CoprRun {
        plan: &self.plan,
        begin: &begin,
        end: &end,
        start_ts: self.start_ts,
        opt: CoprOpt {
          is_cache_enabled: self.cop_cache,
          paging_size: self.paging.size(),
          read_mode: self.read_mode,
          busy_threshold_ms: self.busy_threshold_ms,
          ..CoprOpt::new()
        },
        out_field_li: self.field_li.clone(),
        budget,
        now: Instant::now(),
      };
      let batch = ctx
        .race(self.client.execute(run))
        .await?
        .map_err(Error::Kv)?;
      ctx.usage.record_rpc(batch.usage, Some("external"));
      if batch.row_li.is_empty() {
        self.advance_range();
        continue;
      }
      let page_row_cnt = batch.row_li.len();
      self.pending = copr_row_li_of(&batch.row_li, &self.out_ty, &self.default_li);
      let page_size = self.paging.size();
      if page_size != 0 && page_row_cnt as u64 >= page_size {
        let last = batch.row_li.last().map(|row| row.handle.clone());
        match last.as_deref().and_then(|handle| resume_key(handle, &end)) {
          Some(next) if next > begin && next <= end => {
            self.cursor = next;
            self.paging.grow();
          }
          _ => self.advance_range(),
        }
      } else {
        self.advance_range();
      }
    }
  }

  fn drain_pending(&mut self) -> Result<DataChunk> {
    let take = self.pending.len().min(DEFAULT_CHUNK_ROW_CNT);
    let row_li: Vec<DataRow> = self.pending.drain(..take).collect();
    DataChunk::from_row_li(self.out_ty.clone(), row_li)
  }
}

/// Resume key of the next page, or `None` when the handle is unusable.
fn resume_key(handle: &[u8], end: &[u8]) -> Option<Vec<u8>> {
  if handle.is_empty() {
    return None;
  }
  let mut next = handle.to_vec();
  next.push(0);
  if !end.is_empty() && next.as_slice() > end {
    return None;
  }
  Some(next)
}

/// Decodes one encoded `SelectResponse`, covering `TypeDefault` and
/// `TypeChunk` payloads through the shared TiKV decoder.
pub fn decode_response(
  data: &[u8],
  field_li: &[FieldType],
  out_ty: &[SqlType],
) -> Result<Vec<DataRow>> {
  decode_response_with_default(data, field_li, out_ty, &[])
}

/// Decodes one response while backfilling missing trailing columns from the
/// catalog defaults of a wide table.
pub fn decode_response_with_default(
  data: &[u8],
  field_li: &[FieldType],
  out_ty: &[SqlType],
  default_li: &[Option<OwnedDatum>],
) -> Result<Vec<DataRow>> {
  let mut row_li = Vec::new();
  decode_select(&mut row_li, data, field_li).map_err(Error::Kv)?;
  Ok(copr_row_li_of(&row_li, out_ty, default_li))
}

/// Converts decoded coprocessor rows into executor rows.
///
/// A historical column that the DAG did not project keeps its catalog
/// `default_val`; only a column with no default falls back to SQL `NULL`.
fn copr_row_li_of(
  row_li: &[CoprRow],
  out_ty: &[SqlType],
  default_li: &[Option<OwnedDatum>],
) -> Vec<DataRow> {
  let mut out = Vec::with_capacity(row_li.len());
  for row in row_li {
    let mut value_li = Vec::with_capacity(out_ty.len().max(row.col_li.len()));
    for (index, ty) in out_ty.iter().enumerate() {
      let value = row.col_li.get(index).map_or_else(
        || {
          default_li
            .get(index)
            .and_then(Option::clone)
            .unwrap_or(OwnedDatum::Null)
        },
        |value| copr_value(value, *ty),
      );
      value_li.push(value);
    }
    out.push(value_li);
  }
  out
}

/// Converts one TiKV coprocessor value into the declared SQL type.
fn copr_value(value: &CoprValue, ty: SqlType) -> OwnedDatum {
  match value {
    CoprValue::Null => OwnedDatum::Null,
    CoprValue::Int(raw) => copr_int(*raw, ty),
    CoprValue::Uint(raw) => match ty {
      SqlType::Int8 => OwnedDatum::Int8(i64::try_from(*raw).unwrap_or(i64::MAX)),
      _ => OwnedDatum::Uint8(*raw),
    },
    CoprValue::Float(raw) => match ty {
      SqlType::Float4 => OwnedDatum::Float4(*raw as f32),
      SqlType::Numeric | SqlType::Money => numeric_from_text(&raw.to_string()),
      ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
      _ => OwnedDatum::Float8(*raw),
    },
    CoprValue::Bytea(raw) => OwnedDatum::Bytea(raw.clone().into()),
    CoprValue::Text(raw) => copr_text(raw, ty),
    CoprValue::Vector(raw) => OwnedDatum::Vector(raw.clone()),
    CoprValue::Decimal(raw) => match copr_decimal(raw) {
      Some(decimal) => OwnedDatum::Numeric(PgNumeric::finite(decimal)),
      None => OwnedDatum::Null,
    },
  }
}

fn copr_int(raw: i64, ty: SqlType) -> OwnedDatum {
  match ty {
    SqlType::Bool => OwnedDatum::Bool(raw != 0),
    SqlType::Int2 => {
      OwnedDatum::Int2(i16::try_from(raw).unwrap_or(if raw < 0 { i16::MIN } else { i16::MAX }))
    }
    SqlType::Int4 => {
      OwnedDatum::Int4(i32::try_from(raw).unwrap_or(if raw < 0 { i32::MIN } else { i32::MAX }))
    }
    SqlType::Uint1 => {
      OwnedDatum::Uint1(u8::try_from(raw).unwrap_or(if raw < 0 { u8::MIN } else { u8::MAX }))
    }
    SqlType::Uint2 => {
      OwnedDatum::Uint2(u16::try_from(raw).unwrap_or(if raw < 0 { u16::MIN } else { u16::MAX }))
    }
    SqlType::Uint4 => {
      OwnedDatum::Uint4(u32::try_from(raw).unwrap_or(if raw < 0 { u32::MIN } else { u32::MAX }))
    }
    SqlType::Uint8 | SqlType::Xid | SqlType::Cid => {
      OwnedDatum::Uint8(u64::try_from(raw).unwrap_or_default())
    }
    SqlType::Int128 => OwnedDatum::Int128(i128::from(raw)),
    SqlType::Uint128 => OwnedDatum::Uint128(u128::try_from(raw).unwrap_or_default()),
    SqlType::Oid => OwnedDatum::Oid(u32::try_from(raw).unwrap_or_default()),
    SqlType::Float4 => OwnedDatum::Float4(raw as f32),
    SqlType::Float8 => OwnedDatum::Float8(raw as f64),
    SqlType::Numeric | SqlType::Money => numeric_from_text(&raw.to_string()),
    SqlType::Date => {
      OwnedDatum::Date(i32::try_from(raw).unwrap_or(if raw < 0 { i32::MIN } else { i32::MAX }))
    }
    SqlType::Time => OwnedDatum::Time(raw),
    SqlType::Timestamp | SqlType::TimestampTz => {
      Timestamp::from_microsecond(raw).map_or(OwnedDatum::Null, OwnedDatum::Timestamp)
    }
    SqlType::Interval => OwnedDatum::Interval(anydb_base::PgInterval {
      month: 0,
      day: 0,
      micro: raw,
    }),
    SqlType::Uuid => OwnedDatum::Text(raw.to_string().into()),
    SqlType::Jsonb => OwnedDatum::Jsonb(raw.to_string().into_bytes().into()),
    ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
    _ => OwnedDatum::Int8(raw),
  }
}

/// Whether the declared type is represented as PostgreSQL text.
fn is_text_ty(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Char
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Unknown
  )
}

fn copr_text(raw: &str, ty: SqlType) -> OwnedDatum {
  match ty {
    SqlType::Bool => OwnedDatum::Bool(matches!(
      raw.to_ascii_lowercase().as_str(),
      "t" | "true" | "1"
    )),
    SqlType::Bytea => OwnedDatum::Bytea(raw.as_bytes().to_vec().into()),
    SqlType::Jsonb | SqlType::Json => OwnedDatum::Jsonb(raw.as_bytes().to_vec().into()),
    SqlType::Uuid => raw.parse().map_or_else(
      |_| OwnedDatum::Text(raw.to_owned().into()),
      OwnedDatum::Uuid,
    ),
    SqlType::Inet | SqlType::Cidr => raw.parse().map_or_else(
      |_| OwnedDatum::Text(raw.to_owned().into()),
      OwnedDatum::Inet,
    ),
    SqlType::Numeric | SqlType::Money => numeric_from_text(raw),
    _ => OwnedDatum::Text(raw.to_owned().into()),
  }
}

fn numeric_from_text(raw: &str) -> OwnedDatum {
  match raw.parse::<bigdecimal::BigDecimal>() {
    Ok(decimal) => OwnedDatum::Numeric(PgNumeric::finite(decimal)),
    Err(_) => OwnedDatum::Null,
  }
}

/// TiKV `MyDecimal` comparable payload: `[precision, fraction]` followed by
/// big-endian 9-digit words with the sign bit folded into the first byte.
fn copr_decimal(raw: &[u8]) -> Option<bigdecimal::BigDecimal> {
  const DIGITS_PER_WORD: usize = 9;
  const DIG_2_BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
  let precision = *raw.first()?;
  let fraction = *raw.get(1)?;
  if precision < fraction {
    return None;
  }
  let int_cnt = usize::from(precision - fraction);
  let frac_cnt = usize::from(fraction);
  let payload = raw.get(2..)?;
  let mask = if payload.first()? & 0x80 > 0 {
    0
  } else {
    u32::MAX
  };
  let negative = mask != 0;
  let mut pos = 0usize;
  let mut first = true;
  let int_word_cnt = int_cnt / DIGITS_PER_WORD;
  let leading_digits = int_cnt % DIGITS_PER_WORD;
  let frac_word_cnt = frac_cnt / DIGITS_PER_WORD;
  let trailing_digits = frac_cnt % DIGITS_PER_WORD;
  let mut int_text = String::new();
  if leading_digits > 0 {
    let value =
      read_decimal_word(payload, &mut pos, DIG_2_BYTES[leading_digits], &mut first)? ^ mask;
    int_text.push_str(&format!("{value:0width$}", width = leading_digits));
  }
  for _ in 0..int_word_cnt {
    let value = read_decimal_word(payload, &mut pos, 4, &mut first)? ^ mask;
    if value > 999_999_999 {
      return None;
    }
    int_text.push_str(&format!("{value:09}"));
  }
  let int_text = int_text.trim_start_matches('0');
  let int_text = if int_text.is_empty() { "0" } else { int_text };
  let mut frac_text = String::new();
  for _ in 0..frac_word_cnt {
    let value = read_decimal_word(payload, &mut pos, 4, &mut first)? ^ mask;
    if value > 999_999_999 {
      return None;
    }
    frac_text.push_str(&format!("{value:09}"));
  }
  if trailing_digits > 0 {
    let value =
      read_decimal_word(payload, &mut pos, DIG_2_BYTES[trailing_digits], &mut first)? ^ mask;
    let scaled = value.checked_mul(10u32.pow(9 - trailing_digits as u32))?;
    if scaled > 999_999_999 {
      return None;
    }
    frac_text.push_str(&format!("{scaled:09}"));
  }
  frac_text.truncate(frac_cnt);
  let text = if frac_cnt == 0 || frac_text.is_empty() {
    int_text.to_owned()
  } else {
    format!("{int_text}.{frac_text}")
  };
  let text = if negative && text != "0" {
    format!("-{text}")
  } else {
    text
  };
  text.parse().ok()
}

fn read_decimal_word(raw: &[u8], pos: &mut usize, size: usize, first: &mut bool) -> Option<u32> {
  let buf = raw.get(*pos..pos.checked_add(size)?)?;
  let mut head = buf[0];
  if *first {
    head ^= 0x80;
    *first = false;
  }
  let value = match size {
    1 => i32::from(head as i8) as u32,
    2 => ((i32::from(head as i8) << 8) + i32::from(buf[1])) as u32,
    3 => {
      if head & 128 > 0 {
        (255 << 24) | (u32::from(head) << 16) | (u32::from(buf[1]) << 8) | u32::from(buf[2])
      } else {
        (u32::from(head) << 16) | (u32::from(buf[1]) << 8) | u32::from(buf[2])
      }
    }
    4 => {
      ((i32::from(head as i8) << 24)
        + (i32::from(buf[1]) << 16)
        + (i32::from(buf[2]) << 8)
        + i32::from(buf[3])) as u32
    }
    _ => return None,
  };
  *pos += size;
  Some(value)
}

/// Direct point or batch point lookup with residual filtering and row locks.
pub struct PointGetExec {
  store: TableStore,
  txn: Rc<Mutex<SqlTxn>>,
  handle_li: Vec<Handle>,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  sys_col_li: Vec<SystemColumn>,
  residual: Option<Predicate>,
  lock: Option<(LockStrength, LockWaitPolicy)>,
  done: bool,
}

impl PointGetExec {
  /// Creates a point lookup.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    handle_li: Vec<Handle>,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      store,
      txn,
      handle_li,
      projection,
      out_ty,
      sys_col_li: Vec::new(),
      residual: None,
      lock: None,
      done: false,
    }
  }

  /// Appends implicit PostgreSQL system columns after the user projection.
  pub fn with_sys_col_li(mut self, sys_col_li: Vec<SystemColumn>) -> Self {
    self.sys_col_li = sys_col_li;
    self
  }

  /// Attaches a residual selection that must still be applied locally.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Requests `FOR UPDATE` / `FOR SHARE` style pessimistic locks.
  pub fn with_lock(mut self, strength: LockStrength, policy: LockWaitPolicy) -> Self {
    self.lock = Some((strength, policy));
    self
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    ctx.checkpoint().await?;
    self.done = true;
    if let Some((strength, policy)) = self.lock {
      let key_li: Vec<Vec<u8>> = self
        .handle_li
        .iter()
        .map(|handle| self.store.row_key(handle))
        .collect();
      let mut txn = ctx.race(self.txn.lock()).await?;
      let is_rc = txn.isolation().is_read_committed();
      if policy == LockWaitPolicy::SkipLocked || is_rc {
        let meta = self.store.meta();
        let phys_table_id = meta.phys_table_id;
        let scope_id = meta.scope_id;
        if txn.isolation().is_serializable() {
          ctx
            .race(txn.track_epoch(phys_table_id, scope_id))
            .await?
            .map_err(Error::Store)?;
        }
        let decode_spec = LockedDecodeSpec {
          store: &self.store,
          projection: &self.projection,
          sys_col_li: &self.sys_col_li,
          residual: self.residual.as_ref(),
          start_ts: txn.start_ts(),
        };
        let mut row_li = Vec::with_capacity(self.handle_li.len());
        for (idx, key) in key_li.iter().enumerate() {
          let Some(raw) = ctx
            .race(txn.get_for_update(key, strength, policy))
            .await?
            .map_err(Error::Store)?
          else {
            continue;
          };
          if let Some(row) = decode_and_filter_row(&decode_spec, &raw, idx)? {
            row_li.push(row);
          }
        }
        return if row_li.is_empty() {
          Ok(None)
        } else {
          Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
        };
      }
      ctx
        .race(txn.lock_key_li(&key_li, strength, policy))
        .await?
        .map_err(Error::Store)?;
    }
    let meta = self.store.meta();
    let oid = meta.pg_oid;
    let phys_table_id = meta.phys_table_id;
    let scope_id = meta.scope_id;
    let (value_li, start_ts) = {
      let mut txn = ctx.race(self.txn.lock()).await?;
      if txn.isolation().is_serializable() {
        ctx
          .race(txn.track_epoch(phys_table_id, scope_id))
          .await?
          .map_err(Error::Store)?;
      }
      let ts = txn.start_ts();
      let rows = if let [single] = self.handle_li.as_slice() {
        let single_opt = ctx
          .race(
            self
              .store
              .get_projected_row(&mut txn, single, &self.projection),
          )
          .await?
          .map_err(Error::Store)?;
        single_opt.map_or_else(Vec::new, |row| vec![Some(row)])
      } else {
        ctx
          .race(
            self
              .store
              .batch_get_projected_rows(&mut txn, &self.handle_li, &self.projection),
          )
          .await?
          .map_err(Error::Store)?
      };
      (rows, ts)
    };
    let mut row_li = Vec::with_capacity(value_li.len());
    for (idx, mut row) in value_li.into_iter().flatten().enumerate() {
      append_sys_cols(&mut row, &self.sys_col_li, oid, start_ts, idx);
      if let Some(residual) = &self.residual
        && !residual.matches_in(&row, ctx)?
      {
        continue;
      }
      row_li.push(row);
    }
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

fn append_sys_cols(
  row: &mut Vec<OwnedDatum>,
  sys_col_li: &[SystemColumn],
  oid: u32,
  start_ts: u64,
  row_idx: usize,
) {
  for sys in sys_col_li {
    row.push(match sys {
      SystemColumn::TableOid => OwnedDatum::Oid(oid),
      SystemColumn::Xmin => OwnedDatum::Int8(i64::try_from(start_ts).unwrap_or(i64::MAX)),
      SystemColumn::Ctid => OwnedDatum::Text(format!("(0,{})", row_idx + 1).into()),
    });
  }
}

/// Projects stored columns in `projection` order without cloning when possible.
pub(crate) fn project_row_owned(
  value_li: Vec<(ColId, OwnedDatum)>,
  projection: &[ColId],
) -> DataRow {
  if value_li.len() == projection.len()
    && value_li
      .iter()
      .map(|(id, _)| *id)
      .eq(projection.iter().copied())
  {
    return value_li.into_iter().map(|(_, value)| value).collect();
  }
  let mut out = Vec::with_capacity(projection.len());
  for col in projection {
    let found = value_li
      .iter()
      .find(|(id, _)| id == col)
      .map_or(OwnedDatum::Null, |(_, value)| value.clone());
    out.push(found);
  }
  out
}

/// Projects stored columns in `projection` order.
///
/// `TableStore` returns decoded values in projection order, so the common
/// positional case is one linear pass; the lookup fallback only runs for a
/// caller that mixed in extra columns.
pub fn project_row(value_li: &[(ColId, OwnedDatum)], projection: &[ColId]) -> DataRow {
  if value_li.len() == projection.len() && value_li.iter().map(|(id, _)| id).eq(projection.iter()) {
    return value_li.iter().map(|(_, value)| value.clone()).collect();
  }
  let mut out = Vec::with_capacity(projection.len());
  for col in projection {
    let value = value_li
      .iter()
      .find(|(id, _)| id == col)
      .map_or(OwnedDatum::Null, |(_, value)| value.clone());
    out.push(value);
  }
  out
}

/// Extracts active declared primary-key column identifiers from `meta`.
pub fn pk_col_li(meta: &TableMeta) -> Option<&[ColId]> {
  meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map(|constraint| constraint.col_li.as_slice())
    .filter(|col_li| {
      !col_li.is_empty()
        && col_li
          .iter()
          .all(|cid| meta.column(*cid).is_some_and(|col| !col.dropped))
    })
}

/// Converts any integer [`OwnedDatum`] into signed 64-bit integer when exact.
pub fn datum_to_i64(val: &OwnedDatum) -> Option<i64> {
  match val {
    OwnedDatum::Int1(v) => Some(i64::from(*v)),
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    OwnedDatum::Uint1(v) => Some(i64::from(*v)),
    OwnedDatum::Uint2(v) => Some(i64::from(*v)),
    OwnedDatum::Uint4(v) => Some(i64::from(*v)),
    OwnedDatum::Uint8(v) => i64::try_from(*v).ok(),
    _ => None,
  }
}

/// Converts a single-column handle datum into its storage [`Handle`].
pub fn handle_of_datum(value: &OwnedDatum) -> Handle {
  if let Some(num) = datum_to_i64(value) {
    return Handle::Int(num);
  }
  let mut bytes = datum_text(value).into_bytes();
  if bytes.len() < 4 {
    let orig_len = u8::try_from(bytes.len()).unwrap_or(0);
    bytes.resize(8, 0);
    bytes.push(orig_len);
  }
  Handle::Common(bytes)
}

/// Encodes one column value into memcomparable key bytes matching `col_ty`.
pub fn encode_pk_col_bytes(val: &OwnedDatum, col_ty: SqlType, out: &mut IndexKeyBuf) -> Option<()> {
  if val.is_null() {
    return encode_key_col_into(Datum::Null, out).ok();
  }
  let raw_datum = val.as_datum();
  let coerced = match col_ty {
    SqlType::Bool => match datum_to_i64(val) {
      Some(v) => Datum::Bool(v != 0),
      None => raw_datum,
    },
    SqlType::Float4 | SqlType::Float8 => match raw_datum {
      Datum::Float4(v) => Datum::Float8(f64::from(v)),
      Datum::Int1(v) => Datum::Float8(f64::from(v)),
      Datum::Int2(v) => Datum::Float8(f64::from(v)),
      Datum::Int4(v) => Datum::Float8(f64::from(v)),
      Datum::Int8(v) => Datum::Float8(v as f64),
      _ => raw_datum,
    },
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Oid => {
      match datum_to_i64(val) {
        Some(v) if v >= 0 => Datum::Uint8(v as u64),
        _ => raw_datum,
      }
    }
    SqlType::Date => match raw_datum {
      Datum::Int4(v) => Datum::Date(v),
      _ => raw_datum,
    },
    _ => raw_datum,
  };
  if encode_key_col_into(coerced, out).is_ok() {
    return Some(());
  }
  let text = datum_text(val);
  encode_key_col_into(Datum::Bytea(text.as_bytes()), out).ok()
}

/// Encodes an already-ordered primary-key tuple (aligning 1-to-1 with `pk_col_li(meta)`)
/// into a storage [`Handle`], or `None` if `meta` has no primary key or any component is invalid.
pub fn encode_pk_handle_ordered(meta: &TableMeta, vals: &[&OwnedDatum]) -> Option<Handle> {
  let pk_li = pk_col_li(meta)?;
  if vals.len() != pk_li.len() {
    return None;
  }
  if let [single] = vals {
    if single.is_null() {
      return None;
    }
    return Some(handle_of_datum(single));
  }
  let mut buf = IndexKeyBuf::with_capacity(pk_li.len() * 12);
  for (&cid, &val) in pk_li.iter().zip(vals) {
    let col_ty = meta.column(cid).map_or(SqlType::Unknown, |col| col.pg_type);
    encode_pk_col_bytes(val, col_ty, &mut buf)?;
  }
  if buf.len() == 8 {
    buf.push(0xff);
  }
  Some(Handle::Common(buf.into_vec()))
}

/// Streaming index side of a two-stage lookup.
struct IndexSide {
  spec: IndexSpec,
  start: Vec<u8>,
  stop: Vec<u8>,
  reverse: bool,
  seen: HashSet<Vec<u8>>,
  page_size: usize,
  max_page_size: usize,
  done: bool,
}

/// Two-stage index lookup: sorted handles feed a bounded `batch_get`.
///
/// The index side can either receive an already materialized handle list or
/// stream key-only index pages itself. Streamed pages ramp their size, dedupe
/// handles in first-seen order and yield one bounded table batch per pull, so a
/// large index never materializes every handle before the first row appears.
pub struct IndexLookUpExec {
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  handle_li: Vec<Handle>,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  residual: Option<Predicate>,
  batch_size: usize,
  limit: Option<u32>,
  emitted: usize,
  cursor: usize,
  index: Option<Box<IndexSide>>,
  pending: Vec<Handle>,
}

impl IndexLookUpExec {
  /// Creates the two-stage executor over a materialized handle list.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    handle_li: Vec<Handle>,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      store: Box::new(store),
      txn,
      handle_li,
      projection,
      out_ty,
      residual: None,
      batch_size: 256,
      limit: None,
      emitted: 0,
      cursor: 0,
      index: None,
      pending: Vec::new(),
    }
  }

  /// Creates the two-stage executor driven by a streaming index scan.
  pub fn from_index(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    index: IndexMeta,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Result<Self> {
    let meta = store.meta();
    let slot_col_li = store.full_projection();
    let magic = EXPR_MAGIC.to_le_bytes();
    let pred = match index.pred_raw.as_deref() {
      Some(raw) if raw.starts_with(&magic) => Some(compile_expr(raw, slot_col_li.clone())?),
      _ => None,
    };
    let expr = match index.expr_raw.as_deref() {
      Some(raw) if raw.starts_with(&magic) => Some(compile_expr(raw, slot_col_li)?),
      _ => None,
    };
    let spec = IndexSpec::from_meta(
      meta.tenant_id,
      meta.phys_table_id,
      meta.scope_id,
      &index,
      pred,
      expr,
    )?;
    let (start, stop) = key_range_pair(&store.index_range(&index)?);
    Ok(Self {
      store: Box::new(store),
      txn,
      handle_li: Vec::new(),
      projection,
      out_ty,
      residual: None,
      batch_size: 256,
      limit: None,
      emitted: 0,
      cursor: 0,
      index: Some(Box::new(IndexSide {
        spec,
        start,
        stop,
        reverse: false,
        seen: HashSet::default(),
        page_size: 64,
        max_page_size: 1024,
        done: false,
      })),
      pending: Vec::new(),
    })
  }

  /// Restricts the streaming index scan to `[start, stop)` within its prefix.
  pub fn with_range(mut self, start: Vec<u8>, stop: Vec<u8>) -> Self {
    if let Some(index) = &mut self.index {
      index.start = index.start.clone().max(start);
      if !stop.is_empty() && (index.stop.is_empty() || stop < index.stop) {
        index.stop = stop;
      }
      if !index.stop.is_empty() && index.start >= index.stop {
        index.done = true;
      }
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

  /// Caps total emitted rows for pushed `LIMIT` queries.
  pub fn with_limit(mut self, limit: u32) -> Self {
    self.limit = Some(limit.max(1));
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

  /// Sets the initial and maximum index page sizes.
  pub fn with_index_page(mut self, page_size: usize, max_page_size: usize) -> Self {
    if let Some(index) = &mut self.index {
      index.page_size = page_size.max(1);
      index.max_page_size = max_page_size.max(index.page_size);
    }
    self
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      if let Some(limit) = self.limit
        && self.emitted >= limit as usize
      {
        return Ok(None);
      }
      self.fill_pending(ctx).await?;
      if self.pending.is_empty() {
        return Ok(None);
      }
      let mut take = self.pending.len().min(self.batch_size.max(1));
      if self.residual.is_none()
        && let Some(limit) = self.limit
      {
        take = take.min((limit as usize).saturating_sub(self.emitted));
      }
      let handle_li: Vec<Handle> = self.pending.drain(..take).collect();
      let meta = self.store.meta();
      let value_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(txn.track_epoch(meta.phys_table_id, meta.scope_id))
          .await?
          .map_err(Error::Store)?;
        ctx
          .race(
            self
              .store
              .batch_get_projected_rows(&mut txn, &handle_li, &self.projection),
          )
          .await?
          .map_err(Error::Store)?
      };
      let mut row_li = Vec::with_capacity(value_li.len());
      for row in value_li.into_iter().flatten() {
        if let Some(residual) = &self.residual
          && !residual.matches_in(&row, ctx)?
        {
          continue;
        }
        row_li.push(row);
        if let Some(limit) = self.limit
          && self.emitted.saturating_add(row_li.len()) >= limit as usize
        {
          break;
        }
      }
      if row_li.is_empty() {
        continue;
      }
      self.emitted = self.emitted.saturating_add(row_li.len());
      return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
    }
  }

  /// Refills the pending handle buffer, either from the preloaded list or from
  /// the streaming index side.
  async fn fill_pending<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    if self.index.is_none() {
      if self.pending.is_empty() && self.cursor < self.handle_li.len() {
        let end = (self.cursor + self.batch_size.max(1)).min(self.handle_li.len());
        self
          .pending
          .extend_from_slice(&self.handle_li[self.cursor..end]);
        self.cursor = end;
      }
      return Ok(());
    }
    if !self.pending.is_empty() {
      return Ok(());
    }
    let Some(index) = &mut self.index else {
      return Ok(());
    };
    while self.pending.is_empty() && !index.done {
      ctx.checkpoint().await?;
      if !index.stop.is_empty() && index.start >= index.stop {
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
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(txn.track_epoch(meta.phys_table_id, meta.scope_id))
          .await?
          .map_err(Error::Store)?;
        let lim = u32::try_from(page_size).unwrap_or(u32::MAX);
        if index.reverse {
          ctx
            .race(txn.scan_reverse(&index.start, &index.stop, lim))
            .await?
            .map_err(Error::Store)?
        } else {
          ctx
            .race(txn.scan(&index.start, &index.stop, lim))
            .await?
            .map_err(Error::Store)?
        }
      };
      let Some((last_key, _)) = pair_li.last() else {
        index.done = true;
        break;
      };
      let last_key = last_key.clone();
      for (key, value) in pair_li {
        let entry = IndexEntry { key, value };
        let decoded = index.spec.decode(&entry)?;
        let handle = decoded.handle;
        let key = handle.encode_handle();
        if index.seen.insert(key) {
          self.pending.push(handle);
        }
      }
      if index.reverse {
        if last_key <= index.start || (!index.stop.is_empty() && last_key >= index.stop) {
          index.done = true;
        } else {
          index.stop = last_key;
        }
      } else {
        let mut next = last_key;
        next.push(0);
        if next <= index.start || (!index.stop.is_empty() && next >= index.stop) {
          index.done = true;
        } else {
          index.start = next;
        }
      }
      index.page_size = (index.page_size.saturating_mul(2)).min(index.max_page_size);
    }
    Ok(())
  }
}

/// Sampling mode of [`TableSampleExec`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SampleMethod {
  /// One row per storage region.
  Regions,
  /// Per-row Bernoulli sampling at the given rate.
  Bernoulli(f64),
  /// Whole-region sampling at the given rate.
  System(f64),
}

/// `TABLESAMPLE` executor.
///
/// TiKV 9 has no `TypeTableSample` DAG operator, so the executor splits the
/// table range on cached region boundaries. `REGIONS()` reads one row per
/// region; `BERNOULLI` filters individual rows and `SYSTEM` selects whole
/// regions deterministically from their start key.
pub struct TableSampleExec {
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  method: SampleMethod,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  residual: Option<Predicate>,
  range_li: Vec<KeyPair>,
  range_index: usize,
  page_start: Vec<u8>,
  cached_region: bool,
  initialized: bool,
}

impl TableSampleExec {
  /// Creates the sampling executor.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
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
    ctx: &mut ExecContext<D, P>,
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

impl ExecutorMeta for TableSampleExec {
  fn name(&self) -> &'static str {
    "TableSample"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Alias matching the operator name used by the planner.
pub type TableSampleExecutor = TableSampleExec;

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

/// Virtual system view scan, materialized from rows the dialect provider
/// already produced.
///
/// The scan itself is provider-agnostic: materialization, session clamping and
/// relation resolution belong to the linked [`SysViewProviderSpi`].
pub struct SysScanExec {
  out_ty: Vec<SqlType>,
  row_li: Vec<DataRow>,
  cursor: usize,
}

impl SysScanExec {
  /// Wraps materialized rows of one virtual relation.
  pub fn new<P: SysViewProviderSpi>(
    _oid: u32,
    row_li: Vec<DataRow>,
    out_ty: Vec<SqlType>,
  ) -> Result<Self> {
    Ok(Self {
      out_ty,
      row_li,
      cursor: 0,
    })
  }

  /// Wraps materialized rows of a billing view, rejecting other relations.
  pub fn billing<P: SysViewProviderSpi>(
    oid: u32,
    row_li: Vec<DataRow>,
    out_ty: Vec<SqlType>,
  ) -> Result<Self> {
    if !P::is_billing_view(oid) {
      return Err(Error::Unsupported("relation is not a billing view"));
    }
    Self::new::<P>(oid, row_li, out_ty)
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.cursor >= self.row_li.len() {
      return Ok(None);
    }
    ctx.checkpoint().await?;
    let end = (self.cursor + DEFAULT_CHUNK_ROW_CNT).min(self.row_li.len());
    let mut row_li = Vec::with_capacity(end - self.cursor);
    for row in &self.row_li[self.cursor..end] {
      row_li.push(row.clone());
    }
    self.cursor = end;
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

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.cursor >= self.row_li.len() {
      return Ok(None);
    }
    ctx.checkpoint().await?;
    let end = (self.cursor + DEFAULT_CHUNK_ROW_CNT).min(self.row_li.len());
    let row_li = self.row_li[self.cursor..end].to_vec();
    self.cursor = end;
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

/// Keeps the plan type reachable for callers that build DAG plans.
pub fn plan_ref(plan: &PlanIr) -> PlanIr {
  plan.clone()
}

/// Default upper bound on rows scanned from one partition store per pull.
const TABLE_SCAN_LIMIT: u32 = 1_000_000;

/// Key-range bounds pair for [`TableScanExec::with_range_li`].
pub type TableRangeLi = Vec<(Option<Vec<u8>>, Option<Vec<u8>>)>;

/// Extracted components of an unbounded plain [`TableScanExec`].
pub type PlainScanParts = (
  TableStore,
  Rc<Mutex<SqlTxn>>,
  Vec<ColId>,
  Option<Predicate>,
  Vec<SqlType>,
);

/// Transactional table scan backed by `TableStore` and [`SqlTxn`].
///
/// Works identically against both mock clusters and real TiKV, always merges
/// uncommitted [`SqlTxn`] overlay writes, and supports scanning across a list
/// of child partition stores or multiple key ranges in order.
pub struct TableScanExec {
  store_li: Vec<TableStore>,
  store_idx: usize,
  parent_meta: Option<TableMeta>,
  txn: Rc<Mutex<SqlTxn>>,
  projection: Vec<ColId>,
  decode_slot_li: Option<Vec<usize>>,
  filter_slot_li: Vec<usize>,
  out_ty: Vec<SqlType>,
  sys_col_li: Vec<SystemColumn>,
  residual: Option<Predicate>,
  lock: Option<(LockStrength, LockWaitPolicy)>,
  start: Option<Vec<u8>>,
  stop: Option<Vec<u8>>,
  range_li: TableRangeLi,
  range_idx: usize,
  reverse: bool,
  limit: u32,
  emitted: usize,
  pending: VecDeque<DataRow>,
  done: bool,
}

impl TableScanExec {
  /// Creates a table scan over one [`TableStore`].
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      store_li: vec![store],
      store_idx: 0,
      parent_meta: None,
      txn,
      projection,
      decode_slot_li: None,
      filter_slot_li: Vec::new(),
      out_ty,
      sys_col_li: Vec::new(),
      residual: None,
      lock: None,
      start: None,
      stop: None,
      range_li: Vec::new(),
      range_idx: 0,
      reverse: false,
      limit: TABLE_SCAN_LIMIT,
      emitted: 0,
      pending: VecDeque::new(),
      done: false,
    }
  }

  /// Limits column decoding to the referenced output slot indices while keeping
  /// the full [`Self::out_ty`] row width (unreferenced slots stay `NULL`).
  pub fn with_decode_slot_li(mut self, slot_li: Vec<usize>) -> Self {
    self.decode_slot_li = Some(slot_li);
    self
  }

  /// Supplies residual-filter projection slots so [`Self`] can decode filter columns
  /// before materializing remaining projected columns on surviving rows.
  pub fn with_filter_slot_li(mut self, slot_li: Vec<usize>) -> Self {
    self.filter_slot_li = slot_li;
    self
  }

  /// Requests `FOR UPDATE` / `FOR SHARE` style pessimistic row locks.
  pub fn with_lock(mut self, strength: LockStrength, policy: LockWaitPolicy) -> Self {
    self.lock = Some((strength, policy));
    self
  }

  /// Replaces the scanned stores (used for declarative partitioned tables).
  pub fn with_store_li(mut self, store_li: Vec<TableStore>) -> Self {
    self.store_li = store_li;
    self.store_idx = 0;
    self
  }

  /// Attaches the parent table schema so child partitions with differing `ColId`s align cleanly.
  pub fn with_parent_meta(mut self, parent: TableMeta) -> Self {
    self.parent_meta = Some(parent);
    self
  }

  /// Appends implicit PostgreSQL system columns after the user projection.
  pub fn with_sys_col_li(mut self, sys_col_li: Vec<SystemColumn>) -> Self {
    self.sys_col_li = sys_col_li;
    self
  }

  /// Attaches a residual filter evaluated locally on each projected row.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Clamps the scanned key range to `[start, stop)`.
  pub fn with_bounds(mut self, start: Vec<u8>, stop: Vec<u8>) -> Self {
    self.start = Some(start);
    self.stop = Some(stop);
    self
  }

  /// Sets the inclusive lower handle boundary for this scan.
  pub fn with_start(mut self, start: Vec<u8>) -> Self {
    self.start = Some(start);
    self
  }

  /// Sets the exclusive upper handle boundary for this scan.
  pub fn with_stop(mut self, stop: Vec<u8>) -> Self {
    self.stop = Some(stop);
    self
  }

  /// Configures multiple disjoint or prefix handle ranges to scan sequentially.
  pub fn with_range_li(mut self, range_li: TableRangeLi) -> Self {
    self.range_li = range_li;
    self.range_idx = 0;
    self
  }

  /// Scans each range in descending handle order when `reverse` is true.
  pub const fn with_reverse(mut self, reverse: bool) -> Self {
    self.reverse = reverse;
    self
  }

  /// Overrides the maximum row count fetched from each store.
  pub fn with_limit(mut self, limit: u32) -> Self {
    self.limit = limit.max(1);
    self
  }

  /// Whether this is an unbounded forward scan over one base table without system columns.
  pub fn is_plain_unbounded(&self) -> bool {
    !self.reverse
      && self.start.is_none()
      && self.stop.is_none()
      && self.range_li.is_empty()
      && self.store_li.len() == 1
      && self.parent_meta.is_none()
      && self.sys_col_li.is_empty()
      && self.limit == TABLE_SCAN_LIMIT
  }

  /// Whether this scan targets a single unpartitioned table eligible for PK lookup join.
  pub fn is_pk_lookup_target(&self) -> bool {
    self.store_li.len() == 1
      && self.parent_meta.is_none()
      && self.sys_col_li.is_empty()
      && self.limit == TABLE_SCAN_LIMIT
  }

  /// Base-table metadata when this scan targets a single unpartitioned table.
  pub fn single_meta(&self) -> Option<&TableMeta> {
    if self.store_li.len() == 1 && self.parent_meta.is_none() {
      self.store_li.first().map(TableStore::meta)
    } else {
      None
    }
  }

  /// Projected column identifiers of this scan.
  pub fn projection(&self) -> &[ColId] {
    &self.projection
  }

  /// Releases internal parts for batched primary-key lookup joins when eligible.
  pub fn into_pk_lookup_parts(self) -> Option<PlainScanParts> {
    if !self.is_pk_lookup_target() {
      return None;
    }
    let store = self.store_li.into_iter().next()?;
    Some((store, self.txn, self.projection, self.residual, self.out_ty))
  }

  fn advance_cursor(&mut self) {
    let range_cnt = self.range_li.len().max(1);
    self.range_idx = self.range_idx.saturating_add(1);
    if self.range_idx >= range_cnt {
      self.range_idx = 0;
      self.store_idx = self.store_idx.saturating_add(1);
    }
    if self.store_idx >= self.store_li.len() {
      self.done = true;
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      let remaining = self.pending.len();
      if remaining >= DEFAULT_CHUNK_ROW_CNT || (remaining > 0 && self.done) {
        let take_cnt = DEFAULT_CHUNK_ROW_CNT.min(remaining);
        let row_li: Vec<DataRow> = self.pending.drain(..take_cnt).collect();
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
      }
      if self.done {
        return Ok(None);
      }
      let Some(store) = self.store_li.get(self.store_idx) else {
        self.done = true;
        continue;
      };
      let remaining_lim = (self.limit as usize).saturating_sub(self.emitted);
      if remaining_lim == 0 {
        self.done = true;
        continue;
      }
      let skip_locked = self
        .lock
        .is_some_and(|(_, policy)| policy == LockWaitPolicy::SkipLocked);
      let scan_lim = if self.residual.is_some() || skip_locked {
        TABLE_SCAN_LIMIT
      } else {
        u32::try_from(remaining_lim).unwrap_or(u32::MAX)
      };
      let (cur_start, cur_stop) = if self.range_li.is_empty() {
        (self.start.as_deref(), self.stop.as_deref())
      } else if let Some((s, e)) = self.range_li.get(self.range_idx) {
        (s.as_deref(), e.as_deref())
      } else {
        self.advance_cursor();
        continue;
      };
      let oid = store.meta().pg_oid;
      let user_len = self.projection.len();
      let total_len = user_len.saturating_add(self.sys_col_li.len());
      let same_schema = self
        .parent_meta
        .as_ref()
        .is_none_or(|parent| store.meta().table_id == parent.table_id);
      let effective_proj: Cow<'_, [ColId]> = if same_schema {
        Cow::Borrowed(&self.projection)
      } else {
        let parent = self
          .parent_meta
          .as_ref()
          .ok_or(Error::Invalid("missing parent metadata for partition"))?;
        Cow::Owned(
          self
            .projection
            .iter()
            .map(|pid| {
              parent
                .column(*pid)
                .and_then(|pcol| {
                  store
                    .meta()
                    .column_li
                    .iter()
                    .find(|ccol| {
                      !ccol.dropped && ccol.name.as_str().eq_ignore_ascii_case(pcol.name.as_str())
                    })
                    .map(|ccol| ccol.col_id)
                })
                .unwrap_or(*pid)
            })
            .collect(),
        )
      };

      if let Some((strength, policy)) = self.lock {
        let (pair_li, start_ts, is_rc) = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          let ts = txn.start_ts();
          let rc = txn.isolation().is_read_committed();
          let lock_scan_lim =
            if self.residual.is_some() || policy == LockWaitPolicy::SkipLocked || rc {
              TABLE_SCAN_LIMIT
            } else {
              u32::try_from(remaining_lim).unwrap_or(u32::MAX)
            };
          let pair_li = ctx
            .race(Box::pin(store.scan_raw_dir(
              &mut txn,
              (cur_start, cur_stop),
              lock_scan_lim,
              self.reverse,
            )))
            .await?
            .map_err(Error::Store)?;
          (pair_li, ts, rc)
        };
        let decode_spec = LockedDecodeSpec {
          store,
          projection: &effective_proj,
          sys_col_li: &self.sys_col_li,
          residual: self.residual.as_ref(),
          start_ts,
        };
        let mut hit_limit = false;
        for (idx, (raw_key, raw_val)) in pair_li.into_iter().enumerate() {
          let Some(mut row) = decode_and_filter_row(&decode_spec, &raw_val, idx)? else {
            continue;
          };
          let fresh_opt = {
            let mut txn = ctx.race(self.txn.lock()).await?;
            ctx
              .race(txn.get_for_update(&raw_key, strength, policy))
              .await?
              .map_err(Error::Store)?
          };
          let Some(fresh_raw) = fresh_opt else {
            continue;
          };
          if is_rc {
            let Some(fresh_row) = decode_and_filter_row(&decode_spec, &fresh_raw, idx)? else {
              continue;
            };
            row = fresh_row;
          }
          self.emitted = self.emitted.saturating_add(1);
          self.pending.push_back(row);
          if self.emitted >= self.limit as usize {
            hit_limit = true;
            break;
          }
        }
        self.advance_cursor();
        if hit_limit {
          self.done = true;
        }
        continue;
      }

      // Two-phase selective late materialization: evaluate `residual` using only
      // filter-referenced slots before decoding the remaining projected columns.
      if same_schema
        && self.sys_col_li.is_empty()
        && !self.filter_slot_li.is_empty()
        && let Some(residual) = &self.residual
      {
        let rest_slots: Vec<usize> = match &self.decode_slot_li {
          Some(active) => active
            .iter()
            .copied()
            .filter(|slot| !self.filter_slot_li.contains(slot))
            .collect(),
          None => (0..user_len)
            .filter(|slot| !self.filter_slot_li.contains(slot))
            .collect(),
        };
        if !rest_slots.is_empty() {
          let pair_li = {
            let mut txn = ctx.race(self.txn.lock()).await?;
            ctx
              .race(Box::pin(store.scan_raw_dir(
                &mut txn,
                (cur_start, cur_stop),
                scan_lim,
                self.reverse,
              )))
              .await?
              .map_err(Error::Store)?
          };
          let mut hit_li = Vec::with_capacity(pair_li.len().min(remaining_lim));
          for (_, raw) in pair_li {
            let prepared = store.prepare_row(&raw).map_err(Error::Store)?;
            let mut row = vec![OwnedDatum::Null; user_len];
            prepared
              .decode_slots(&self.projection, &self.filter_slot_li, &mut row)
              .map_err(Error::Store)?;
            if !residual.matches_in(&row, ctx)? {
              continue;
            }
            prepared
              .decode_slots(&self.projection, &rest_slots, &mut row)
              .map_err(Error::Store)?;
            hit_li.push(row);
            if hit_li.len() >= remaining_lim {
              break;
            }
          }
          self.advance_cursor();
          for row in hit_li {
            self.emitted = self.emitted.saturating_add(1);
            self.pending.push_back(row);
            if self.emitted >= self.limit as usize {
              self.done = true;
              break;
            }
          }
          continue;
        }
      }

      if same_schema && let Some(slot_li) = &self.decode_slot_li {
        let (pair_li, start_ts) = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          let ts = txn.start_ts();
          let pair_li = if self.reverse {
            ctx
              .race(Box::pin(store.scan_sparse_reverse(
                &mut txn,
                (cur_start, cur_stop),
                scan_lim,
                &self.projection,
                slot_li,
              )))
              .await?
              .map_err(Error::Store)?
          } else {
            ctx
              .race(Box::pin(store.scan_sparse(
                &mut txn,
                (cur_start, cur_stop),
                scan_lim,
                &self.projection,
                slot_li,
              )))
              .await?
              .map_err(Error::Store)?
          };
          (pair_li, ts)
        };
        let slot_li_cloned = slot_li.clone();
        self.advance_cursor();
        for (idx, (_, mut row)) in pair_li.into_iter().enumerate() {
          if !self.sys_col_li.is_empty() {
            row.resize(total_len, OwnedDatum::Null);
            for (sys_idx, sys) in self.sys_col_li.iter().enumerate() {
              let slot = user_len.saturating_add(sys_idx);
              if slot_li_cloned.contains(&slot) {
                row[slot] = match sys {
                  SystemColumn::TableOid => OwnedDatum::Oid(oid),
                  SystemColumn::Xmin => {
                    OwnedDatum::Int8(i64::try_from(start_ts).unwrap_or(i64::MAX))
                  }
                  SystemColumn::Ctid => OwnedDatum::Text(format!("(0,{})", idx + 1).into()),
                };
              }
            }
          }
          if let Some(residual) = &self.residual
            && !residual.matches_in(&row, ctx)?
          {
            continue;
          }
          self.emitted = self.emitted.saturating_add(1);
          self.pending.push_back(row);
          if self.emitted >= self.limit as usize {
            self.done = true;
            break;
          }
        }
        continue;
      }

      if same_schema {
        let (row_li, start_ts) = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          let ts = txn.start_ts();
          let batch_li = if self.reverse {
            ctx
              .race(Box::pin(store.scan_projected_rows_reverse(
                &mut txn,
                (cur_start, cur_stop),
                scan_lim,
                &self.projection,
              )))
              .await?
              .map_err(Error::Store)?
          } else {
            ctx
              .race(Box::pin(store.scan_projected_rows(
                &mut txn,
                (cur_start, cur_stop),
                scan_lim,
                &self.projection,
              )))
              .await?
              .map_err(Error::Store)?
          };
          (batch_li, ts)
        };
        self.advance_cursor();
        for (idx, mut row) in row_li.into_iter().enumerate() {
          if !self.sys_col_li.is_empty() {
            append_sys_cols(&mut row, &self.sys_col_li, oid, start_ts, idx);
          }
          if let Some(residual) = &self.residual
            && !residual.matches_in(&row, ctx)?
          {
            continue;
          }
          self.emitted = self.emitted.saturating_add(1);
          self.pending.push_back(row);
          if self.emitted >= self.limit as usize {
            self.done = true;
            break;
          }
        }
        continue;
      }
      let decode_proj: Option<Vec<ColId>> = self.decode_slot_li.as_ref().map(|slot_li| {
        let mut proj = Vec::with_capacity(slot_li.len());
        for &slot in slot_li {
          if let Some(&col_id) = effective_proj.get(slot)
            && !proj.contains(&col_id)
          {
            proj.push(col_id);
          }
        }
        proj
      });
      let scan_proj = decode_proj.as_deref().unwrap_or(effective_proj.as_ref());
      let (pair_li, start_ts) = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        let ts = txn.start_ts();
        let pair_li = if self.reverse {
          ctx
            .race(Box::pin(store.scan_reverse(
              &mut txn, cur_start, cur_stop, scan_lim, scan_proj,
            )))
            .await?
            .map_err(Error::Store)?
        } else {
          ctx
            .race(Box::pin(
              store.scan(&mut txn, cur_start, cur_stop, scan_lim, scan_proj),
            ))
            .await?
            .map_err(Error::Store)?
        };
        (pair_li, ts)
      };
      let mut hit_limit = false;
      for (idx, (_, value_li)) in pair_li.into_iter().enumerate() {
        let row = if let Some(slot_li) = &self.decode_slot_li {
          let mut sparse = vec![OwnedDatum::Null; total_len];
          for (col_id, val) in value_li {
            let mut val_opt = Some(val);
            let mut first_slot: Option<usize> = None;
            for &slot in slot_li {
              if slot < user_len && effective_proj[slot] == col_id {
                if let Some(moved) = val_opt.take() {
                  sparse[slot] = moved;
                  first_slot = Some(slot);
                } else if let Some(first) = first_slot {
                  sparse[slot] = sparse[first].clone();
                }
              }
            }
          }
          for (sys_idx, sys) in self.sys_col_li.iter().enumerate() {
            let slot = user_len.saturating_add(sys_idx);
            if slot_li.contains(&slot) {
              sparse[slot] = match sys {
                SystemColumn::TableOid => OwnedDatum::Oid(oid),
                SystemColumn::Xmin => OwnedDatum::Int8(i64::try_from(start_ts).unwrap_or(i64::MAX)),
                SystemColumn::Ctid => OwnedDatum::Text(format!("(0,{})", idx + 1).into()),
              };
            }
          }
          sparse
        } else {
          let mut full = project_row_owned(value_li, effective_proj.as_ref());
          append_sys_cols(&mut full, &self.sys_col_li, oid, start_ts, idx);
          full
        };
        if let Some(residual) = &self.residual
          && !residual.matches_in(&row, ctx)?
        {
          continue;
        }
        self.emitted = self.emitted.saturating_add(1);
        self.pending.push_back(row);
        if self.emitted >= self.limit as usize {
          hit_limit = true;
          break;
        }
      }
      self.advance_cursor();
      if hit_limit {
        self.done = true;
      }
    }
  }
}

/// Shared decode and residual filter configuration for locked point/table scans.
struct LockedDecodeSpec<'a> {
  store: &'a TableStore,
  projection: &'a [ColId],
  sys_col_li: &'a [SystemColumn],
  residual: Option<&'a Predicate>,
  start_ts: u64,
}

/// Decodes one serialized row, appends requested system columns, and checks residual predicate.
fn decode_and_filter_row(
  spec: &LockedDecodeSpec<'_>,
  raw_val: &[u8],
  idx: usize,
) -> Result<Option<DataRow>> {
  let mut row = spec
    .store
    .decode_projected(raw_val, spec.projection)
    .map_err(Error::Store)?;
  if !spec.sys_col_li.is_empty() {
    append_sys_cols(
      &mut row,
      spec.sys_col_li,
      spec.store.meta().pg_oid,
      spec.start_ts,
      idx,
    );
  }
  if let Some(residual) = spec.residual
    && !residual.holds(&row)?
  {
    return Ok(None);
  }
  Ok(Some(row))
}
