use anydb_base::JsonbDoc;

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
      self.pending = copr_row_li_of(&batch.row_li, &self.out_ty, &self.default_li);
      // `CoprClient::execute` already pages through the complete `[begin, end)`
      // range across every region, so resuming from a decoded row handle would
      // re-scan key domains and can emit duplicates. Advance the logical range.
      self.advance_range();
    }
  }

  fn drain_pending(&mut self) -> Result<DataChunk> {
    let take = self.pending.len().min(DEFAULT_CHUNK_ROW_CNT);
    let row_li: Vec<DataRow> = self.pending.drain(..take).collect();
    DataChunk::from_row_li(self.out_ty.clone(), row_li)
  }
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
    CoprValue::Uint(raw) => copr_uint(*raw, ty),
    CoprValue::Float(raw) => match ty {
      SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(*raw as f32),
      SqlType::Numeric | SqlType::Money => numeric_from_text(&raw.to_string()),
      ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
      _ => OwnedDatum::Float8(*raw),
    },
    CoprValue::Bytea(raw) => OwnedDatum::Bytea(raw.clone().into()),
    CoprValue::Text(raw) => copr_text(raw, ty),
    CoprValue::Vector(raw) => OwnedDatum::Vector(raw.clone()),
    CoprValue::Decimal(raw) => match copr_decimal(raw) {
      Some(decimal) => OwnedDatum::Numeric(SqlDecimal::finite(decimal)),
      None => OwnedDatum::Null,
    },
  }
}

fn copr_int(raw: i64, ty: SqlType) -> OwnedDatum {
  match ty {
    SqlType::Bool => OwnedDatum::Bool(raw != 0),
    SqlType::Int1 => {
      OwnedDatum::Int1(i8::try_from(raw).unwrap_or(if raw < 0 { i8::MIN } else { i8::MAX }))
    }
    SqlType::Int2 | SqlType::Year => {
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
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
      OwnedDatum::Uint4(u32::try_from(raw).unwrap_or(if raw < 0 { u32::MIN } else { u32::MAX }))
    }
    SqlType::Uint8 | SqlType::Set64 => OwnedDatum::Uint8(u64::try_from(raw).unwrap_or_default()),
    SqlType::Int128 => OwnedDatum::Int128(i128::from(raw)),
    SqlType::Uint128 => OwnedDatum::Uint128(u128::try_from(raw).unwrap_or_default()),
    SqlType::Oid => OwnedDatum::Oid(u32::try_from(raw).unwrap_or_default()),
    SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(raw as f32),
    SqlType::Float8 | SqlType::BinaryDouble => OwnedDatum::Float8(raw as f64),
    SqlType::Numeric | SqlType::Money => numeric_from_text(&raw.to_string()),
    SqlType::Date => {
      OwnedDatum::Date(i32::try_from(raw).unwrap_or(if raw < 0 { i32::MIN } else { i32::MAX }))
    }
    SqlType::Time => OwnedDatum::Time(raw),
    SqlType::Timestamp | SqlType::TimestampTz => {
      Timestamp::from_microsecond(raw).map_or(OwnedDatum::Null, OwnedDatum::Timestamp)
    }
    SqlType::Interval => OwnedDatum::Interval(anydb_base::SqlInterval {
      month: 0,
      day: 0,
      micro: raw,
    }),
    SqlType::Uuid => OwnedDatum::Text(raw.to_string().into()),
    SqlType::Jsonb => jsonb_from_text(&raw.to_string()),
    ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
    _ => OwnedDatum::Int8(raw),
  }
}

fn copr_uint(raw: u64, ty: SqlType) -> OwnedDatum {
  match ty {
    SqlType::Int1 => OwnedDatum::Int1(i8::try_from(raw).unwrap_or(i8::MAX)),
    SqlType::Int2 | SqlType::Year => OwnedDatum::Int2(i16::try_from(raw).unwrap_or(i16::MAX)),
    SqlType::Int4 => OwnedDatum::Int4(i32::try_from(raw).unwrap_or(i32::MAX)),
    SqlType::Int8 => OwnedDatum::Int8(i64::try_from(raw).unwrap_or(i64::MAX)),
    SqlType::Uint1 => OwnedDatum::Uint1(u8::try_from(raw).unwrap_or(u8::MAX)),
    SqlType::Uint2 => OwnedDatum::Uint2(u16::try_from(raw).unwrap_or(u16::MAX)),
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
      OwnedDatum::Uint4(u32::try_from(raw).unwrap_or(u32::MAX))
    }
    SqlType::Uint128 => OwnedDatum::Uint128(u128::from(raw)),
    SqlType::Oid => OwnedDatum::Oid(u32::try_from(raw).unwrap_or(u32::MAX)),
    SqlType::Bool => OwnedDatum::Bool(raw != 0),
    SqlType::Int128 => OwnedDatum::Int128(i128::from(raw)),
    _ => OwnedDatum::Uint8(raw),
  }
}

/// Wraps PostgreSQL JSON text into the binary `Jsonb` representation.
fn jsonb_from_text(raw: &str) -> OwnedDatum {
  match JsonbDoc::from_json_str(raw) {
    Ok(doc) => OwnedDatum::Jsonb(doc.into_bytes()),
    Err(_) => OwnedDatum::Null,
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
      | SqlType::Clob
      | SqlType::Unknown
  )
}

fn copr_text(raw: &str, ty: SqlType) -> OwnedDatum {
  match ty {
    SqlType::Bool => OwnedDatum::Bool(matches!(
      raw.to_ascii_lowercase().as_str(),
      "t" | "true" | "1"
    )),
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => {
      OwnedDatum::Bytea(raw.as_bytes().to_vec().into())
    }
    SqlType::Jsonb | SqlType::Json => jsonb_from_text(raw),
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
    Ok(decimal) => OwnedDatum::Numeric(SqlDecimal::finite(decimal)),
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
  lock: Option<(LockStrength, LockWait)>,
  done: bool,
}
