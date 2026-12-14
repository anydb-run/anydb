#[cfg(debug_assertions)]
use core::future::Future;
use core::str::from_utf8;

use anydb_base::{JsonbDoc, JsonbRef};
use hipstr::LocalHipByt;
use uuid::Uuid;

/// One half-open logical key range.
type KeyPair = (Vec<u8>, Vec<u8>);

/// SSI predicate epoch source of one DAG scan.
type EpochSource<B> = (Rc<Mutex<SqlTxn<B>>>, i64, Option<anydb_base::ScopeId>);

/// One static scan source.
pub enum ScanExec<B: KvClient = TiKvClient> {
  /// TiKV coprocessor DAG pull.
  Dag(TiKvDagExec<B>),
  /// Transactional table scan backed by `TableStore` (observes local overlay).
  Table(TableScanExec<B>),
  /// Direct point or batch point lookup.
  Point(PointGetExec<B>),
  /// Two-stage index lookup.
  IndexLookUp(IndexLookUpExec<B>),
  /// `TABLESAMPLE` over one table or selected regions.
  Sample(TableSampleExec<B>),
  /// Virtual `pg_catalog` / billing relation.
  Virtual(SysScanExec),
  /// Bounded chunk source rendered by a protocol dictionary.
  Chunk(ChunkRowsExec),
  /// In-place compiled sub-plan backing a stored view.
  Nested(NestedExec<B>),
}

impl<B: KvClient> ScanExec<B> {
  /// Pulls one batch.
  pub async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    #[cfg(debug_assertions)]
    {
      match self {
        Self::Dag(exec) => box_dag(exec, ctx).await,
        Self::Table(exec) => box_table(exec, ctx).await,
        Self::Point(exec) => box_point(exec, ctx).await,
        Self::IndexLookUp(exec) => box_index_lookup(exec, ctx).await,
        Self::Sample(exec) => box_sample(exec, ctx).await,
        Self::Virtual(exec) => box_virtual(exec, ctx).await,
        Self::Chunk(exec) => box_chunk(exec, ctx).await,
        Self::Nested(exec) => box_nested(exec, ctx).await,
      }
    }
    #[cfg(not(debug_assertions))]
    match self {
      Self::Dag(exec) => exec.next_chunk(ctx).await,
      Self::Table(exec) => exec.next_chunk(ctx).await,
      Self::Point(exec) => exec.next_chunk(ctx).await,
      Self::IndexLookUp(exec) => exec.next_chunk(ctx).await,
      Self::Sample(exec) => exec.next_chunk(ctx).await,
      Self::Virtual(exec) => exec.next_chunk(ctx).await,
      Self::Chunk(exec) => exec.next_chunk(ctx).await,
      // A stored view embeds another `PhysExec`, so the pull future can refer
      // back to itself. Boxing this one recursion edge keeps the release
      // coroutine layout finite; nested views are cold and pay one allocation
      // per chunk instead of the whole plan.
      Self::Nested(exec) => Box::pin(exec.next_chunk(ctx)).await,
    }
  }

  /// Restarts the scan from its first range.
  pub fn reset(&mut self) -> Result<()> {
    match self {
      Self::Dag(exec) => exec.reset(),
      Self::Table(exec) => exec.reset(),
      Self::Point(exec) => exec.reset(),
      Self::IndexLookUp(exec) => exec.reset(),
      Self::Sample(exec) => exec.reset(),
      Self::Virtual(exec) => exec.reset(),
      Self::Chunk(exec) => exec.reset(),
      Self::Nested(exec) => exec.reset()?,
    }
    Ok(())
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
#[cfg(debug_assertions)]
fn box_dag<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut TiKvDagExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_table<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut TableScanExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_point<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut PointGetExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_index_lookup<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut IndexLookUpExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_sample<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut TableSampleExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_virtual<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut SysScanExec,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}



/// TiKV coprocessor DAG pull.
///
/// One [`CoprStream::next_page`] call fetches at most one page, so the source
/// never materialises the whole table and a `LIMIT` above it stops pulling
/// early. Rows beyond [`DEFAULT_CHUNK_ROW_CNT`] are buffered and emitted batch
/// by batch; once a stream is exhausted the next configured range is opened.
pub struct TiKvDagExec<B: KvClient = TiKvClient> {
  client: Rc<CoprClient<B>>,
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
  /// Declared scale of each `numeric` output column.
  numeric_scale_li: Vec<Option<u16>>,
  epoch: Option<EpochSource<B>>,
  paging_size: u32,
  pending: VecDeque<DataChunk>,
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
    // `NULL` by `copr_row_li_of`.
    let wire_col_cnt = plan.out_col_cnt().min(out_ty.len());
    let field_li = out_ty[..wire_col_cnt]
      .iter()
      .map(|ty| storage_field_type(*ty))
      .collect();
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
      default_li: vec![None; out_ty.len()],
      numeric_scale_li: vec![None; out_ty.len()],
      out_ty,
      field_li,
      epoch: None,
      paging_size: 0,
      pending: VecDeque::new(),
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

  /// Sets the page size selected by the splitter; zero disables paging.
  pub const fn with_paging_size(mut self, paging_size: u32) -> Self {
    self.paging_size = paging_size;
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

  /// Supplies catalog defaults for historical columns missing at the tail.
  pub fn with_default_li(mut self, default_li: Vec<Option<OwnedDatum>>) -> Self {
    self.default_li = default_li;
    self
  }

  /// Registers the SSI predicate epoch of the scanned table.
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

  async fn track_epoch<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some((txn, phys_table_id, scope_id)) = &self.epoch else {
      return Ok(());
    };
    let mut txn = ctx.race(txn.lock()).await?;
    ctx
      .race(txn.track_epoch(*phys_table_id, *scope_id))
      .await?
      .map_err(Error::from)?;
    Ok(())
  }

  /// Restarts the DAG stream from the first range.
  pub fn reset(&mut self) {
    self.range_index = 0;
    self.cursor = self.range_start();
    self.pending.clear();
    self.stream = None;
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      if !self.pending.is_empty() {
        return Ok(Some(self.drain_pending()?));
      }
      if self.range_index >= self.range_li.len() {
        return Ok(None);
      }
      ctx.checkpoint().await?;
      let budget: TimeoutBudget = ctx.budget;
      if self.stream.is_none() {
        self.track_epoch(ctx).await?;
        let begin = self.cursor.clone();
        let end = self.range_end();
        let run = CoprRun {
          plan: &self.plan,
          begin: &begin,
          end: &end,
          start_ts: self.start_ts,
          opt: CoprOpt {
            is_cache_enabled: self.cop_cache,
            paging_size: u64::from(self.paging_size()),
            read_mode: self.read_mode,
            busy_threshold_ms: self.busy_threshold_ms,
            ..CoprOpt::new()
          },
          out_field_li: self.field_li.clone(),
          budget,
          now: Instant::now(),
        };
        self.stream = Some(self.client.open_stream(run));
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
      let chunk =
        copr_chunk_of(&batch, &self.out_ty, &self.default_li, &self.numeric_scale_li)?;
      self.pending = VecDeque::from([chunk]);
      // A stream only advances its own cursor; do not advance the logical range
      // here or the remaining pages of this range would be skipped.
    }
  }

  fn drain_pending(&mut self) -> Result<DataChunk> {
    let front = self.pending.front_mut().ok_or(Error::RowWidth)?;
    let head = front
      .split_off_front(DEFAULT_CHUNK_ROW_CNT)?
      .ok_or(Error::RowWidth)?;
    if front.is_empty() {
      self.pending.pop_front();
    }
    Ok(head)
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
  let mut batch = CoprBatch::with_col_cnt(field_li.len());
  decode_select(&mut batch, data, field_li).map_err(Error::from)?;
  copr_row_li_of(&batch, out_ty, default_li)
}

/// Error raised when one coprocessor integer does not fit its declared type.
fn int_range_error() -> Error {
  Error::Invalid("coprocessor integer exceeds the declared SQL type")
}

/// Projects one flat coprocessor batch straight into typed column lanes.
///
/// Rows stay row-major-flat in [`CoprBatch`], so this is the single projection
/// from the wire layout into the executor's columnar batch; no intermediate
/// owning row vector is built.
pub fn copr_chunk_of(
  batch: &CoprBatch,
  out_ty: &[SqlType],
  default_li: &[Option<OwnedDatum>],
  numeric_scale_li: &[Option<u16>],
) -> Result<DataChunk> {
  // A zero-width projection still counts the scanned rows, so it cannot go
  // through the column-list constructor.
  if out_ty.is_empty() {
    return DataChunk::with_row_cnt(Vec::new(), batch.row_cnt());
  }
  let mut chunk = DataChunk::with_lane_capacity(out_ty.to_vec(), batch.row_cnt());
  let mut row_cnt = 0usize;
  for row in batch.row_li_iter() {
    for (index, ty) in out_ty.iter().enumerate() {
      let numeric_scale = numeric_scale_li.get(index).copied().flatten();
      match row.col_li.get(index) {
        Some(value) => {
          // Copy text and binary payloads straight into the lane; only a type
          // conversion or a numeric scale restore needs an owning datum.
          let borrowed = numeric_scale.is_none().then(|| copr_borrowed(value, *ty)).flatten();
          if let Some(datum) = borrowed {
            chunk.push_cell(index, datum)?;
          } else {
            let value = copr_value(value, *ty)?;
            let value = anydb_base::apply_numeric_scale(value, numeric_scale);
            chunk.push_cell(index, value.as_datum())?;
          }
        }
        None => {
          // Borrow the catalog default straight from the schema instead of
          // cloning an owning datum only for `push_cell` to copy it again.
          let value = default_li
            .get(index)
            .and_then(Option::as_ref)
            .map_or(Datum::Null, OwnedDatum::as_datum);
          chunk.push_cell(index, value)?;
        }
      }
    }
    row_cnt = row_cnt.saturating_add(1);
  }
  chunk.finish_row_cnt(row_cnt);
  Ok(chunk)
}

/// Converts decoded coprocessor rows into executor rows.
///
/// A historical column that the DAG did not project keeps its catalog
/// `default_val`; only a column with no default falls back to SQL `NULL`.
fn copr_row_li_of(
  batch: &CoprBatch,
  out_ty: &[SqlType],
  default_li: &[Option<OwnedDatum>],
) -> Result<Vec<DataRow>> {
  let mut row_li = Vec::with_capacity(batch.row_cnt());
  for row in batch.row_li_iter() {
    let mut value_li = Vec::with_capacity(out_ty.len());
    for (index, ty) in out_ty.iter().enumerate() {
      let value = match row.col_li.get(index) {
        Some(value) => copr_value(value, *ty)?,
        None => default_li
          .get(index)
          .and_then(Option::as_ref)
          .cloned()
          .unwrap_or(OwnedDatum::Null),
      };
      value_li.push(value);
    }
    row_li.push(value_li);
  }
  Ok(row_li)
}

/// Borrows one wire payload without allocating when it already matches the
/// declared type.
fn copr_borrowed<'a>(value: &'a CoprValue, ty: SqlType) -> Option<Datum<'a>> {
  match value {
    CoprValue::Text(raw) if is_text_ty(ty) => from_utf8(raw.as_ref()).ok().map(Datum::Text),
    CoprValue::Bytea(raw) if matches!(ty, SqlType::Bytea | SqlType::Raw | SqlType::Blob) => {
      Some(Datum::Bytea(raw.as_ref()))
    }
    CoprValue::Decimal(decimal) => Some(Datum::Numeric(decimal)),
    CoprValue::Vector(item_li) => Some(Datum::Vector(item_li.as_slice())),
    _ => None,
  }
}

/// Converts one TiKV coprocessor value into the declared SQL type.
fn copr_value(value: &CoprValue, ty: SqlType) -> Result<OwnedDatum> {
  Ok(match value {
    CoprValue::Null => OwnedDatum::Null,
    CoprValue::Int(raw) => return copr_int(*raw, ty),
    CoprValue::Uint(raw) => return copr_uint(*raw, ty),
    CoprValue::Float(raw) => match ty {
      SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(*raw as f32),
      SqlType::Numeric | SqlType::Money => numeric_from_text(&raw.to_string())?,
      ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
      _ => OwnedDatum::Float8(*raw),
    },
    CoprValue::Bytea(raw) => return copr_bytea(raw, ty),
    CoprValue::Text(raw) => return copr_text(raw, ty),
    CoprValue::Vector(raw) => OwnedDatum::Vector(raw.clone()),
    CoprValue::Decimal(dec) => OwnedDatum::Numeric(dec.clone()),
  })
}

/// Converts a binary coprocessor cell into the declared SQL type.
///
/// TiKV sends `uuid`, `json`/`jsonb` and binary columns through `TP_BLOB`, and
/// a text target can also receive such a cell, so the declared type decides
/// how the bytes are decoded. A payload that does not decode keeps its binary
/// form; an invalid JSON document is reported instead of becoming `NULL`.
fn copr_bytea(raw: &LocalHipByt<'static>, ty: SqlType) -> Result<OwnedDatum> {
  let bytea = || OwnedDatum::Bytea(raw.clone());
  Ok(match ty {
    SqlType::Uuid => Uuid::from_slice(raw).map_or_else(|_| bytea(), OwnedDatum::Uuid),
    SqlType::Jsonb => {
      // Detect the binary container in place before any copy; only a textual
      // payload takes the parse-and-encode path.
      let doc = match JsonbRef::from_bytes(raw) {
        Some(view) => JsonbDoc::from_ref(&view),
        None => JsonbDoc::from_json_bytes(raw)
          .map_err(|_| Error::Invalid("coprocessor JSONB payload is invalid"))?,
      };
      OwnedDatum::Jsonb(doc)
    }
    SqlType::Json => utf8_or_bytea(raw),
    SqlType::Inet | SqlType::Cidr => from_utf8(raw).map_or_else(
      |_| bytea(),
      |text| text.parse().map_or_else(|_| bytea(), OwnedDatum::Inet),
    ),
    ty if is_text_ty(ty) => utf8_or_bytea(raw),
    _ => bytea(),
  })
}

/// Decodes UTF-8 text, sharing the raw bytes when the payload is not UTF-8.
fn utf8_or_bytea(raw: &LocalHipByt<'static>) -> OwnedDatum {
  from_utf8(raw).map_or_else(
    |_| OwnedDatum::Bytea(raw.clone()),
    |text| OwnedDatum::Text(LocalHipStr::from(text)),
  )
}

fn copr_int(raw: i64, ty: SqlType) -> Result<OwnedDatum> {
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool(raw != 0),
    SqlType::Int1 => OwnedDatum::Int1(i8::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Int2 | SqlType::Year => {
      OwnedDatum::Int2(i16::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Int4 => OwnedDatum::Int4(i32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint1 => OwnedDatum::Uint1(u8::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint2 => OwnedDatum::Uint2(u16::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
      OwnedDatum::Uint4(u32::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Uint8 | SqlType::Set64 => {
      OwnedDatum::Uint8(u64::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Int128 => OwnedDatum::Int128(i128::from(raw).into()),
    SqlType::Uint128 => {
      OwnedDatum::Uint128(u128::try_from(raw).map_err(|_| int_range_error())?.into())
    }
    SqlType::Oid => OwnedDatum::Oid(u32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(raw as f32),
    SqlType::Float8 | SqlType::BinaryDouble => OwnedDatum::Float8(raw as f64),
    SqlType::Numeric | SqlType::Money => numeric_from_text(&raw.to_string())?,
    SqlType::Date => OwnedDatum::Date(i32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Time => OwnedDatum::Time(raw),
    SqlType::Timestamp | SqlType::TimestampTz => OwnedDatum::Timestamp(
      Timestamp::from_microsecond(raw)
        .map_err(|_| Error::Invalid("coprocessor timestamp is out of range"))?,
    ),
    SqlType::Interval => OwnedDatum::Interval(anydb_base::SqlInterval {
      month: 0,
      day: 0,
      micro: raw,
    }),
    SqlType::Uuid => OwnedDatum::Text(raw.to_string().into()),
    SqlType::Jsonb => jsonb_from_text(&raw.to_string())?,
    ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
    _ => OwnedDatum::Int8(raw),
  })
}

fn copr_uint(raw: u64, ty: SqlType) -> Result<OwnedDatum> {
  Ok(match ty {
    SqlType::Int1 => OwnedDatum::Int1(i8::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Int2 | SqlType::Year => {
      OwnedDatum::Int2(i16::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Int4 => OwnedDatum::Int4(i32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Int8 => OwnedDatum::Int8(i64::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint1 => OwnedDatum::Uint1(u8::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint2 => OwnedDatum::Uint2(u16::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
      OwnedDatum::Uint4(u32::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Uint128 => OwnedDatum::Uint128(u128::from(raw).into()),
    SqlType::Oid => OwnedDatum::Oid(u32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Bool => OwnedDatum::Bool(raw != 0),
    SqlType::Int128 => OwnedDatum::Int128(i128::from(raw).into()),
    SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(raw as f32),
    SqlType::Float8 | SqlType::BinaryDouble => OwnedDatum::Float8(raw as f64),
    SqlType::Numeric | SqlType::Money => OwnedDatum::Numeric(SqlDecimal::from(i128::from(raw))),
    SqlType::Jsonb => jsonb_from_text(&raw.to_string())?,
    SqlType::Json | SqlType::Uuid => OwnedDatum::Text(raw.to_string().into()),
    ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
    SqlType::Date
    | SqlType::Time
    | SqlType::Timestamp
    | SqlType::TimestampTz
    | SqlType::Interval => copr_int(i64::try_from(raw).map_err(|_| int_range_error())?, ty)?,
    _ => OwnedDatum::Uint8(raw),
  })
}

/// Wraps PostgreSQL JSON text into the binary `Jsonb` representation.
fn jsonb_from_text(raw: &str) -> Result<OwnedDatum> {
  let doc = JsonbDoc::from_json_str(raw)
    .map_err(|_| Error::Invalid("coprocessor JSONB payload is invalid"))?;
  Ok(OwnedDatum::Jsonb(doc))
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

fn copr_text(raw: &str, ty: SqlType) -> Result<OwnedDatum> {
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool(matches!(
      raw.to_ascii_lowercase().as_str(),
      "t" | "true" | "1"
    )),
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => {
      OwnedDatum::Bytea(raw.as_bytes().to_vec().into())
    }
    SqlType::Jsonb => jsonb_from_text(raw)?,
    SqlType::Json => OwnedDatum::Text(raw.to_owned().into()),
    SqlType::Uuid => raw.parse().map_or_else(
      |_| OwnedDatum::Text(raw.to_owned().into()),
      OwnedDatum::Uuid,
    ),
    SqlType::Inet | SqlType::Cidr => raw.parse().map_or_else(
      |_| OwnedDatum::Text(raw.to_owned().into()),
      OwnedDatum::Inet,
    ),
    SqlType::Numeric | SqlType::Money => numeric_from_text(raw)?,
    _ => OwnedDatum::Text(raw.to_owned().into()),
  })
}

fn numeric_from_text(raw: &str) -> Result<OwnedDatum> {
  let decimal = raw
    .parse::<bigdecimal::BigDecimal>()
    .map_err(|_| Error::Invalid("coprocessor numeric payload is invalid"))?;
  Ok(OwnedDatum::Numeric(SqlDecimal::finite(decimal)))
}

/// Whether a partial aggregation forces the request to see the whole range.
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
  if batch.is_cache_hit {
    stat.cache_hit = stat.cache_hit.saturating_add(1);
  } else {
    stat.cache_miss = stat.cache_miss.saturating_add(1);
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

/// Direct point or batch point lookup with residual filtering and row locks.
pub struct PointGetExec<B: KvClient = TiKvClient> {
  store: TableStore,
  txn: Rc<Mutex<SqlTxn<B>>>,
  handle_li: Vec<Handle>,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  sys_col_li: Vec<SystemColumn>,
  residual: Option<Predicate>,
  lock: Option<(LockStrength, LockWait)>,
  shape: ReadShape,
  done: bool,
  /// Decoded rows waiting for a bounded pull.
  pending_row_li: Vec<DataRow>,
  /// Next row of the pending buffer.
  cursor: usize,
  /// Whether the single lookup already ran.
  fetched: bool,
}
