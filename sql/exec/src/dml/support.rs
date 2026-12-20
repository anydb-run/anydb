use anydb_plan::SystemColumn;

use crate::{eval::eval_row_async, operator::next_boxed};

/// Row slot, column and expression text of one omitted `DEFAULT nextval` value.
type DefaultNextvalSlot = (usize, ColId, String);

/// Whether a catalog default expression calls `nextval`.
fn is_nextval_default(expr: &str) -> bool {
  let lower = expr.to_ascii_lowercase();
  lower.match_indices("nextval").any(|(start, _)| {
    lower[start.saturating_add("nextval".len())..]
      .trim_start()
      .starts_with('(')
  })
}

/// Evaluates one deferred or eager `nextval` default into the target row.
///
/// A host without sequence services is an error: the stored `nextval(...)`
/// expression text must never become a column value.
async fn eval_default_nextval_li<B: KvClient, H: DmlHostSpi<B>>(
  entry_li: &[DefaultNextvalSlot],
  full_row: &mut DataRow,
  host: &mut H,
  store: &TableStore,
) -> Result<()> {
  for (slot, col, expr) in entry_li {
    // `nextval` slots never carry a generated column, so the identity is
    // transmitted with the plain-default flag.
    let value = host
      .eval_default(*col, expr, false)
      .await?
      .ok_or(Error::Invalid(
        "sequence default requires a sequence-capable DML host",
      ))?;
    // A sequence returns an integer; the declared column may be narrower or
    // wider, so the assigned default follows the same coercion as any other
    // write to that column.
    let value = host.coerce_value(store, *col, value)?;
    if let Some(dst) = full_row.get_mut(*slot) {
      *dst = value;
    }
  }
  Ok(())
}

/// Resolves the session GUC `anydb.on_conflict_defer_autoid`.
pub const fn defer_auto_id_default() -> bool {
  true
}

/// Unified default evaluation of one omitted column.
///
/// A textual catalog default is opaque SQL: it goes through the host's
/// [`DmlHostSpi::eval_default`] so sequence and routine services stay
/// consistent with the rest of the statement. Every other stored default is
/// used verbatim, and the result follows the same column coercion as an
/// explicit write.
pub(crate) async fn eval_default_cell<B: KvClient, H: DmlHostSpi<B>>(
  host: &mut H,
  store: &TableStore,
  col_id: ColId,
  stored: Option<&OwnedDatum>,
) -> Result<OwnedDatum> {
  let value = match stored {
    Some(OwnedDatum::Text(expr)) => {
      let generated = store
        .meta()
        .column(col_id)
        .is_some_and(|column| column.attgenerated != GeneratedKind::None);
      host
        .eval_default(col_id, expr, generated)
        .await?
        .ok_or(Error::Invalid("column default cannot be evaluated"))?
    }
    Some(default) => default.clone(),
    None => OwnedDatum::Null,
  };
  host.coerce_value(store, col_id, value)
}

/// Builds one deferred identity descriptor.
pub fn deferred_auto_id<B: KvClient>(
  cache: impl Into<Rc<AutoIdCache<B>>>,
  key: AutoIdKey,
  kind: AutoIdKind,
  col: usize,
  defer: bool,
) -> DeferredAutoId<B> {
  DeferredAutoId {
    cache: cache.into(),
    key,
    kind,
    sql_type: SqlType::Int8,
    col,
    defer,
    zero_is_auto: false,
    fetch_cnt: Cell::new(0),
  }
}

fn now_ms() -> u64 {
  u64::try_from(anydb_base::now_us() / 1_000).unwrap_or(0)
}

/// Whether an integer datum carries an explicit zero.
fn is_zero_integer(value: &OwnedDatum) -> bool {
  match value {
    OwnedDatum::Int1(item) => *item == 0,
    OwnedDatum::Int2(item) => *item == 0,
    OwnedDatum::Int4(item) => *item == 0,
    OwnedDatum::Int8(item) => *item == 0,
    OwnedDatum::Uint1(item) => *item == 0,
    OwnedDatum::Uint2(item) => *item == 0,
    OwnedDatum::Uint4(item) => *item == 0,
    OwnedDatum::Uint8(item) => *item == 0,
    _ => false,
  }
}

/// Builds a generated identifier in the declared integer type of its column.
fn auto_datum(sql_type: SqlType, id: i64) -> OwnedDatum {
  match sql_type {
    SqlType::Int1 => i8::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Int1),
    SqlType::Int2 | SqlType::Year => {
      i16::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Int2)
    }
    SqlType::Int4 => i32::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Int4),
    SqlType::Uint1 => u8::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Uint1),
    SqlType::Uint2 => u16::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Uint2),
    SqlType::Uint4 => u32::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Uint4),
    SqlType::Uint8 => u64::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Uint8),
    _ => OwnedDatum::Int8(id),
  }
}

/// Side a bare `RETURNING` projection reads when `OLD`/`NEW` is not explicit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BareSide {
  /// Read the pre-statement row.
  Old,
  /// Read the post-statement row.
  New,
}

/// Trailing columns of one `RETURNING` row beyond the two row images.
pub(crate) struct ReturningTail<'a> {
  /// `FROM`/`USING` columns appended after the system columns.
  pub extra: &'a [OwnedDatum],
  /// Side a bare projection reads.
  pub side: BareSide,
  /// System-column values of the pre-statement row, or `None` when absent.
  pub old_sys: Option<ReturningSys>,
  /// System-column values of the post-statement row, or `None` when absent.
  pub new_sys: Option<ReturningSys>,
}

impl<'a> ReturningTail<'a> {
  /// Builds a tail without `FROM`/`USING` columns.
  pub(crate) const fn new(
    side: BareSide,
    old_sys: Option<ReturningSys>,
    new_sys: Option<ReturningSys>,
  ) -> Self {
    Self {
      extra: &[],
      side,
      old_sys,
      new_sys,
    }
  }

  /// Appends the `FROM`/`USING` columns of the statement.
  pub(crate) const fn with_extra(mut self, extra: &'a [OwnedDatum]) -> Self {
    self.extra = extra;
    self
  }
}

/// System-column values of one `RETURNING` row.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReturningSys {
  /// `tableoid` of the store that owns the returned row.
  pub table_oid: u32,
  /// `xmin` of the returned row.
  pub xmin: u32,
  /// `xmax` of the returned row.
  pub xmax: u32,
}

/// Appends the implicit system columns of one returned row.
///
/// An absent side fills its system columns with `NULL` instead of copying the
/// opposite side's transaction identifiers.
fn append_sys_col(
  row: &mut Vec<OwnedDatum>,
  sys_col_li: &[SystemColumn],
  sys: Option<ReturningSys>,
) {
  let Some(sys) = sys else {
    row.resize(row.len().saturating_add(sys_col_li.len()), OwnedDatum::Null);
    return;
  };
  for entry in sys_col_li {
    row.push(match entry {
      SystemColumn::TableOid => OwnedDatum::Oid(sys.table_oid),
      SystemColumn::Xmin => OwnedDatum::Uint4(sys.xmin),
      SystemColumn::Xmax => OwnedDatum::Uint4(sys.xmax),
      SystemColumn::Cmin | SystemColumn::Cmax => OwnedDatum::Uint4(0),
      SystemColumn::Ctid => OwnedDatum::Text("(0,0)".into()),
    });
  }
}

/// Evaluates one `RETURNING` projection over the old and new row.
///
/// System columns are appended after the user columns on each side, and the
/// `FROM`/`USING` columns follow them on the implicit side, matching the slot
/// layout the binder assigned to the projection items.
async fn push_returning_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  out: &mut Vec<DataRow>,
  returning: Option<&ReturningSpec>,
  old_row: &[OwnedDatum],
  new_row: &[OwnedDatum],
  tail: ReturningTail<'_>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  let Some(returning) = returning else {
    return Ok(());
  };
  let item_li = &returning.item_li;
  if !returning.returning_into_li.is_empty() && returning.returning_into_li.len() != item_li.len() {
    return Err(Error::ReturningIntoCount {
      items: item_li.len(),
      binds: returning.returning_into_li.len(),
    });
  }
  let mut row = Vec::with_capacity(item_li.len());
  if returning.old_new {
    let sys_len = returning.sys_col_li.len();
    let mut combined =
      Vec::with_capacity(old_row.len() + new_row.len() + sys_len.saturating_mul(2));
    combined.extend_from_slice(old_row);
    append_sys_col(&mut combined, &returning.sys_col_li, tail.old_sys);
    combined.extend_from_slice(new_row);
    append_sys_col(&mut combined, &returning.sys_col_li, tail.new_sys);
    for item in item_li {
      row.push(eval_row_async(ctx, |ctx| item.eval_in(&combined, ctx)).await?);
    }
  } else {
    let (side, sys) = match tail.side {
      BareSide::Old => (old_row, tail.old_sys),
      BareSide::New => (new_row, tail.new_sys),
    };
    let mut source = Vec::with_capacity(
      side
        .len()
        .saturating_add(returning.sys_col_li.len())
        .saturating_add(tail.extra.len()),
    );
    source.extend_from_slice(side);
    append_sys_col(&mut source, &returning.sys_col_li, sys);
    source.extend_from_slice(tail.extra);
    for item in item_li {
      row.push(eval_row_async(ctx, |ctx| item.eval_in(&source, ctx)).await?);
    }
  }
  if !returning.returning_into_li.is_empty() {
    if ctx.returning_into_val.is_some() {
      return Err(Error::ReturningIntoMultipleRows);
    }
    ctx.returning_into_val = Some(row.clone());
  }
  out.push(row);
  Ok(())
}

/// Evaluates one scalar expression with sequence and advisory replays.
pub(crate) async fn eval_expr_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  ctx: &mut ExecContext<D, P, B>,
  expr: &ScalarExpr,
  row: &[OwnedDatum],
) -> Result<OwnedDatum> {
  eval_row_async(ctx, |ctx| expr.eval_in(row, ctx)).await
}

/// Evaluates one predicate with sequence and advisory replays.
pub(crate) async fn eval_pred_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  ctx: &mut ExecContext<D, P, B>,
  pred: &Predicate,
  row: &[OwnedDatum],
) -> Result<bool> {
  eval_row_async(ctx, |ctx| pred.matches_in(row, ctx)).await
}

/// Allocates and caches the transaction's durable 32-bit write xid.
pub(crate) async fn ensure_txn_xid<B: KvClient>(txn: &mut SqlTxn<B>) -> Result<u32> {
  txn.ensure_write_xid().await.map_err(Error::from)
}

/// Remaps the declared primary-key columns through the target projection.
pub(crate) fn remap_pk_col_li(
  parent: &[ColId],
  target: &[ColId],
  pk_col_li: &[ColId],
) -> Vec<ColId> {
  pk_col_li
    .iter()
    .filter_map(|pk| {
      parent
        .iter()
        .position(|col| col == pk)
        .and_then(|slot| target.get(slot).copied())
    })
    .collect()
}

/// Rejects a write on a table whose tier policy is read-only.
fn ensure_writable(store: &TableStore) -> Result<()> {
  if store.meta().tier_policy.allows_write() {
    Ok(())
  } else {
    Err(Error::ReadOnlyTier)
  }
}

/// Builds the physical handle of one projected row.
///
/// Every declared key column must be present in `projection`; a composite key
/// is encoded in key order so the handle addresses exactly one row.
pub(crate) fn handle_of_row(
  store: &TableStore,
  projection: &[ColId],
  row: &[OwnedDatum],
  pk_col_li: &[ColId],
) -> Result<Handle> {
  let mut val_li = Vec::with_capacity(pk_col_li.len());
  for cid in pk_col_li {
    let slot = projection
      .iter()
      .position(|col| col == cid)
      .ok_or(Error::Invalid("primary key column is not projected"))?;
    val_li.push(
      row
        .get(slot)
        .ok_or(Error::Invalid("primary key column is missing from the row"))?,
    );
  }
  encode_pk_handle_for_col_li(store.meta(), pk_col_li, &val_li)
}

/// Builds the storage handle of one scanned row.
///
/// A table with a declared primary key encodes it from `pk_col_li`. A table
/// without one stores a synthetic row id, so the scan carries the raw handle
/// in the column right after `projection`, where the executor decodes it.
pub(crate) fn row_handle_of(
  store: &TableStore,
  projection: &[ColId],
  row: &[OwnedDatum],
  pk_col_li: &[ColId],
) -> Result<Handle> {
  if !pk_col_li.is_empty() {
    return handle_of_row(store, projection, row, pk_col_li);
  }
  let raw = row
    .get(projection.len())
    .ok_or(Error::Invalid("row handle slot is missing"))?;
  handle_from_datum(raw, store.handle_layout().handle_kind())
}

/// Decodes one raw storage handle carried by a scanned row.
fn handle_from_datum(value: &OwnedDatum, kind: HandleKind) -> Result<Handle> {
  match value {
    OwnedDatum::Int1(id) => Ok(Handle::Int(i64::from(*id))),
    OwnedDatum::Int2(id) => Ok(Handle::Int(i64::from(*id))),
    OwnedDatum::Int4(id) => Ok(Handle::Int(i64::from(*id))),
    OwnedDatum::Int8(id) => Ok(Handle::Int(*id)),
    OwnedDatum::Uint8(id) => i64::try_from(*id)
      .map(Handle::Int)
      .map_err(|_| Error::Invalid("row handle is out of range")),
    OwnedDatum::Bytea(raw) => Ok(Handle::from_pk_suffix(raw.as_slice(), kind)?),
    _ => Err(Error::Invalid("row handle slot has an unsupported type")),
  }
}

/// Slices the `FROM`/`USING` columns that follow the target projection.
pub(crate) fn from_extra(
  row: &[OwnedDatum],
  projection_len: usize,
  has_handle_slot: bool,
) -> &[OwnedDatum] {
  let start = projection_len.saturating_add(usize::from(has_handle_slot));
  row.get(start..).unwrap_or(&[])
}

/// Projects a row into the `(column, value)` pairs the store expects.
fn value_li_of(projection: &[ColId], row: &[OwnedDatum]) -> Vec<(ColId, OwnedDatum)> {
  projection
    .iter()
    .copied()
    .zip(row.iter().cloned())
    .collect()
}

/// Maximum source rows locked in one batched `get_for_update` round.
pub(crate) const DML_LOCK_BATCH_ROW_CNT: usize = DEFAULT_CHUNK_ROW_CNT;

/// Buffered input chunks drained one row at a time by a DML statement.
pub(crate) struct DmlSourceState {
  /// Input chunk currently being drained.
  chunk: Option<DataChunk>,
  /// Next row of `chunk`.
  row_cursor: usize,
  /// Source rows consumed so far, bounded by the statement row limit.
  seen_cnt: u64,
}

impl DmlSourceState {
  /// Creates an empty source state before the first pull.
  pub(crate) fn new() -> Self {
    Self {
      chunk: None,
      row_cursor: 0,
      seen_cnt: 0,
    }
  }

  /// Drops buffered input and restarts the row budget.
  pub(crate) fn reset(&mut self) {
    self.chunk = None;
    self.row_cursor = 0;
    self.seen_cnt = 0;
  }

  /// Pulls the next source row without materializing the whole input.
  ///
  /// Returns `None` once the input ends or `limit` rows were consumed, where
  /// a row counts as scanned before any target lookup or write.
  pub(crate) async fn next_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    input: &mut PhysExec<B>,
    limit: Option<u64>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataRow>> {
    if limit.is_some_and(|limit| self.seen_cnt >= limit) {
      return Ok(None);
    }
    loop {
      if let Some(chunk) = self.chunk.as_ref() {
        let row_cnt = chunk.row_len();
        if self.row_cursor < row_cnt {
          ctx.tick(self.row_cursor)?;
          let row = chunk
            .row(self.row_cursor)
            .ok_or(Error::Invalid("dml source row is missing"))?;
          self.row_cursor = self.row_cursor.saturating_add(1);
          if self.row_cursor >= row_cnt {
            self.chunk = None;
            self.row_cursor = 0;
          }
          self.seen_cnt = self.seen_cnt.saturating_add(1);
          return Ok(Some(row));
        }
      }
      self.chunk = None;
      self.row_cursor = 0;
      let Some(chunk) = next_boxed(input, ctx).await? else {
        return Ok(None);
      };
      ctx.checkpoint().await?;
      if !chunk.is_empty() {
        self.chunk = Some(chunk);
      }
    }
  }
}

/// One source row located and locked before it is modified.
pub(crate) struct LockedDmlRow {
  /// Source row carried by the input scan.
  pub old_row: DataRow,
  /// Routed child that owns the row, or `None` for the statement target.
  pub target: Option<PartitionTarget>,
  /// Remapped primary-key columns of `target`, when routed.
  pub routed_pk: Option<Vec<ColId>>,
  /// Handle the row occupied before the write.
  pub handle: Handle,
  /// Latest row image read under the write lock.
  pub fresh: FreshRow,
}

/// One source row before its target key is locked.
struct DmlLockCandidate {
  old_row: DataRow,
  target: Option<PartitionTarget>,
  routed_pk: Option<Vec<ColId>>,
  handle: Handle,
  key: Vec<u8>,
}

/// Locates the physical store and handle of one scanned source row.
fn prepare_dml_candidate<B: KvClient, H: DmlHostSpi<B>>(
  host: &H,
  event: DmlEvent,
  store: &TableStore,
  projection: &[ColId],
  pk_col_li: &[ColId],
  old_row: DataRow,
) -> Result<DmlLockCandidate> {
  let scanned = old_row
    .get(..projection.len())
    .unwrap_or(old_row.as_slice());
  let scan_view = (store, projection);
  if let Some(target) = host.route_partition(event, scanned, scan_view)? {
    let routed_pk = remap_pk_col_li(projection, &target.projection, pk_col_li);
    let handle = row_handle_of(&target.store, &target.projection, &old_row, &routed_pk)?;
    let key = target.store.row_key(&handle);
    return Ok(DmlLockCandidate {
      old_row,
      target: Some(target),
      routed_pk: Some(routed_pk),
      handle,
      key,
    });
  }
  let handle = row_handle_of(store, projection, &old_row, pk_col_li)?;
  let key = store.row_key(&handle);
  Ok(DmlLockCandidate {
    old_row,
    target: None,
    routed_pk: None,
    handle,
    key,
  })
}

/// Locks one batch of row keys and returns their latest committed payloads.
async fn lock_dml_key_li<D, P, B>(
  txn: &Rc<Mutex<SqlTxn<B>>>,
  key_li: &[Vec<u8>],
  fence_li: &[SchemaFence],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Vec<Option<Vec<u8>>>>
where
  D: SqlDialect,
  P: SysViewHostSpi,
  B: KvClient,
{
  if key_li.is_empty() {
    return Ok(Vec::new());
  }
  let mut guard = ctx.race(txn.lock()).await?;
  for fence in fence_li {
    guard.set_schema_fence(*fence);
  }
  let raw_li = if guard.can_pipeline() {
    ctx
      .race(guard.batch_get(key_li))
      .await?
      .map_err(Error::from)?
  } else {
    ctx
      .race(guard.batch_get_for_update_row_li(key_li, LockStrength::Update, LockWait::Block))
      .await?
      .map_err(Error::from)?
  };
  Ok(raw_li)
}

/// Static target and filtering inputs of one batched write-lock round.
pub(crate) struct DmlLockBatchReq<'a> {
  /// DML event routed through the host.
  pub event: DmlEvent,
  /// Statement target store.
  pub store: &'a TableStore,
  /// Projected target columns.
  pub projection: &'a [ColId],
  /// Primary-key columns in key order.
  pub pk_col_li: &'a [ColId],
  /// Destination keys this statement already produced.
  pub skip_key: Option<&'a HashSet<Vec<u8>>>,
}

/// Locks a bounded batch of source rows and decodes their latest row images.
///
/// Rows routed to a child partition lock their child key first; a child that
/// no longer owns a key falls back to the statement target in a second batch,
/// matching the per-row lookup it replaces. `skip_key` filters destination keys
/// this statement already produced so a later scan page never revisits a moved
/// row.
pub(crate) async fn lock_dml_batch<D, P, B, H>(
  host: &H,
  req: DmlLockBatchReq<'_>,
  row_li: Vec<DataRow>,
  txn: &Rc<Mutex<SqlTxn<B>>>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Vec<LockedDmlRow>>
where
  D: SqlDialect,
  P: SysViewHostSpi,
  B: KvClient,
  H: DmlHostSpi<B>,
{
  let DmlLockBatchReq {
    event,
    store,
    projection,
    pk_col_li,
    skip_key,
  } = req;
  let mut candidate_li = Vec::with_capacity(row_li.len());
  for old_row in row_li {
    let candidate = prepare_dml_candidate(host, event, store, projection, pk_col_li, old_row)?;
    if skip_key.is_some_and(|skip| skip.contains(candidate.key.as_slice())) {
      continue;
    }
    candidate_li.push(candidate);
  }
  if candidate_li.is_empty() {
    return Ok(Vec::new());
  }
  let key_li: Vec<Vec<u8>> = candidate_li
    .iter_mut()
    .map(|item| take(&mut item.key))
    .collect();
  let fence_li: Vec<SchemaFence> = candidate_li
    .iter()
    .filter_map(|item| item.target.as_ref().map(|target| target.fence))
    .collect();
  let keyspace_id = ctx.race(txn.lock()).await?.keyspace_id();
  let raw_li = lock_dml_key_li(txn, &key_li, &fence_li, ctx).await?;
  let default_full = store.full_projection();
  let mut pending_li: Vec<(DmlLockCandidate, Option<FreshRow>)> =
    Vec::with_capacity(candidate_li.len());
  for ((candidate, key), raw) in candidate_li.into_iter().zip(&key_li).zip(raw_li) {
    let fresh = raw
      .map(|raw| {
        let aad = anydb_store::RowKeyAad::new(keyspace_id, key);
        match &candidate.target {
          Some(target) => fresh_from_raw(&target.store, raw, &target.store.full_projection(), aad),
          None => fresh_from_raw(store, raw, &default_full, aad),
        }
      })
      .transpose()?;
    pending_li.push((candidate, fresh));
  }
  let fallback_idx_li: Vec<usize> = pending_li
    .iter()
    .enumerate()
    .filter(|(_, (candidate, fresh))| candidate.target.is_some() && fresh.is_none())
    .map(|(index, _)| index)
    .collect();
  if !fallback_idx_li.is_empty() {
    let mut handle_li = Vec::with_capacity(fallback_idx_li.len());
    let mut key_li = Vec::with_capacity(fallback_idx_li.len());
    for &index in &fallback_idx_li {
      let (candidate, _) = &pending_li[index];
      let handle = row_handle_of(store, projection, &candidate.old_row, pk_col_li)?;
      key_li.push(store.row_key(&handle));
      handle_li.push(handle);
    }
    let raw_li = lock_dml_key_li(txn, &key_li, &[], ctx).await?;
    for (((&index, handle), key), raw) in
      fallback_idx_li.iter().zip(handle_li).zip(&key_li).zip(raw_li)
    {
      let (candidate, fresh_slot) = &mut pending_li[index];
      candidate.target = None;
      candidate.routed_pk = None;
      candidate.handle = handle;
      *fresh_slot = raw
        .map(|raw| fresh_from_raw(store, raw, &default_full, anydb_store::RowKeyAad::new(keyspace_id, key)))
        .transpose()?;
    }
  }
  let mut out = Vec::with_capacity(pending_li.len());
  for (candidate, fresh) in pending_li {
    let Some(fresh) = fresh else {
      continue;
    };
    out.push(LockedDmlRow {
      old_row: candidate.old_row,
      target: candidate.target,
      routed_pk: candidate.routed_pk,
      handle: candidate.handle,
      fresh,
    });
  }
  Ok(out)
}

/// Static target of one row replacement.
struct ReplaceSpec<'a> {
  store: &'a TableStore,
  projection: &'a [ColId],
  /// Primary-key columns in key order.
  pk_col_li: &'a [ColId],
  /// Unique indexes maintained for the target.
  probe_li: &'a [UniqueProbe],
}

/// Replaces one row, moving it when the assignments changed the handle.
///
/// `fresh` is the latest committed payload read under the write lock, decoded
/// against the full table projection. The replacement merges the assigned
/// columns over that payload, so a projection narrower than the table never
/// falls back to the catalog default for an untouched column. Returns the
/// stored handle, or `None` when the row no longer exists.
async fn replace_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  spec: &ReplaceSpec<'_>,
  txn: &mut SqlTxn<B>,
  old_handle: &Handle,
  new_row: &[OwnedDatum],
  fresh: &FreshRow,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<Handle>> {
  let full = spec.store.full_projection();
  let (value_li, probe_row) = if spec.projection == full.as_slice() {
    (value_li_of(spec.projection, new_row), new_row.to_vec())
  } else {
    let mut merged = fresh.value_li.clone();
    for (col, value) in spec.projection.iter().zip(new_row) {
      if let Some(slot) = merged.iter_mut().find(|(id, _)| id == col) {
        slot.1 = value.clone();
      }
    }
    let row = merged.iter().map(|(_, value)| value.clone()).collect();
    (merged, row)
  };
  // A secondary unique key may collide even when the primary key did not
  // change, so both paths probe every maintained unique index once. The probe
  // keys are locked unless the transaction is optimistic and lock-free.
  if let Some((conflict, _)) = unique_conflict(
    spec.store,
    txn,
    ConflictProbe {
      probe_li: spec.probe_li,
      own_handle: Some(old_handle),
      row: (&probe_row, &full),
      locked: false,
      prefetch: None,
      arbiter: ArbiterFilter::All,
    },
    ctx,
  )
  .await?
    && &conflict != old_handle
  {
    return Err(Error::DuplicateKey);
  }
  let new_handle = if spec.pk_col_li.is_empty() {
    // A table without a primary key keeps its synthetic storage handle.
    old_handle.clone()
  } else {
    handle_of_row(spec.store, spec.projection, new_row, spec.pk_col_li)?
  };
  if &new_handle == old_handle {
    let updated = ctx
      .race(
        spec
          .store
          .update_with_old(txn, old_handle, &value_li, Some(&fresh.raw)),
      )
      .await?
      .map_err(Error::from)?;
    return Ok(updated.then(|| old_handle.clone()));
  }
  if !txn.can_pipeline() {
    let key = spec.store.row_key(&new_handle);
    ctx
      .race(txn.lock_key_li(from_ref(&key), LockStrength::Update, LockWait::Block))
      .await?
      .map_err(Error::from)?;
  }
  if fresh_row(spec.store, txn, &new_handle, &full, ctx)
    .await?
    .is_some()
  {
    return Err(Error::DuplicateKey);
  }
  let deleted = ctx
    .race(
      spec
        .store
        .delete_with_old(txn, old_handle, Some(&fresh.raw)),
    )
    .await?
    .map_err(Error::from)?;
  if !deleted {
    return Ok(None);
  }
  ensure_txn_xid(txn).await?;
  spec
    .store
    .insert(txn, &new_handle, &value_li)
    .map_err(Error::from)?;
  Ok(Some(new_handle))
}
