use anydb_plan::SystemColumn;

use crate::eval::eval_row_async;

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
  /// System-column values of this row.
  pub sys: ReturningSys,
}

impl<'a> ReturningTail<'a> {
  /// Builds a tail without `FROM`/`USING` columns.
  pub(crate) const fn new(side: BareSide, sys: ReturningSys) -> Self {
    Self {
      extra: &[],
      side,
      sys,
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
fn append_sys_col(row: &mut Vec<OwnedDatum>, sys_col_li: &[SystemColumn], sys: ReturningSys) {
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
  if !returning.returning_into_li.is_empty()
    && returning.returning_into_li.len() != item_li.len()
  {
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
    append_sys_col(&mut combined, &returning.sys_col_li, tail.sys);
    combined.extend_from_slice(new_row);
    append_sys_col(&mut combined, &returning.sys_col_li, tail.sys);
    for item in item_li {
      row.push(eval_row_async(ctx, |ctx| item.eval_in(&combined, ctx)).await?);
    }
  } else {
    let side = match tail.side {
      BareSide::Old => old_row,
      BareSide::New => new_row,
    };
    let mut source = Vec::with_capacity(
      side
        .len()
        .saturating_add(returning.sys_col_li.len())
        .saturating_add(tail.extra.len()),
    );
    source.extend_from_slice(side);
    append_sys_col(&mut source, &returning.sys_col_li, tail.sys);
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

/// Narrows a transaction timestamp to the 32-bit `xid` reported by `RETURNING`.
pub(crate) fn txn_xid<B: KvClient>(txn: &SqlTxn<B>) -> u32 {
  u32::try_from(txn.start_ts() & u64::from(u32::MAX))
    .unwrap_or(u32::MAX)
    .max(1)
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
    .ok_or(Error::Invalid("unsupported primary key type"))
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
  handle_from_datum(raw, store.meta().handle_kind())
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
  spec
    .store
    .insert(txn, &new_handle, &value_li)
    .map_err(Error::from)?;
  Ok(Some(new_handle))
}
