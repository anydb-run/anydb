use anydb_plan::SystemColumn;

use crate::{eval::eval_row_async, operator::next_boxed};

/// Row slot, column and expression text of one omitted `DEFAULT nextval` value.
type DefaultNextvalSlot = (usize, ColId, String);

/// Whether a catalog default expression calls `nextval`.
fn is_nextval_default(expr: &str) -> bool {
  expr.as_bytes().windows(7).enumerate().any(|(i, w)| {
    w.eq_ignore_ascii_case(b"nextval")
      && expr
        .get(i + 7..)
        .is_some_and(|s| s.trim_start().starts_with('('))
  })
}

/// Evaluates one deferred or eager `nextval` default into the target row.
///
/// A host without sequence services is an error: the stored `nextval(...)`
/// expression text must never become a column value.
async fn eval_default_nextval_li<B: KvStore, H: DmlHostSpi<B>>(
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

/// Unified default evaluation of one omitted column.
///
/// A textual catalog default is opaque SQL: it goes through the host's
/// [`DmlHostSpi::eval_default`] so sequence and routine services stay
/// consistent with the rest of the statement. Every other stored default is
/// used verbatim, and the result follows the same column coercion as an
/// explicit write.
pub(crate) async fn eval_default_cell<B: KvStore, H: DmlHostSpi<B>>(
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
  pub xmin: u64,
  /// `xmax` of the returned row.
  pub xmax: u64,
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
      SystemColumn::Xmin => OwnedDatum::Uint4(sys.xmin as u32),
      SystemColumn::Xmax => OwnedDatum::Uint4(sys.xmax as u32),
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
async fn push_returning_row<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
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

/// Rows produced but not yet exposed by a `RETURNING` batch.
pub(crate) fn pending_returning_row(row_li: &[DataRow], cursor: usize) -> usize {
  row_li.len().saturating_sub(cursor)
}

/// Moves the next bounded `RETURNING` batch out, or ends the statement.
pub(crate) fn take_returning_batch(
  row_li: &mut Vec<DataRow>,
  cursor: &mut usize,
  out_ty: &[SqlType],
  done: &mut bool,
) -> Result<Option<DataChunk>> {
  let Some(slice) = take_row_slice(row_li, cursor) else {
    *done = true;
    return Ok(None);
  };
  Ok(Some(DataChunk::from_row_iter(out_ty.to_vec(), slice)?))
}

/// Evaluates one scalar expression with sequence and advisory replays.
pub(crate) async fn eval_expr_row<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  ctx: &mut ExecContext<D, P, B>,
  expr: &ScalarExpr,
  row: &[OwnedDatum],
) -> Result<OwnedDatum> {
  eval_row_async(ctx, |ctx| expr.eval_in(row, ctx)).await
}

/// Evaluates one predicate with sequence and advisory replays.
pub(crate) async fn eval_pred_row<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  ctx: &mut ExecContext<D, P, B>,
  pred: &Predicate,
  row: &[OwnedDatum],
) -> Result<bool> {
  eval_row_async(ctx, |ctx| pred.matches_in(row, ctx)).await
}

/// Returns the transaction's 64-bit write xid derived from its TSO.
pub(crate) async fn ensure_txn_xid<B: KvStore>(txn: &mut SqlTxn<B>) -> Result<u64> {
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
