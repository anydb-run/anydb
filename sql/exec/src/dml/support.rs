/// Row slot, column, expression text and stored fallback of one omitted
/// `DEFAULT nextval` value.
type DefaultNextvalSlot = (usize, ColId, String, OwnedDatum);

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
/// A host without sequence services returns `None`; the stored expression is
/// then preserved instead of inventing a value.
async fn eval_default_nextval_li<H: DmlHostSpi>(
  entry_li: &mut [DefaultNextvalSlot],
  full_row: &mut DataRow,
  host: &mut H,
) -> Result<()> {
  for (slot, _, expr, fallback) in entry_li.iter() {
    let value = host
      .eval_default(expr)
      .await?
      .unwrap_or_else(|| fallback.clone());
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

/// Builds one deferred identity descriptor.
pub fn deferred_auto_id(
  cache: impl Into<Rc<AutoIdCache>>,
  key: AutoIdKey,
  kind: AutoIdKind,
  col: usize,
  defer: bool,
) -> DeferredAutoId {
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
enum BareSide {
  /// Read the pre-statement row.
  Old,
  /// Read the post-statement row.
  New,
}

/// Evaluates one `RETURNING` projection over the old and new row.
fn push_returning_row<D: SqlDialect, P: SysViewHostSpi>(
  out: &mut Vec<DataRow>,
  returning: Option<&ReturningSpec>,
  old_row: &[OwnedDatum],
  new_row: &[OwnedDatum],
  bare: BareSide,
  ctx: &ExecContext<D, P>,
) -> Result<()> {
  let Some(returning) = returning else {
    return Ok(());
  };
  let item_li = &returning.item_li;
  let mut row = Vec::with_capacity(item_li.len());
  if returning.old_new {
    let mut joined = Vec::with_capacity(old_row.len() + new_row.len());
    joined.extend_from_slice(old_row);
    joined.extend_from_slice(new_row);
    for item in item_li {
      row.push(item.eval_in(&joined, ctx)?);
    }
  } else {
    let source = match bare {
      BareSide::Old => old_row,
      BareSide::New => new_row,
    };
    for item in item_li {
      row.push(item.eval_in(source, ctx)?);
    }
  }
  out.push(row);
  Ok(())
}

/// Rejects a SQL NULL in a non-dropped `NOT NULL` column.
///
/// The row is aligned with `projection` by column identifier, never with
/// `meta.column_li` positionally: a table that executed `DROP COLUMN` keeps
/// the dropped slot in the descriptor, so a positional `zip` would validate
/// every value against the wrong column.
fn validate_not_null(store: &TableStore, projection: &[ColId], row: &[OwnedDatum]) -> Result<()> {
  for (col, value) in projection.iter().zip(row) {
    let Some(column) = store.meta().column(*col) else {
      continue;
    };
    if !column.dropped && column.not_null && value.is_null() {
      return Err(Error::Invalid(
        "null value in column violates not-null constraint",
      ));
    }
  }
  Ok(())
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

/// Builds the payload of a row moving to another partition.
///
/// A narrow projection is merged over the fresh full payload so untouched
/// columns keep their committed value instead of falling back to a default.
fn moved_value_li(
  fresh: &FreshRow,
  projection: &[ColId],
  new_row: &[OwnedDatum],
  full: &[ColId],
) -> Vec<(ColId, OwnedDatum)> {
  if projection == full {
    return value_li_of(projection, new_row);
  }
  let mut merged = fresh.value_li.clone();
  for (col, value) in projection.iter().zip(new_row) {
    if let Some(slot) = merged.iter_mut().find(|(id, _)| id == col) {
      slot.1 = value.clone();
    }
  }
  merged
}

/// Projects a row into the `(column, value)` pairs the store expects.
fn value_li_of(projection: &[ColId], row: &[OwnedDatum]) -> Vec<(ColId, OwnedDatum)> {
  projection
    .iter()
    .copied()
    .zip(row.iter().cloned())
    .collect()
}
