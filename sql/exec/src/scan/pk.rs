/// Active declared primary-key column identifiers from `meta`.
///
/// Optimizer and lookup paths treat a malformed descriptor as an unavailable
/// key and decline the optimization. Write paths call [`TableMeta::pk_col_li`]
/// directly so a missing or dropped key column fails explicitly.
pub fn pk_col_li(meta: &TableMeta) -> Option<&[ColId]> {
  meta.pk_col_li().ok().flatten()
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

/// Whether a primary-key column uses TiKV's native signed-integer handle.
pub(crate) fn is_int_handle_ty(ty: SqlType) -> bool {
  anydb_catalog::is_int_handle_type(ty)
}

/// Converts one value into the signed integer a native `IntHandle` carries.
fn pk_signed(val: &OwnedDatum) -> Option<i64> {
  match val {
    OwnedDatum::Bool(v) => Some(i64::from(u8::from(*v))),
    OwnedDatum::Int1(v) => Some(i64::from(*v)),
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    OwnedDatum::Int128(v) => i64::try_from(v.get()).ok(),
    OwnedDatum::Uint1(v) => Some(i64::from(*v)),
    OwnedDatum::Uint2(v) => Some(i64::from(*v)),
    OwnedDatum::Uint4(v) => Some(i64::from(*v)),
    OwnedDatum::Uint8(v) => i64::try_from(*v).ok(),
    OwnedDatum::Uint128(v) => i64::try_from(v.get()).ok(),
    OwnedDatum::Oid(v) => Some(i64::from(*v)),
    _ => None,
  }
}

/// Converts one value into the unsigned integer a comparable key carries.
fn pk_unsigned(val: &OwnedDatum) -> Option<u64> {
  match val {
    OwnedDatum::Bool(v) => Some(u64::from(u8::from(*v))),
    OwnedDatum::Int1(v) => u64::try_from(*v).ok(),
    OwnedDatum::Int2(v) => u64::try_from(*v).ok(),
    OwnedDatum::Int4(v) => u64::try_from(*v).ok(),
    OwnedDatum::Int8(v) => u64::try_from(*v).ok(),
    OwnedDatum::Int128(v) => u64::try_from(v.get()).ok(),
    OwnedDatum::Uint1(v) => Some(u64::from(*v)),
    OwnedDatum::Uint2(v) => Some(u64::from(*v)),
    OwnedDatum::Uint4(v) => Some(u64::from(*v)),
    OwnedDatum::Uint8(v) => Some(*v),
    OwnedDatum::Uint128(v) => u64::try_from(v.get()).ok(),
    OwnedDatum::Oid(v) => Some(u64::from(*v)),
    _ => None,
  }
}

/// Converts one value into the signed wide integer a key column carries.
fn pk_i128(val: &OwnedDatum) -> Option<i128> {
  match val {
    OwnedDatum::Int128(v) => Some(v.get()),
    OwnedDatum::Uint128(v) => i128::try_from(v.get()).ok(),
    other => pk_signed(other).map(i128::from),
  }
}

/// Converts one value into the unsigned wide integer a key column carries.
fn pk_u128(val: &OwnedDatum) -> Option<u128> {
  match val {
    OwnedDatum::Uint128(v) => Some(v.get()),
    OwnedDatum::Int128(v) => u128::try_from(v.get()).ok(),
    other => pk_unsigned(other).map(u128::from),
  }
}

/// Converts one value into the floating point a key column carries.
fn pk_f64(val: &OwnedDatum) -> Option<f64> {
  match val {
    OwnedDatum::Float4(v) => Some(f64::from(*v)),
    OwnedDatum::Float8(v) => Some(*v),
    other => pk_signed(other).map(|value| value as f64),
  }
}

/// Coerces one value into the exact comparable datum of a key column.
///
/// The declared column type decides the representation, so an unsigned column
/// never shares the signed `IntHandle` space and a point lookup built from a
/// differently typed constant still addresses the stored row. A value that the
/// column type cannot represent is rejected instead of silently falling back to
/// its text rendering.
fn coerce_pk_datum(val: &OwnedDatum, col_ty: SqlType) -> Option<Datum<'_>> {
  Some(match col_ty {
    SqlType::Unknown => val.as_datum(),
    SqlType::Bool => Datum::Bool(match val {
      OwnedDatum::Bool(v) => *v,
      other => pk_signed(other)? != 0,
    }),
    SqlType::Int1 => Datum::Int1(i8::try_from(pk_signed(val)?).ok()?),
    SqlType::Int2 | SqlType::Year => Datum::Int2(i16::try_from(pk_signed(val)?).ok()?),
    SqlType::Int4 => Datum::Int4(i32::try_from(pk_signed(val)?).ok()?),
    SqlType::Int8 => Datum::Int8(pk_signed(val)?),
    SqlType::Int128 => Datum::Int128(pk_i128(val)?.into()),
    SqlType::Uint1 => Datum::Uint1(u8::try_from(pk_unsigned(val)?).ok()?),
    SqlType::Uint2 => Datum::Uint2(u16::try_from(pk_unsigned(val)?).ok()?),
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
      Datum::Uint4(u32::try_from(pk_unsigned(val)?).ok()?)
    }
    SqlType::Uint8 | SqlType::Set64 => Datum::Uint8(pk_unsigned(val)?),
    SqlType::Uint128 => Datum::Uint128(pk_u128(val)?.into()),
    SqlType::Oid => Datum::Oid(u32::try_from(pk_unsigned(val)?).ok()?),
    SqlType::Float4 | SqlType::Float8 | SqlType::BinaryFloat | SqlType::BinaryDouble => {
      Datum::Float8(pk_f64(val)?)
    }
    SqlType::Date => Datum::Date(match val {
      OwnedDatum::Date(v) => *v,
      other => i32::try_from(pk_signed(other)?).ok()?,
    }),
    SqlType::Time => Datum::Time(match val {
      OwnedDatum::Time(v) => *v,
      other => pk_signed(other)?,
    }),
    SqlType::Timestamp | SqlType::TimestampTz => Datum::Timestamp(match val {
      OwnedDatum::Timestamp(v) => *v,
      other => Timestamp::from_microsecond(pk_signed(other)?).ok()?,
    }),
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Char
    | SqlType::Bpchar
    | SqlType::Name
    | SqlType::Clob => match val {
      OwnedDatum::Text(v) => Datum::Text(v.as_str()),
      _ => return None,
    },
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => match val {
      OwnedDatum::Bytea(v) => Datum::Bytea(v.as_slice()),
      _ => return None,
    },
    SqlType::Uuid => match val {
      OwnedDatum::Uuid(v) => Datum::Uuid(*v),
      _ => return None,
    },
    SqlType::Jsonb => match val {
      OwnedDatum::Jsonb(v) => Datum::Jsonb(v.as_ref()),
      _ => return None,
    },
    SqlType::Numeric | SqlType::Money => match val {
      OwnedDatum::Numeric(v) => Datum::Numeric(v),
      _ => return None,
    },
    SqlType::Inet | SqlType::Cidr => match val {
      OwnedDatum::Inet(v) => Datum::Inet(*v),
      _ => return None,
    },
    SqlType::Vector => match val {
      OwnedDatum::Vector(v) => Datum::Vector(v.as_slice()),
      _ => return None,
    },
    _ => return None,
  })
}

/// Encodes one primary-key value into the canonical storage [`Handle`].
///
/// Every executor funnels primary keys through this helper so an inserted or
/// copied row is always addressable by point lookups and lookup joins. A
/// signed-integer column keeps TiKV's native `IntHandle`; every other column
/// uses its memcomparable encoding, so unsigned values above `i64::MAX` keep
/// their order instead of sharing the signed handle space.
pub fn pk_handle_of_value(value: &OwnedDatum, col_ty: SqlType) -> Result<Handle> {
  if value.is_null() {
    return Err(Error::Invalid("row has no primary key"));
  }
  if is_int_handle_ty(col_ty)
    && let Some(num) = pk_signed(value)
  {
    return Ok(Handle::Int(num));
  }
  if col_ty == SqlType::Unknown
    && let Some(num) = pk_signed(value)
  {
    return Ok(Handle::Int(num));
  }
  let mut buf = IndexKeyBuf::with_capacity(16);
  encode_pk_col_bytes(value, col_ty, &mut buf)
    .ok_or(Error::Invalid("unsupported primary key type"))?;
  Ok(Handle::Common(buf.into_vec()))
}

/// Encodes one column value into memcomparable key bytes matching `col_ty`.
pub fn encode_pk_col_bytes(val: &OwnedDatum, col_ty: SqlType, out: &mut IndexKeyBuf) -> Option<()> {
  if val.is_null() {
    return encode_key_col_into(Datum::Null, out).ok();
  }
  let datum = coerce_pk_datum(val, col_ty)?;
  encode_key_col_into(datum, out).ok()
}

/// Encodes one declared primary-key tuple into a storage [`Handle`].
///
/// The caller supplies the key columns, so a data-modification statement that
/// carries its own `pk_col_li` never depends on the catalog constraint list.
/// A single component keeps TiKV's native `IntHandle` for signed integers;
/// every multi-column key and every non-signed component is memcomparable.
/// Empty column lists, missing or dropped columns, NULL components and
/// unsupported types are errors rather than a missing handle.
pub fn encode_pk_handle_for_col_li(
  meta: &TableMeta,
  pk_col_li: &[ColId],
  val_li: &[&OwnedDatum],
) -> Result<Handle> {
  if pk_col_li.is_empty() || val_li.len() != pk_col_li.len() {
    return Err(Error::Invalid(
      "primary key column list does not match the value list",
    ));
  }
  if val_li.iter().any(|value| value.is_null()) {
    return Err(Error::Invalid("row has no primary key"));
  }
  if let [single] = val_li {
    let col_ty = pk_col_type(meta, pk_col_li[0])?;
    return pk_handle_of_value(single, col_ty);
  }
  let mut buf = IndexKeyBuf::with_capacity(pk_col_li.len() * 12);
  for (&cid, &val) in pk_col_li.iter().zip(val_li) {
    let col_ty = pk_col_type(meta, cid)?;
    encode_pk_col_bytes(val, col_ty, &mut buf)
      .ok_or(Error::Invalid("unsupported primary key type"))?;
  }
  Ok(Handle::Common(buf.into_vec()))
}

/// Declared type of one primary-key column, rejecting missing or dropped slots.
fn pk_col_type(meta: &TableMeta, col_id: ColId) -> Result<SqlType> {
  match meta.column(col_id) {
    Some(column) if !column.dropped => Ok(column.pg_type),
    _ => Err(Error::Invalid("primary key column is missing from the table")),
  }
}

/// Encodes an already-ordered primary-key tuple into a storage [`Handle`].
///
/// The tuple aligns 1-to-1 with [`TableMeta::pk_col_li`]. `Ok(None)` is
/// returned only when the table declares no primary key; a malformed
/// descriptor, mismatched value count, missing key column, NULL component or
/// unsupported type is an error.
pub fn encode_pk_handle_ordered(
  meta: &TableMeta,
  val_li: &[&OwnedDatum],
) -> Result<Option<Handle>> {
  let Some(pk_li) = meta.pk_col_li()? else {
    return Ok(None);
  };
  if val_li.len() != pk_li.len() {
    return Err(Error::Invalid(
      "primary key value count does not match the table key",
    ));
  }
  encode_pk_handle_for_col_li(meta, pk_li, val_li).map(Some)
}

/// Encodes the declared primary key from column-keyed borrowed row values.
///
/// `Ok(None)` is returned only when `meta` declares no primary key. A missing
/// key value, NULL, malformed descriptor or unsupported type is an error.
pub fn encode_pk_handle_row(
  meta: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> Result<Option<Handle>> {
  let Some(pk_li) = meta.pk_col_li()? else {
    return Ok(None);
  };
  let mut val_li = Vec::with_capacity(pk_li.len());
  for &cid in pk_li {
    let Some((_, value)) = row.iter().find(|(id, _)| *id == cid) else {
      return Err(Error::Invalid(
        "primary key column is missing from the row",
      ));
    };
    val_li.push(value);
  }
  encode_pk_handle_for_col_li(meta, pk_li, &val_li).map(Some)
}

/// Encodes a non-empty strict prefix of a composite primary key into the
/// leading handle bytes shared by every row with that prefix.
///
/// The caller supplies values aligned with the leading columns of
/// `pk_col_li(meta)`. A full tuple is encoded by [`encode_pk_handle_ordered`]
/// instead, because a single signed-integer primary key uses the native
/// `IntHandle` representation rather than the memcomparable encoding.
pub(crate) fn encode_pk_prefix_ordered(
  meta: &TableMeta,
  val_li: &[&OwnedDatum],
) -> Result<Option<Vec<u8>>> {
  let Some(pk_li) = meta.pk_col_li()? else {
    return Ok(None);
  };
  if val_li.is_empty() || val_li.len() >= pk_li.len() {
    return Ok(None);
  }
  if val_li.iter().any(|value| value.is_null()) {
    return Err(Error::Invalid("row has no primary key"));
  }
  let mut buf = IndexKeyBuf::with_capacity(val_li.len() * 12);
  for (&cid, &val) in pk_li.iter().zip(val_li) {
    let col_ty = pk_col_type(meta, cid)?;
    encode_pk_col_bytes(val, col_ty, &mut buf)
      .ok_or(Error::Invalid("unsupported primary key type"))?;
  }
  Ok(Some(buf.into_vec()))
}

/// Declared type of one pushed key or output column.
pub(crate) fn column_ty(table: &TableMeta, col: ColId) -> Result<SqlType> {
  if col == SCOPE_COL_ID {
    return Ok(SqlType::Uint8);
  }
  table
    .column(col)
    .map(|column| column.pg_type)
    .ok_or(Error::Invalid("pushed column is missing from the table"))
}

/// Builds one `ColumnInfo` of a pushed scan.
pub(crate) fn column_info_of(table: &TableMeta, col: ColId, pk_handle: bool) -> Result<ColumnInfo> {
  if col == SCOPE_COL_ID {
    let field = storage_field_type(SqlType::Uint8);
    return Ok(ColumnInfo {
      column_id: i64::from(col.get()),
      tp: field.tp,
      collation: field.collate,
      column_len: field.flen,
      decimal: field.decimal,
      flag: i32::try_from(field.flag).unwrap_or(0),
      elem_li: Vec::new(),
      default_val: Vec::new(),
      pk_handle,
      array: false,
    });
  }
  let column = table
    .column(col)
    .ok_or(Error::Invalid("pushed column is missing from the table"))?;
  let (prec, scale) = if column.pg_type == SqlType::Numeric {
    anydb_plan::numeric_bounds(column.typmod).unzip()
  } else {
    (None, None)
  };
  let numeric_finite = !column.has_non_finite_numeric;
  if !anydb_tuple::is_tikv_table_scan_wire(column.pg_type, prec, scale, numeric_finite) {
    return Err(Error::Invalid(
      "unsupported column type for TiKV table scan",
    ));
  }
  let default_val = match &column.missing_val {
    Some(datum) => {
      anydb_tuple::encode_tikv_column_default(column.pg_type, prec, scale, numeric_finite, datum)
        .ok_or(Error::Invalid(
          "column missing default cannot be encoded for TiKV",
        ))?
    }
    None => Vec::new(),
  };
  let field = match (column.pg_type, prec, scale) {
    (SqlType::Numeric, Some(prec), Some(scale)) => anydb_kv::numeric_field_type(prec, scale),
    _ => storage_field_type(column.pg_type),
  };
  Ok(ColumnInfo {
    column_id: i64::from(col.get()),
    tp: field.tp,
    collation: field.collate,
    column_len: field.flen,
    decimal: field.decimal,
    flag: i32::try_from(field.flag).unwrap_or(0),
    elem_li: Vec::new(),
    default_val,
    pk_handle,
    array: false,
  })
}

/// Wire columns, row types and handle identifiers of one pushed index scan.
pub(crate) type IndexScanColLi = (Vec<ColumnInfo>, Vec<SqlType>, Vec<i64>);

/// Wire columns, row types and handle identifiers of one pushed index scan.
///
/// A signed integer primary key is not stored in a secondary index entry, so
/// TiKV exposes it through the synthetic column `-1` and expects no
/// `primary_column_ids` list; every other key appends its real handle columns.
/// For a Mode A scoped table, `SCOPE_COL_ID` is placed at key column index 0
/// and omitted from `primary_column_ids`.
pub(crate) fn index_scan_col_li(
  table: &TableMeta,
  key_col_li: &[ColId],
  primary_col_id_li: &[ColId],
) -> Result<IndexScanColLi> {
  let scoped = table.scope_id.is_some();
  let handle_col_li: Vec<ColId> = if scoped {
    primary_col_id_li
      .iter()
      .copied()
      .filter(|col| *col != SCOPE_COL_ID)
      .collect()
  } else {
    primary_col_id_li.to_vec()
  };
  let scope_extra = usize::from(scoped);
  let mut column_info_li =
    Vec::with_capacity(scope_extra + key_col_li.len() + handle_col_li.len());
  let mut row_ty = Vec::with_capacity(scope_extra + key_col_li.len() + handle_col_li.len());
  if scoped {
    column_info_li.push(column_info_of(table, SCOPE_COL_ID, false)?);
    row_ty.push(column_ty(table, SCOPE_COL_ID)?);
  }
  for col in key_col_li {
    column_info_li.push(column_info_of(table, *col, false)?);
    row_ty.push(column_ty(table, *col)?);
  }
  let int_handle = !scoped
    && matches!(handle_col_li.as_slice(), [single]
      if table.column(*single).is_some_and(|col| is_int_handle_ty(col.pg_type)));
  let primary_wire_li = if int_handle {
    let pk_col = handle_col_li[0];
    column_info_li.push(ColumnInfo {
      column_id: -1,
      pk_handle: true,
      ..column_info_of(table, pk_col, false)?
    });
    row_ty.push(column_ty(table, pk_col)?);
    Vec::new()
  } else {
    // TiKV's `IndexScanExecutor` treats `pk_handle = true` as the int-handle
    // marker and rejects requests setting both `pk_handle = true` and a
    // non-empty `primary_column_ids` list.
    for col in &handle_col_li {
      column_info_li.push(column_info_of(table, *col, false)?);
      row_ty.push(column_ty(table, *col)?);
    }
    handle_col_li
      .iter()
      .map(|col| i64::from(col.get()))
      .collect()
  };
  Ok((column_info_li, row_ty, primary_wire_li))
}
