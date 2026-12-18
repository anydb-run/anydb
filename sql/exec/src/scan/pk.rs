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
pub fn encode_pk_handle_for_col_li(
  meta: &TableMeta,
  pk_col_li: &[ColId],
  val_li: &[&OwnedDatum],
) -> Option<Handle> {
  if pk_col_li.is_empty() || val_li.len() != pk_col_li.len() {
    return None;
  }
  if let [single] = val_li {
    let col_ty = meta
      .column(pk_col_li[0])
      .map_or(SqlType::Unknown, |col| col.pg_type);
    return pk_handle_of_value(single, col_ty).ok();
  }
  let mut buf = IndexKeyBuf::with_capacity(pk_col_li.len() * 12);
  for (&cid, &val) in pk_col_li.iter().zip(val_li) {
    let col_ty = meta.column(cid).map_or(SqlType::Unknown, |col| col.pg_type);
    encode_pk_col_bytes(val, col_ty, &mut buf)?;
  }
  Some(Handle::Common(buf.into_vec()))
}

/// Encodes an already-ordered primary-key tuple (aligning 1-to-1 with `pk_col_li(meta)`)
/// into a storage [`Handle`], or `None` if `meta` has no primary key or any component is invalid.
pub fn encode_pk_handle_ordered(meta: &TableMeta, val_li: &[&OwnedDatum]) -> Option<Handle> {
  let pk_li = pk_col_li(meta)?;
  encode_pk_handle_for_col_li(meta, pk_li, val_li)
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
) -> Option<Vec<u8>> {
  let pk_li = pk_col_li(meta)?;
  if val_li.is_empty() || val_li.len() >= pk_li.len() {
    return None;
  }
  let mut buf = IndexKeyBuf::with_capacity(val_li.len() * 12);
  for (&cid, &val) in pk_li.iter().zip(val_li) {
    let col_ty = meta.column(cid).map_or(SqlType::Unknown, |col| col.pg_type);
    encode_pk_col_bytes(val, col_ty, &mut buf)?;
  }
  Some(buf.into_vec())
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
  let field = storage_field_type(column_ty(table, col)?);
  Ok(ColumnInfo {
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
  })
}

/// Wire columns, row types and handle identifiers of one pushed index scan.
pub(crate) type IndexScanColLi = (Vec<ColumnInfo>, Vec<SqlType>, Vec<i64>);

/// Wire columns, row types and handle identifiers of one pushed index scan.
///
/// A signed integer primary key is not stored in a secondary index entry, so
/// TiKV exposes it through the synthetic column `-1` and expects no
/// `primary_column_ids` list; every other key appends its real handle columns.
pub(crate) fn index_scan_col_li(
  table: &TableMeta,
  key_col_li: &[ColId],
  primary_col_id_li: &[ColId],
) -> Result<IndexScanColLi> {
  let mut column_info_li = Vec::with_capacity(key_col_li.len() + primary_col_id_li.len());
  let mut row_ty = Vec::with_capacity(key_col_li.len() + primary_col_id_li.len());
  for col in key_col_li {
    column_info_li.push(column_info_of(table, *col, false)?);
    row_ty.push(column_ty(table, *col)?);
  }
  let int_handle = matches!(primary_col_id_li, [single]
    if table.column(*single).is_some_and(|col| is_int_handle_ty(col.pg_type)));
  let primary_wire_li = if int_handle {
    let pk_col = primary_col_id_li[0];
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
    for col in primary_col_id_li {
      column_info_li.push(column_info_of(table, *col, false)?);
      row_ty.push(column_ty(table, *col)?);
    }
    primary_col_id_li
      .iter()
      .map(|col| i64::from(col.get()))
      .collect()
  };
  Ok((column_info_li, row_ty, primary_wire_li))
}
