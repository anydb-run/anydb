/// Encodes a row range of one columnar chunk without transposing it.
pub fn encode_chunk_range(
  col_ty: &[SqlType],
  chunk: &DataChunk,
  start: usize,
  end: usize,
) -> Result<Vec<u8>> {
  let col_cnt =
    u32::try_from(col_ty.len()).map_err(|_| Error::CorruptSpill("row column count overflow"))?;
  let row_cnt = u32::try_from(end.saturating_sub(start))
    .map_err(|_| Error::CorruptSpill("row count overflow"))?;
  let mut out = Vec::with_capacity(row_cnt.saturating_mul(32) as usize);
  out.extend_from_slice(&col_cnt.to_le_bytes());
  out.extend_from_slice(&row_cnt.to_le_bytes());
  for row in start..end {
    for col in 0..col_ty.len() {
      let value = chunk.datum(row, col).ok_or(Error::RowWidth)?;
      encode_value(value, &mut out)?;
    }
  }
  Ok(out)
}

pub fn encode_row_li(col_ty: &[SqlType], row_li: &[DataRow]) -> Result<Vec<u8>> {
  let col_cnt =
    u32::try_from(col_ty.len()).map_err(|_| Error::CorruptSpill("row column count overflow"))?;
  let row_cnt =
    u32::try_from(row_li.len()).map_err(|_| Error::CorruptSpill("row count overflow"))?;
  let mut out = Vec::with_capacity(row_li.len().saturating_mul(32));
  out.extend_from_slice(&col_cnt.to_le_bytes());
  out.extend_from_slice(&row_cnt.to_le_bytes());
  for row in row_li {
    if row.len() != col_ty.len() {
      return Err(Error::RowWidth);
    }
    for value in row {
      encode_value(value.as_datum(), &mut out)?;
    }
  }
  Ok(out)
}

/// Decodes rows previously written by [`encode_row_li`].
pub fn decode_row_li(raw: &[u8], expected_row_cnt: usize) -> Result<Vec<DataRow>> {
  let col_len = read_u32(raw, 0)? as usize;
  let row_len = read_u32(raw, 4)? as usize;
  if row_len != expected_row_cnt {
    return Err(Error::CorruptSpill("row count does not match the header"));
  }
  let payload_byte = raw.len().saturating_sub(8);
  // A zero-column row is legal (a row with no projected values); only a shape
  // that cannot fit the remaining payload is rejected.
  if row_len.saturating_mul(col_len) > payload_byte {
    return Err(Error::CorruptSpill("row shape exceeds the payload"));
  }
  let mut row_li = Vec::with_capacity(row_len.min(payload_byte));
  let mut offset = 8;
  for _ in 0..row_len {
    let mut row = Vec::with_capacity(col_len.min(payload_byte));
    for _ in 0..col_len {
      let (value, used) = decode_value(raw, offset)?;
      row.push(value);
      offset = offset
        .checked_add(used)
        .ok_or(Error::CorruptSpill("row offset overflow"))?;
    }
    row_li.push(row);
  }
  // A payload that leaves undecoded bytes behind is malformed, not merely
  // shorter: the row count in the header must describe every byte.
  if offset != raw.len() {
    return Err(Error::CorruptSpill("trailing bytes after the last row"));
  }
  Ok(row_li)
}
fn encode_value(value: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  match value {
    Datum::Null => out.push(TAG_NULL),
    Datum::Bool(v) => {
      out.push(TAG_BOOL);
      out.push(u8::from(v));
    }
    Datum::Int1(v) => {
      out.push(TAG_I8);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Int2(v) => {
      out.push(TAG_I16);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Int4(v) => {
      out.push(TAG_I32);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Int8(v) => {
      out.push(TAG_I64);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Uint1(v) => {
      out.push(TAG_U8);
      out.push(v);
    }
    Datum::Uint2(v) => {
      out.push(TAG_U16);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Uint4(v) => {
      out.push(TAG_U32);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Uint8(v) => {
      out.push(TAG_U64);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Int128(v) => {
      out.push(TAG_I128);
      out.extend_from_slice(&v.get().to_le_bytes());
    }
    Datum::Uint128(v) => {
      out.push(TAG_U128);
      out.extend_from_slice(&v.get().to_le_bytes());
    }
    Datum::Float4(v) => {
      out.push(TAG_F32);
      out.extend_from_slice(&v.to_bits().to_le_bytes());
    }
    Datum::Float8(v) => {
      out.push(TAG_F64);
      out.extend_from_slice(&v.to_bits().to_le_bytes());
    }
    Datum::Text(v) => {
      out.push(TAG_TEXT);
      put_byte(out, v.as_bytes())?;
    }
    Datum::Bytea(v) => {
      out.push(TAG_BYTEA);
      put_byte(out, v)?;
    }
    Datum::Uuid(v) => {
      out.push(TAG_UUID);
      out.extend_from_slice(v.as_bytes());
    }
    Datum::Timestamp(v) => {
      out.push(TAG_TIMESTAMP);
      out.extend_from_slice(&v.as_second().to_le_bytes());
      out.extend_from_slice(&v.subsec_nanosecond().to_le_bytes());
    }
    Datum::Date(v) => {
      out.push(TAG_DATE);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Time(v) => {
      out.push(TAG_TIME);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::TimeTz(v, offset) => {
      out.push(TAG_TIMETZ);
      out.extend_from_slice(&v.to_le_bytes());
      out.extend_from_slice(&offset.to_le_bytes());
    }
    Datum::Interval(v) => {
      out.push(TAG_INTERVAL);
      out.extend_from_slice(&v.month.to_le_bytes());
      out.extend_from_slice(&v.day.to_le_bytes());
      out.extend_from_slice(&v.micro.to_le_bytes());
    }
    Datum::Vector(v) => {
      out.push(TAG_VECTOR);
      let dim =
        u32::try_from(v.len()).map_err(|_| Error::CorruptSpill("vector length overflow"))?;
      out.extend_from_slice(&dim.to_le_bytes());
      for element in v {
        out.extend_from_slice(&element.to_bits().to_le_bytes());
      }
    }
    Datum::Oid(v) => {
      out.push(TAG_OID);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Jsonb(v) => {
      out.push(TAG_JSONB);
      put_byte(out, v.as_bytes())?;
    }
    Datum::Inet(v) => {
      out.push(TAG_INET);
      put_byte(out, v.to_string().as_bytes())?;
    }
    Datum::Numeric(v) => match v {
      SqlDecimal::Small(small) => {
        out.push(TAG_NUMERIC_BIN);
        out.extend_from_slice(&small.coef().to_le_bytes());
        out.extend_from_slice(&small.scale().to_le_bytes());
      }
      SqlDecimal::NaN | SqlDecimal::Infinity | SqlDecimal::NegInfinity => {
        out.push(TAG_NUMERIC);
        match v {
          SqlDecimal::NaN => put_byte(out, b"NaN")?,
          SqlDecimal::Infinity => put_byte(out, b"Infinity")?,
          _ => put_byte(out, b"-Infinity")?,
        }
      }
      SqlDecimal::Big(_) => {
        out.push(TAG_NUMERIC);
        let mut text = Vec::with_capacity(32);
        v.write_text_bytes(&mut text);
        put_byte(out, &text)?;
      }
    },
    Datum::Array(v) => {
      out.push(TAG_ARRAY);
      put_byte(out, v.as_bytes())?;
    }
  }
  Ok(())
}

fn decode_value(raw: &[u8], offset: usize) -> Result<(OwnedDatum, usize)> {
  let tag = *raw.get(offset).ok_or(Error::CorruptSpill("value tag"))?;
  let body = offset
    .checked_add(1)
    .ok_or(Error::CorruptSpill("value offset overflow"))?;
  let (value, used) = match tag {
    TAG_NULL => (OwnedDatum::Null, 0),
    TAG_BOOL => (
      OwnedDatum::Bool(*raw.get(body).ok_or(Error::CorruptSpill("bool"))? != 0),
      1,
    ),
    TAG_I8 => (OwnedDatum::Int1(read_i8(raw, body)?), 1),
    TAG_I16 => (OwnedDatum::Int2(read_i16(raw, body)?), 2),
    TAG_I32 => (OwnedDatum::Int4(read_i32(raw, body)?), 4),
    TAG_I64 => (OwnedDatum::Int8(read_i64(raw, body)?), 8),
    TAG_U8 => (OwnedDatum::Uint1(read_u8(raw, body)?), 1),
    TAG_U16 => (OwnedDatum::Uint2(read_u16(raw, body)?), 2),
    TAG_U32 => (OwnedDatum::Uint4(read_u32(raw, body)?), 4),
    TAG_U64 => (OwnedDatum::Uint8(read_u64(raw, body)?), 8),
    TAG_I128 => (OwnedDatum::Int128(read_i128(raw, body)?.into()), 16),
    TAG_U128 => (OwnedDatum::Uint128(read_u128(raw, body)?.into()), 16),
    TAG_F32 => (OwnedDatum::Float4(f32::from_bits(read_u32(raw, body)?)), 4),
    TAG_F64 => (OwnedDatum::Float8(f64::from_bits(read_u64(raw, body)?)), 8),
    TAG_TEXT => {
      let (payload, used) = read_byte(raw, body)?;
      let text = from_utf8(payload).map_err(|_| Error::CorruptSpill("text is not UTF-8"))?;
      (OwnedDatum::Text(text.to_owned().into()), used)
    }
    TAG_BYTEA => {
      let (payload, used) = read_byte(raw, body)?;
      (OwnedDatum::Bytea(payload.to_vec().into()), used)
    }
    TAG_UUID => {
      let end = body.checked_add(16).ok_or(Error::CorruptSpill("uuid"))?;
      let raw_uuid: [u8; 16] = raw
        .get(body..end)
        .and_then(|slice| <[u8; 16]>::try_from(slice).ok())
        .ok_or(Error::CorruptSpill("uuid"))?;
      (OwnedDatum::Uuid(Uuid::from_bytes(raw_uuid)), 16)
    }
    TAG_TIMESTAMP => {
      let second = read_i64(raw, body)?;
      let nano = read_i32(
        raw,
        body
          .checked_add(8)
          .ok_or(Error::CorruptSpill("timestamp"))?,
      )?;
      let value = Timestamp::new(second, nano).map_err(|_| Error::CorruptSpill("timestamp"))?;
      (OwnedDatum::Timestamp(value), 12)
    }
    TAG_DATE => (OwnedDatum::Date(read_i32(raw, body)?), 4),
    TAG_TIME => (OwnedDatum::Time(read_i64(raw, body)?), 8),
    TAG_TIMETZ => {
      let micro = read_i64(raw, body)?;
      let offset = read_i32(
        raw,
        body.checked_add(8).ok_or(Error::CorruptSpill("timetz"))?,
      )?;
      (OwnedDatum::TimeTz(micro, offset), 12)
    }
    TAG_INTERVAL => {
      let month = read_i32(raw, body)?;
      let day = read_i32(
        raw,
        body.checked_add(4).ok_or(Error::CorruptSpill("interval"))?,
      )?;
      let micro = read_i64(
        raw,
        body.checked_add(8).ok_or(Error::CorruptSpill("interval"))?,
      )?;
      (
        OwnedDatum::Interval(anydb_base::SqlInterval { month, day, micro }),
        16,
      )
    }
    TAG_VECTOR => {
      let dim = read_u32(raw, body)? as usize;
      let start = body.checked_add(4).ok_or(Error::CorruptSpill("vector"))?;
      let max_elem = raw.len().saturating_sub(start) / 4;
      let mut value = Vec::with_capacity(dim.min(max_elem));
      let mut cursor = start;
      for _ in 0..dim {
        value.push(f32::from_bits(read_u32(raw, cursor)?));
        cursor = cursor.checked_add(4).ok_or(Error::CorruptSpill("vector"))?;
      }
      let used = dim
        .checked_mul(4)
        .and_then(|byte| byte.checked_add(4))
        .ok_or(Error::CorruptSpill("vector"))?;
      (OwnedDatum::Vector(value), used)
    }
    TAG_OID => (OwnedDatum::Oid(read_u32(raw, body)?), 4),
    TAG_JSONB => {
      let (payload, used) = read_byte(raw, body)?;
      let doc = JsonbDoc::from_vec(payload.to_vec()).ok_or(Error::CorruptSpill("jsonb"))?;
      (OwnedDatum::Jsonb(doc), used)
    }
    TAG_INET => {
      let (payload, used) = read_byte(raw, body)?;
      let text = from_utf8(payload).map_err(|_| Error::CorruptSpill("inet is not UTF-8"))?;
      let net = text
        .parse()
        .map_err(|_| Error::CorruptSpill("inet is invalid"))?;
      (OwnedDatum::Inet(net), used)
    }
    TAG_NUMERIC => {
      let (payload, used) = read_byte(raw, body)?;
      let text = from_utf8(payload).map_err(|_| Error::CorruptSpill("numeric is not UTF-8"))?;
      let num = match text {
        "NaN" => SqlDecimal::NaN,
        "Infinity" => SqlDecimal::Infinity,
        "-Infinity" => SqlDecimal::NegInfinity,
        _ => {
          let decimal: bigdecimal::BigDecimal =
            FromStr::from_str(text).map_err(|_| Error::CorruptSpill("numeric is invalid"))?;
          SqlDecimal::finite(decimal)
        }
      };
      (OwnedDatum::Numeric(num), used)
    }
    TAG_NUMERIC_BIN => {
      let coef = read_i128(raw, body)?;
      let scale = read_i16(
        raw,
        body.checked_add(16).ok_or(Error::CorruptSpill("numeric"))?,
      )?;
      (OwnedDatum::Numeric(SqlDecimal::small(coef, scale)), 18)
    }
    TAG_ARRAY => {
      let (payload, used) = read_byte(raw, body)?;
      let arr = SqlArray::from_raw_bytes(payload.to_vec().into())
        .ok_or(Error::CorruptSpill("array is invalid"))?;
      (OwnedDatum::Array(arr), used)
    }
    _ => return Err(Error::CorruptSpill("unknown value tag")),
  };
  Ok((value, used + 1))
}

fn put_byte(out: &mut Vec<u8>, raw: &[u8]) -> Result<()> {
  let len = u32::try_from(raw.len()).map_err(|_| Error::CorruptSpill("payload length overflow"))?;
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(raw);
  Ok(())
}

fn read_byte(raw: &[u8], offset: usize) -> Result<(&[u8], usize)> {
  let len = read_u32(raw, offset)? as usize;
  let start = offset
    .checked_add(4)
    .ok_or(Error::CorruptSpill("byte offset overflow"))?;
  let end = start
    .checked_add(len)
    .ok_or(Error::CorruptSpill("byte length overflow"))?;
  let payload = raw
    .get(start..end)
    .ok_or(Error::CorruptSpill("byte payload"))?;
  Ok((
    payload,
    len
      .checked_add(4)
      .ok_or(Error::CorruptSpill("byte length overflow"))?,
  ))
}

fn read_u8(raw: &[u8], offset: usize) -> Result<u8> {
  raw.get(offset).copied().ok_or(Error::CorruptSpill("u8"))
}

fn read_i8(raw: &[u8], offset: usize) -> Result<i8> {
  read_u8(raw, offset).map(|value| value as i8)
}

fn read_u16(raw: &[u8], offset: usize) -> Result<u16> {
  array::<2>(raw, offset).map(u16::from_le_bytes)
}

fn read_i16(raw: &[u8], offset: usize) -> Result<i16> {
  array::<2>(raw, offset).map(i16::from_le_bytes)
}

fn read_u32(raw: &[u8], offset: usize) -> Result<u32> {
  array::<4>(raw, offset).map(u32::from_le_bytes)
}

fn read_i32(raw: &[u8], offset: usize) -> Result<i32> {
  array::<4>(raw, offset).map(i32::from_le_bytes)
}

fn read_u64(raw: &[u8], offset: usize) -> Result<u64> {
  array::<8>(raw, offset).map(u64::from_le_bytes)
}

fn read_i64(raw: &[u8], offset: usize) -> Result<i64> {
  array::<8>(raw, offset).map(i64::from_le_bytes)
}

fn read_u128(raw: &[u8], offset: usize) -> Result<u128> {
  array::<16>(raw, offset).map(u128::from_le_bytes)
}

fn read_i128(raw: &[u8], offset: usize) -> Result<i128> {
  array::<16>(raw, offset).map(i128::from_le_bytes)
}

fn array<const N: usize>(raw: &[u8], offset: usize) -> Result<[u8; N]> {
  let end = offset
    .checked_add(N)
    .ok_or(Error::CorruptSpill("fixed field offset overflow"))?;
  raw
    .get(offset..end)
    .and_then(|slice| <[u8; N]>::try_from(slice).ok())
    .ok_or(Error::CorruptSpill("fixed field"))
}
