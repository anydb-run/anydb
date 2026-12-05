fn encode_value(value: &OwnedDatum, out: &mut Vec<u8>) {
  match value {
    OwnedDatum::Null => out.push(TAG_NULL),
    OwnedDatum::Bool(v) => {
      out.push(TAG_BOOL);
      out.push(u8::from(*v));
    }
    OwnedDatum::Int1(v) => {
      out.push(TAG_I8);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Int2(v) => {
      out.push(TAG_I16);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Int4(v) => {
      out.push(TAG_I32);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Int8(v) => {
      out.push(TAG_I64);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Uint1(v) => {
      out.push(TAG_U8);
      out.push(*v);
    }
    OwnedDatum::Uint2(v) => {
      out.push(TAG_U16);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Uint4(v) => {
      out.push(TAG_U32);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Uint8(v) => {
      out.push(TAG_U64);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Int128(v) => {
      out.push(TAG_I128);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Uint128(v) => {
      out.push(TAG_U128);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Float4(v) => {
      out.push(TAG_F32);
      out.extend_from_slice(&v.to_bits().to_le_bytes());
    }
    OwnedDatum::Float8(v) => {
      out.push(TAG_F64);
      out.extend_from_slice(&v.to_bits().to_le_bytes());
    }
    OwnedDatum::Text(v) => {
      out.push(TAG_TEXT);
      put_byte(out, v.as_bytes());
    }
    OwnedDatum::Bytea(v) => {
      out.push(TAG_BYTEA);
      put_byte(out, v);
    }
    OwnedDatum::Uuid(v) => {
      out.push(TAG_UUID);
      out.extend_from_slice(v.as_bytes());
    }
    OwnedDatum::Timestamp(v) => {
      out.push(TAG_TIMESTAMP);
      out.extend_from_slice(&v.as_second().to_le_bytes());
      out.extend_from_slice(&v.subsec_nanosecond().to_le_bytes());
    }
    OwnedDatum::Date(v) => {
      out.push(TAG_DATE);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Time(v) => {
      out.push(TAG_TIME);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::TimeTz(v, offset) => {
      out.push(TAG_TIMETZ);
      out.extend_from_slice(&v.to_le_bytes());
      out.extend_from_slice(&offset.to_le_bytes());
    }
    OwnedDatum::Interval(v) => {
      out.push(TAG_INTERVAL);
      out.extend_from_slice(&v.month.to_le_bytes());
      out.extend_from_slice(&v.day.to_le_bytes());
      out.extend_from_slice(&v.micro.to_le_bytes());
    }
    OwnedDatum::Vector(v) => {
      out.push(TAG_VECTOR);
      out.extend_from_slice(&(v.len() as u32).to_le_bytes());
      for element in v {
        out.extend_from_slice(&element.to_bits().to_le_bytes());
      }
    }
    OwnedDatum::Oid(v) => {
      out.push(TAG_OID);
      out.extend_from_slice(&v.to_le_bytes());
    }
    OwnedDatum::Jsonb(v) => {
      out.push(TAG_JSONB);
      put_byte(out, v);
    }
    OwnedDatum::Inet(v) => {
      out.push(TAG_INET);
      put_byte(out, v.to_string().as_bytes());
    }
    OwnedDatum::Numeric(v) => {
      out.push(TAG_NUMERIC);
      match v {
        SqlDecimal::NaN => put_byte(out, b"NaN"),
        SqlDecimal::Infinity => put_byte(out, b"Infinity"),
        SqlDecimal::NegInfinity => put_byte(out, b"-Infinity"),
        SqlDecimal::Small { .. } | SqlDecimal::Big(_) => {
          let mut text = Vec::with_capacity(32);
          v.write_text_bytes(&mut text);
          put_byte(out, &text);
        }
      }
    }
    OwnedDatum::Array(v) => {
      out.push(TAG_ARRAY);
      put_byte(out, v.as_bytes());
    }
  }
}

fn decode_value(raw: &[u8], offset: usize) -> Result<(OwnedDatum, usize)> {
  let tag = *raw.get(offset).ok_or(Error::CorruptSpill("value tag"))?;
  let body = offset.saturating_add(1);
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
    TAG_I128 => (OwnedDatum::Int128(read_i128(raw, body)?), 16),
    TAG_U128 => (OwnedDatum::Uint128(read_u128(raw, body)?), 16),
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
      let raw_uuid: [u8; 16] = raw
        .get(body..body + 16)
        .and_then(|slice| <[u8; 16]>::try_from(slice).ok())
        .ok_or(Error::CorruptSpill("uuid"))?;
      (OwnedDatum::Uuid(Uuid::from_bytes(raw_uuid)), 16)
    }
    TAG_TIMESTAMP => {
      let seconds = read_i64(raw, body)?;
      let nanos = read_i32(raw, body + 8)?;
      let value = Timestamp::new(seconds, nanos).map_err(|_| Error::CorruptSpill("timestamp"))?;
      (OwnedDatum::Timestamp(value), 12)
    }
    TAG_DATE => (OwnedDatum::Date(read_i32(raw, body)?), 4),
    TAG_TIME => (OwnedDatum::Time(read_i64(raw, body)?), 8),
    TAG_TIMETZ => {
      let micro = read_i64(raw, body)?;
      let offset = read_i32(raw, body + 8)?;
      (OwnedDatum::TimeTz(micro, offset), 12)
    }
    TAG_INTERVAL => {
      let month = read_i32(raw, body)?;
      let day = read_i32(raw, body + 4)?;
      let micro = read_i64(raw, body + 8)?;
      (
        OwnedDatum::Interval(anydb_base::SqlInterval { month, day, micro }),
        16,
      )
    }
    TAG_VECTOR => {
      let dim = read_u32(raw, body)? as usize;
      let max_elem = raw.len().saturating_sub(body + 4) / 4;
      let mut value = Vec::with_capacity(dim.min(max_elem));
      let mut cursor = body + 4;
      for _ in 0..dim {
        value.push(f32::from_bits(read_u32(raw, cursor)?));
        cursor += 4;
      }
      (OwnedDatum::Vector(value), 4 + dim * 4)
    }
    TAG_OID => (OwnedDatum::Oid(read_u32(raw, body)?), 4),
    TAG_JSONB => {
      let (payload, used) = read_byte(raw, body)?;
      (OwnedDatum::Jsonb(payload.to_vec().into()), used)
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

fn put_byte(out: &mut Vec<u8>, raw: &[u8]) {
  out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
  out.extend_from_slice(raw);
}

fn read_byte(raw: &[u8], offset: usize) -> Result<(&[u8], usize)> {
  let len = read_u32(raw, offset)? as usize;
  let start = offset + 4;
  let payload = raw
    .get(start..start + len)
    .ok_or(Error::CorruptSpill("byte payload"))?;
  Ok((payload, 4 + len))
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
  raw
    .get(offset..offset + N)
    .and_then(|slice| <[u8; N]>::try_from(slice).ok())
    .ok_or(Error::CorruptSpill("fixed field"))
}
