//! Compact O(1) row wire constants, LE datum codecs, and schema slot helpers for `anydb_spi_rel`.

use anydb_spi_type::{
  ColId, ColSchema, CompactI128, CompactU128, Datum, Hash16, InetAddr, KeyspaceId,
  ROW_CHECKSUM_TRAILER_LEN, RowChecksumErr, RowKeyAad, RowScratch, SqlInterval, SqlType, TypeErr,
  TypeResult, UuidBytes, verify_row_checksum_trailer, write_row_checksum_trailer,
};

/// Top 3-bit version prefix (`0xC0`) of the SPI relational compact row format.
pub const ROW_VERSION: u8 = 0xC0;

const _: () = assert!(ROW_VERSION == 0xC0 && ROW_VERSION != 0xA0);
pub(crate) const ROW_VERSION_MASK: u8 = 0xE0;
pub(crate) const FLAG_HAS_NULL: u8 = 0x01;
pub(crate) const FLAG_BIG_OFF: u8 = 0x02;
pub(crate) const FLAG_SCHEMA_DENSE: u8 = 0x04;
pub(crate) const FLAG_DENSE_IDS: u8 = 0x08;
pub(crate) const FLAG_BIG_IDS: u8 = 0x10;
pub(crate) const FLAG_MASK: u8 =
  FLAG_HAS_NULL | FLAG_BIG_OFF | FLAG_SCHEMA_DENSE | FLAG_DENSE_IDS | FLAG_BIG_IDS;
pub(crate) const EXT_COL_CNT_SENTINEL: u8 = 0xFF;

/// AAD used by compatibility helpers that encode and decode the canonical frame image.
#[inline]
pub(crate) fn default_row_aad<'a>() -> RowKeyAad<'a> {
  RowKeyAad::new(KeyspaceId::default(), b"")
}

#[inline]
pub(crate) fn map_checksum_err(err: RowChecksumErr) -> TypeErr {
  match err {
    RowChecksumErr::Length(_) => {
      TypeErr::InvalidValue("compact row checksum trailer length invalid")
    }
    RowChecksumErr::Header(_) => TypeErr::InvalidValue("compact row checksum header invalid"),
    RowChecksumErr::Mismatch { .. } => TypeErr::InvalidValue("compact row checksum mismatch"),
    RowChecksumErr::KeyLenOverflow => TypeErr::Overflow,
  }
}

/// Appends the mandatory AAD-bound 13-byte checksum trailer to the frame at `frame_start`.
pub(crate) fn append_row_trailer(
  out: &mut Vec<u8>,
  frame_start: usize,
  aad: RowKeyAad<'_>,
) -> TypeResult<()> {
  let body_len = out.len() - frame_start;
  let total_len = body_len
    .checked_add(ROW_CHECKSUM_TRAILER_LEN)
    .and_then(|len| frame_start.checked_add(len))
    .ok_or(TypeErr::Overflow)?;
  out.resize(total_len, 0);
  write_row_checksum_trailer(&mut out[frame_start..], body_len, 0, aad).map_err(map_checksum_err)
}

/// Verifies the mandatory checksum trailer and returns the body slice without it.
pub(crate) fn verify_row_frame<'a>(bytes: &'a [u8], aad: RowKeyAad<'_>) -> TypeResult<&'a [u8]> {
  let body_len = bytes
    .len()
    .checked_sub(ROW_CHECKSUM_TRAILER_LEN)
    .ok_or(TypeErr::InvalidValue(
      "compact row checksum trailer length invalid",
    ))?;
  verify_row_checksum_trailer(bytes, body_len, aad).map_err(map_checksum_err)?;
  Ok(&bytes[..body_len])
}

pub(crate) const TAG_NULL: u8 = 0;
pub(crate) const TAG_BOOL: u8 = 1;
pub(crate) const TAG_INT1: u8 = 2;
pub(crate) const TAG_UINT1: u8 = 3;
pub(crate) const TAG_INT2: u8 = 4;
pub(crate) const TAG_UINT2: u8 = 5;
pub(crate) const TAG_INT4: u8 = 6;
pub(crate) const TAG_UINT4: u8 = 7;
pub(crate) const TAG_INT8: u8 = 8;
pub(crate) const TAG_UINT8: u8 = 9;
pub(crate) const TAG_INT128: u8 = 10;
pub(crate) const TAG_UINT128: u8 = 11;
pub(crate) const TAG_FLOAT4: u8 = 12;
pub(crate) const TAG_FLOAT8: u8 = 13;
pub(crate) const TAG_TEXT: u8 = 14;
pub(crate) const TAG_BYTEA: u8 = 15;
pub(crate) const TAG_UUID: u8 = 16;
pub(crate) const TAG_TIMESTAMP: u8 = 17;
pub(crate) const TAG_DATE: u8 = 18;
pub(crate) const TAG_TIME: u8 = 19;
pub(crate) const TAG_TIMETZ: u8 = 20;
pub(crate) const TAG_INTERVAL: u8 = 21;
pub(crate) const TAG_VECTOR: u8 = 22;
pub(crate) const TAG_OID: u8 = 23;
pub(crate) const TAG_JSONB: u8 = 24;
pub(crate) const TAG_INET: u8 = 25;
pub(crate) const TAG_NUMERIC: u8 = 26;
pub(crate) const TAG_ARRAY: u8 = 27;
pub(crate) const TAG_MACADDR: u8 = 28;
pub(crate) const TAG_MACADDR8: u8 = 29;
pub(crate) const TAG_BIT: u8 = 30;
pub(crate) const TAG_TSVECTOR: u8 = 31;
pub(crate) const TAG_TSQUERY: u8 = 32;
pub(crate) const TAG_HASH16: u8 = 33;
pub(crate) const TAG_HASH32: u8 = 34;

#[inline]
pub(crate) const fn base_header_len(col_cnt: usize) -> usize {
  if col_cnt < EXT_COL_CNT_SENTINEL as usize {
    2
  } else {
    4
  }
}

#[inline]
pub(crate) fn write_header(buf: &mut [u8], pos: &mut usize, flags: u8, col_cnt: usize) {
  buf[*pos] = ROW_VERSION | flags;
  if col_cnt < EXT_COL_CNT_SENTINEL as usize {
    buf[*pos + 1] = col_cnt as u8;
    *pos += 2;
  } else {
    buf[*pos + 1] = EXT_COL_CNT_SENTINEL;
    let cnt = (col_cnt as u16).to_le_bytes();
    buf[*pos + 2] = cnt[0];
    buf[*pos + 3] = cnt[1];
    *pos += 4;
  }
}

#[inline]
pub(crate) fn write_offset_le(buf: &mut [u8], pos: &mut usize, big_off: bool, offset: usize) {
  if big_off {
    let raw = (offset as u32).to_le_bytes();
    buf[*pos..*pos + 4].copy_from_slice(&raw);
    *pos += 4;
  } else {
    let raw = (offset as u16).to_le_bytes();
    buf[*pos..*pos + 2].copy_from_slice(&raw);
    *pos += 2;
  }
}

#[inline]
pub(crate) fn offset_at_le(raw: &[u8], big_off: bool, index: usize) -> Option<usize> {
  if big_off {
    raw
      .as_chunks::<4>()
      .0
      .get(index)
      .map(|c| u32::from_le_bytes(*c) as usize)
  } else {
    raw
      .as_chunks::<2>()
      .0
      .get(index)
      .map(|c| usize::from(u16::from_le_bytes(*c)))
  }
}

#[inline]
pub(crate) fn id_at_le(raw: &[u8], wide: bool, index: usize) -> Option<u32> {
  if wide {
    raw
      .as_chunks::<4>()
      .0
      .get(index)
      .map(|c| u32::from_le_bytes(*c))
  } else {
    raw.get(index).map(|b| u32::from(*b))
  }
}

#[inline]
pub(crate) const fn fixed_byte_width(ty: SqlType) -> Option<usize> {
  if ty.is_array() || matches!(ty, SqlType::AnyArray) {
    return None;
  }
  match ty {
    SqlType::Bool | SqlType::Int1 | SqlType::Uint1 => Some(1),
    SqlType::Int2 | SqlType::Uint2 | SqlType::Year => Some(2),
    SqlType::Int4
    | SqlType::Uint4
    | SqlType::Float4
    | SqlType::BinaryFloat
    | SqlType::Oid
    | SqlType::Date
    | SqlType::Xid
    | SqlType::Cid
    | SqlType::Regproc
    | SqlType::Regprocedure
    | SqlType::Regoper
    | SqlType::Regoperator
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regconfig
    | SqlType::Regdictionary
    | SqlType::Regnamespace
    | SqlType::Regrole
    | SqlType::Regcollation => Some(4),
    SqlType::Int8
    | SqlType::Uint8
    | SqlType::Float8
    | SqlType::BinaryDouble
    | SqlType::Timestamp
    | SqlType::TimestampTz
    | SqlType::Time
    | SqlType::Set64
    | SqlType::PgLsn
    | SqlType::Xid8 => Some(8),
    SqlType::TimeTz => Some(12),
    SqlType::Int128 | SqlType::Uint128 | SqlType::Uuid | SqlType::Hash16 | SqlType::Interval => {
      Some(16)
    }
    SqlType::Hash32 => Some(32),
    SqlType::MacAddr => Some(6),
    SqlType::MacAddr8 => Some(8),
    _ => None,
  }
}

#[inline]
pub(crate) const fn tag_for_sql_type(ty: SqlType) -> TypeResult<u8> {
  if ty.is_array() || matches!(ty, SqlType::AnyArray) {
    return Ok(TAG_ARRAY);
  }
  Ok(match ty {
    SqlType::Bool => TAG_BOOL,
    SqlType::Int1 => TAG_INT1,
    SqlType::Uint1 => TAG_UINT1,
    SqlType::Int2 | SqlType::Year => TAG_INT2,
    SqlType::Uint2 => TAG_UINT2,
    SqlType::Int4 => TAG_INT4,
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => TAG_UINT4,
    SqlType::Int8 => TAG_INT8,
    SqlType::Uint8 | SqlType::Set64 | SqlType::PgLsn | SqlType::Xid8 => TAG_UINT8,
    SqlType::Int128 => TAG_INT128,
    SqlType::Uint128 => TAG_UINT128,
    SqlType::Float4 | SqlType::BinaryFloat => TAG_FLOAT4,
    SqlType::Float8 | SqlType::BinaryDouble => TAG_FLOAT8,
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Char
    | SqlType::Bpchar
    | SqlType::Name
    | SqlType::Clob
    | SqlType::Citext
    | SqlType::Hstore
    | SqlType::Cstring
    | SqlType::Unknown
    | SqlType::Json
    | SqlType::Xml => TAG_TEXT,
    SqlType::MacAddr => TAG_MACADDR,
    SqlType::MacAddr8 => TAG_MACADDR8,
    SqlType::Bit | SqlType::VarBit => TAG_BIT,
    SqlType::TsVector => TAG_TSVECTOR,
    SqlType::TsQuery => TAG_TSQUERY,
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => TAG_BYTEA,
    SqlType::Uuid => TAG_UUID,
    SqlType::Hash16 => TAG_HASH16,
    SqlType::Hash32 => TAG_HASH32,
    SqlType::Timestamp | SqlType::TimestampTz => TAG_TIMESTAMP,
    SqlType::Date => TAG_DATE,
    SqlType::Time => TAG_TIME,
    SqlType::TimeTz => TAG_TIMETZ,
    SqlType::Interval => TAG_INTERVAL,
    SqlType::Vector => TAG_VECTOR,
    SqlType::Oid
    | SqlType::Regproc
    | SqlType::Regprocedure
    | SqlType::Regoper
    | SqlType::Regoperator
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regconfig
    | SqlType::Regdictionary
    | SqlType::Regnamespace
    | SqlType::Regrole
    | SqlType::Regcollation => TAG_OID,
    SqlType::Jsonb => TAG_JSONB,
    SqlType::Inet | SqlType::Cidr => TAG_INET,
    SqlType::Numeric | SqlType::Money => TAG_NUMERIC,
    _ => return Err(TypeErr::Unsupported("unsupported schema column type")),
  })
}

/// Appends tagless little-endian payload bytes for `datum` and returns its type tag.
pub(crate) fn write_compact_datum(out: &mut Vec<u8>, datum: Datum<'_>) -> TypeResult<u8> {
  let tag = match datum {
    Datum::Null => TAG_NULL,
    Datum::Bool(v) => {
      out.push(u8::from(v));
      TAG_BOOL
    }
    Datum::Int1(v) => {
      out.push(v as u8);
      TAG_INT1
    }
    Datum::Uint1(v) => {
      out.push(v);
      TAG_UINT1
    }
    Datum::Int2(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_INT2
    }
    Datum::Uint2(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_UINT2
    }
    Datum::Int4(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_INT4
    }
    Datum::Uint4(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_UINT4
    }
    Datum::Int8(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_INT8
    }
    Datum::Uint8(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_UINT8
    }
    Datum::Int128(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_INT128
    }
    Datum::Uint128(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_UINT128
    }
    Datum::Float4(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_FLOAT4
    }
    Datum::Float8(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_FLOAT8
    }
    Datum::Text(v) => {
      out.extend_from_slice(v.as_bytes());
      TAG_TEXT
    }
    Datum::Bytea(v) => {
      out.extend_from_slice(v);
      TAG_BYTEA
    }
    Datum::Uuid(v) => {
      out.extend_from_slice(v.as_bytes());
      TAG_UUID
    }
    Datum::Hash16(v) => {
      out.extend_from_slice(v.as_bytes());
      TAG_HASH16
    }
    Datum::Hash32(v) => {
      out.extend_from_slice(v);
      TAG_HASH32
    }
    Datum::Timestamp(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_TIMESTAMP
    }
    Datum::Date(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_DATE
    }
    Datum::Time(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_TIME
    }
    Datum::TimeTz(v, off) => {
      out.extend_from_slice(&v.to_le_bytes());
      out.extend_from_slice(&off.to_le_bytes());
      TAG_TIMETZ
    }
    Datum::Interval(v) => {
      out.extend_from_slice(&v.month.to_le_bytes());
      out.extend_from_slice(&v.day.to_le_bytes());
      out.extend_from_slice(&v.micro.to_le_bytes());
      TAG_INTERVAL
    }
    Datum::Vector(v) => {
      let _ = u32::try_from(v.len()).map_err(|_| TypeErr::Overflow)?;
      out.reserve(v.len() * 4);
      for &elem in v {
        out.extend_from_slice(&elem.to_le_bytes());
      }
      TAG_VECTOR
    }
    Datum::Oid(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      TAG_OID
    }
    Datum::Jsonb(v) => {
      out.extend_from_slice(v.as_bytes());
      TAG_JSONB
    }
    Datum::Inet(v) => {
      match v {
        InetAddr::V4 { addr, prefix } => {
          out.push(4);
          out.push(prefix);
          out.extend_from_slice(&addr);
        }
        InetAddr::V6 { addr, prefix } => {
          out.push(6);
          out.push(prefix);
          out.extend_from_slice(&addr);
        }
      }
      TAG_INET
    }
    Datum::Numeric(v) => {
      out.extend_from_slice(v.as_bytes());
      TAG_NUMERIC
    }
    Datum::Array(v) => {
      out.extend_from_slice(v.as_bytes());
      TAG_ARRAY
    }
    Datum::MacAddr(v) => {
      out.extend_from_slice(&v);
      TAG_MACADDR
    }
    Datum::MacAddr8(v) => {
      out.extend_from_slice(&v);
      TAG_MACADDR8
    }
    Datum::Bit(v) => {
      out.extend_from_slice(v.as_bytes());
      TAG_BIT
    }
    Datum::TsVector(v) => {
      out.extend_from_slice(v.as_bytes());
      TAG_TSVECTOR
    }
    Datum::TsQuery(v) => {
      out.extend_from_slice(v.as_bytes());
      TAG_TSQUERY
    }
  };
  Ok(tag)
}

/// Decodes one cell span `[abs_start..abs_end]` inside `full_frame` into `scratch`.
pub(crate) fn push_decoded_span<'a>(
  full_frame: &'a [u8],
  abs_start: usize,
  abs_end: usize,
  col_id: ColId,
  tag: u8,
  scratch: &'a mut RowScratch,
) -> TypeResult<()> {
  let slice = full_frame
    .get(abs_start..abs_end)
    .ok_or(TypeErr::Truncated)?;
  match tag {
    TAG_NULL => scratch.push_scalar(col_id, Datum::Null),
    TAG_BOOL => {
      let [b] = *slice else {
        return Err(TypeErr::Truncated);
      };
      let val = match b {
        0 => false,
        1 => true,
        _ => return Err(TypeErr::InvalidValue("bool must be 0 or 1")),
      };
      scratch.push_scalar(col_id, Datum::Bool(val))
    }
    TAG_INT1 => {
      let [b] = *slice else {
        return Err(TypeErr::Truncated);
      };
      scratch.push_scalar(col_id, Datum::Int1(b as i8))
    }
    TAG_UINT1 => {
      let [b] = *slice else {
        return Err(TypeErr::Truncated);
      };
      scratch.push_scalar(col_id, Datum::Uint1(b))
    }
    TAG_INT2 => {
      let arr: [u8; 2] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Int2(i16::from_le_bytes(arr)))
    }
    TAG_UINT2 => {
      let arr: [u8; 2] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Uint2(u16::from_le_bytes(arr)))
    }
    TAG_INT4 => {
      let arr: [u8; 4] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Int4(i32::from_le_bytes(arr)))
    }
    TAG_UINT4 => {
      let arr: [u8; 4] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Uint4(u32::from_le_bytes(arr)))
    }
    TAG_INT8 => {
      let arr: [u8; 8] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Int8(i64::from_le_bytes(arr)))
    }
    TAG_UINT8 => {
      let arr: [u8; 8] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Uint8(u64::from_le_bytes(arr)))
    }
    TAG_INT128 => {
      let arr: [u8; 16] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Int128(CompactI128::from_le_bytes(arr)))
    }
    TAG_UINT128 => {
      let arr: [u8; 16] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Uint128(CompactU128::from_le_bytes(arr)))
    }
    TAG_FLOAT4 => {
      let arr: [u8; 4] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Float4(f32::from_le_bytes(arr)))
    }
    TAG_FLOAT8 => {
      let arr: [u8; 8] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Float8(f64::from_le_bytes(arr)))
    }
    TAG_TEXT => {
      let off = u32::try_from(abs_start).map_err(|_| TypeErr::Overflow)?;
      let len = u32::try_from(slice.len()).map_err(|_| TypeErr::Overflow)?;
      scratch.push_text_span(col_id, off, len, full_frame)
    }
    TAG_BYTEA => {
      let off = u32::try_from(abs_start).map_err(|_| TypeErr::Overflow)?;
      let len = u32::try_from(slice.len()).map_err(|_| TypeErr::Overflow)?;
      scratch.push_bytea_span(col_id, off, len, full_frame)
    }
    TAG_UUID => {
      let arr: [u8; 16] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Uuid(UuidBytes::new(arr)))
    }
    TAG_HASH16 => {
      let arr: [u8; 16] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Hash16(Hash16::new(arr)))
    }
    TAG_HASH32 => {
      let off = u32::try_from(abs_start).map_err(|_| TypeErr::Overflow)?;
      let len = u32::try_from(slice.len()).map_err(|_| TypeErr::Overflow)?;
      scratch.push_hash32_span(col_id, off, len, full_frame)
    }
    TAG_TIMESTAMP => {
      let arr: [u8; 8] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Timestamp(i64::from_le_bytes(arr)))
    }
    TAG_DATE => {
      let arr: [u8; 4] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Date(i32::from_le_bytes(arr)))
    }
    TAG_TIME => {
      let arr: [u8; 8] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Time(i64::from_le_bytes(arr)))
    }
    TAG_TIMETZ => {
      let arr: [u8; 12] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      let v = i64::from_le_bytes(arr[..8].try_into().map_err(|_| TypeErr::Truncated)?);
      let off = i32::from_le_bytes(arr[8..12].try_into().map_err(|_| TypeErr::Truncated)?);
      scratch.push_scalar(col_id, Datum::TimeTz(v, off))
    }
    TAG_INTERVAL => {
      let arr: [u8; 16] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      let month = i32::from_le_bytes(arr[..4].try_into().map_err(|_| TypeErr::Truncated)?);
      let day = i32::from_le_bytes(arr[4..8].try_into().map_err(|_| TypeErr::Truncated)?);
      let micro = i64::from_le_bytes(arr[8..16].try_into().map_err(|_| TypeErr::Truncated)?);
      scratch.push_scalar(col_id, Datum::Interval(SqlInterval { month, day, micro }))
    }
    TAG_VECTOR => {
      if !slice.len().is_multiple_of(4) {
        return Err(TypeErr::InvalidValue(
          "vector payload length not multiple of 4",
        ));
      }
      scratch.push_vector_le_bytes(col_id, slice)
    }
    TAG_OID => {
      let arr: [u8; 4] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::Oid(u32::from_le_bytes(arr)))
    }
    TAG_JSONB => {
      let off = u32::try_from(abs_start).map_err(|_| TypeErr::Overflow)?;
      let len = u32::try_from(slice.len()).map_err(|_| TypeErr::Overflow)?;
      scratch.push_jsonb_span(col_id, off, len, full_frame)
    }
    TAG_INET => {
      let (&family, rest) = slice.split_first().ok_or(TypeErr::Truncated)?;
      let (&prefix, addr_raw) = rest.split_first().ok_or(TypeErr::Truncated)?;
      let inet = match family {
        4 => {
          let addr: [u8; 4] = addr_raw.try_into().map_err(|_| TypeErr::Truncated)?;
          InetAddr::v4(addr, prefix)?
        }
        6 => {
          let addr: [u8; 16] = addr_raw.try_into().map_err(|_| TypeErr::Truncated)?;
          InetAddr::v6(addr, prefix)?
        }
        _ => return Err(TypeErr::InvalidValue("unknown inet family tag")),
      };
      scratch.push_scalar(col_id, Datum::Inet(inet))
    }
    TAG_NUMERIC => {
      let off = u32::try_from(abs_start).map_err(|_| TypeErr::Overflow)?;
      let len = u32::try_from(slice.len()).map_err(|_| TypeErr::Overflow)?;
      scratch.push_numeric_span(col_id, off, len, full_frame)
    }
    TAG_ARRAY => {
      let off = u32::try_from(abs_start).map_err(|_| TypeErr::Overflow)?;
      let len = u32::try_from(slice.len()).map_err(|_| TypeErr::Overflow)?;
      scratch.push_array_span(col_id, off, len, full_frame)
    }
    TAG_MACADDR => {
      let arr: [u8; 6] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::MacAddr(arr))
    }
    TAG_MACADDR8 => {
      let arr: [u8; 8] = slice.try_into().map_err(|_| TypeErr::Truncated)?;
      scratch.push_scalar(col_id, Datum::MacAddr8(arr))
    }
    TAG_BIT => {
      let off = u32::try_from(abs_start).map_err(|_| TypeErr::Overflow)?;
      let len = u32::try_from(slice.len()).map_err(|_| TypeErr::Overflow)?;
      scratch.push_bit_span(col_id, off, len, full_frame)
    }
    TAG_TSVECTOR => {
      let off = u32::try_from(abs_start).map_err(|_| TypeErr::Overflow)?;
      let len = u32::try_from(slice.len()).map_err(|_| TypeErr::Overflow)?;
      scratch.push_tsvector_span(col_id, off, len, full_frame)
    }
    TAG_TSQUERY => {
      let off = u32::try_from(abs_start).map_err(|_| TypeErr::Overflow)?;
      let len = u32::try_from(slice.len()).map_err(|_| TypeErr::Overflow)?;
      scratch.push_tsquery_span(col_id, off, len, full_frame)
    }
    _ => Err(TypeErr::InvalidValue("unknown compact row datum tag")),
  }
}

/// Validates that the stored dense column count fits the schema, requiring an
/// exact match unless the caller requested an explicit column projection.
pub(crate) fn check_schema_dense_meta(
  schema: &[ColSchema],
  col_cnt: usize,
  has_projection: bool,
) -> TypeResult<()> {
  if col_cnt > schema.len() {
    return Err(TypeErr::InvalidValue("row column count exceeds schema"));
  }
  if !has_projection && col_cnt != schema.len() {
    return Err(TypeErr::InvalidValue(
      "row column count does not match schema",
    ));
  }
  Ok(())
}
