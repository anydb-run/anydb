use tier_codec::{ColumnBlockCodec, ColumnKind, pack_text_column_frame, unpack_text_column_frame};

/// Magic prefix of one FSST short-text column frame inside a spill block.
const SPILL_TEXT_MAGIC: &[u8] = b"STXT";

/// Returns whether a byte lane tag selects the FSST short-text block codec.
pub(crate) fn byte_lane_uses_fsst(tag: u8) -> bool {
  let kind = if tag == COL_TEXT {
    ColumnKind::Text
  } else {
    ColumnKind::Other
  };
  kind.block_codec() == ColumnBlockCodec::FsstText
}

/// No-op inner checksum when an outer container checksum already covers the block.
const fn no_crc(_: &[u8]) -> u32 {
  0
}

/// Encodes one FSST short-text lane into a length-prefixed column frame.
pub(crate) fn encode_text_lane(
  buf: &ByteBuf,
  start: usize,
  end: usize,
  out: &mut Vec<u8>,
) -> Result<()> {
  encode_text_lane_with_crc(buf, start, end, out, crc32c)
}

/// Encodes one FSST short-text lane with a caller-selected trailer checksum.
pub(crate) fn encode_text_lane_with_crc(
  buf: &ByteBuf,
  start: usize,
  end: usize,
  out: &mut Vec<u8>,
  crc: fn(&[u8]) -> u32,
) -> Result<()> {
  let row_cnt = end.saturating_sub(start);
  let mut rows = Vec::with_capacity(row_cnt);
  for row in start..end {
    let byte_start = buf.off_li.get(row).copied().ok_or(Error::RowWidth)? as usize;
    let byte_end = buf
      .off_li
      .get(row.saturating_add(1))
      .copied()
      .ok_or(Error::RowWidth)? as usize;
    let slice = buf
      .buf_li
      .get(byte_start..byte_end)
      .ok_or(Error::RowWidth)?;
    rows.push(slice);
  }
  let policy = DefaultCodecPolicy::new();
  let frame = pack_text_column_frame(SPILL_TEXT_MAGIC, &rows, &policy, crc)?;
  let frame_len =
    u32::try_from(frame.len()).map_err(|_| Error::CorruptSpill("text column frame overflows"))?;
  out.extend_from_slice(&frame_len.to_le_bytes());
  out.extend_from_slice(&frame);
  Ok(())
}

/// Decodes one length-prefixed FSST short-text lane into a text column.
pub(crate) fn decode_text_lane(
  ty: SqlType,
  raw: &[u8],
  offset: &mut usize,
  row_len: usize,
) -> Result<ColumnVec> {
  decode_text_lane_with_crc(ty, raw, offset, row_len, crc32c)
}

/// Decodes one FSST short-text lane with a caller-selected trailer checksum verifier.
pub(crate) fn decode_text_lane_with_crc(
  ty: SqlType,
  raw: &[u8],
  offset: &mut usize,
  row_len: usize,
  crc: fn(&[u8]) -> u32,
) -> Result<ColumnVec> {
  let null_words = pack_null_words(raw, offset, row_len)?;
  let frame_len = take_u32(raw, offset)? as usize;
  let frame = take_slice(raw, offset, frame_len)?;
  let decoded =
    unpack_text_column_frame(SPILL_TEXT_MAGIC, frame, DEFAULT_MAX_FRAME_RAW_BYTES, crc)?;
  if decoded.row_cnt() != row_len {
    return Err(Error::CorruptSpill("text column row count mismatch"));
  }
  let mut buf = ByteBuf::with_capacity(ty, 0);
  if null_words.is_empty() {
    for row in 0..row_len {
      let slice = decoded
        .row(row)
        .ok_or(Error::CorruptSpill("text column row is missing"))?;
      from_utf8(slice).map_err(|_| Error::CorruptSpill("text is not UTF-8"))?;
    }
    let (off_li, payload) = decoded.into_parts();
    buf.buf_li = payload;
    buf.off_li = off_li;
  } else {
    for row in 0..row_len {
      let is_null = null_words
        .get(row / 64)
        .is_some_and(|word| word & (1_u64 << (row % 64)) != 0);
      let slice = decoded
        .row(row)
        .ok_or(Error::CorruptSpill("text column row is missing"))?;
      if is_null {
        if !slice.is_empty() {
          return Err(Error::CorruptSpill("null row carries non-empty byte span"));
        }
        buf.push_null()?;
      } else {
        from_utf8(slice).map_err(|_| Error::CorruptSpill("text is not UTF-8"))?;
        buf.push(slice)?;
      }
    }
  }
  Ok(ColumnVec::Text(buf))
}

fn datum_matches_type(value: &OwnedDatum, ty: SqlType) -> bool {
  if value.is_null() {
    return true;
  }
  match ty {
    SqlType::Any | SqlType::AnyElement | SqlType::AnyCompatible => return true,
    SqlType::AnyNonArray | SqlType::AnyCompatibleNonArray | SqlType::AnyEnum => {
      return !matches!(value, OwnedDatum::Array(_));
    }
    SqlType::AnyRange | SqlType::AnyCompatibleRange => {
      return matches!(value, OwnedDatum::Text(_) | OwnedDatum::Bytea(_));
    }
    SqlType::AnyArray | SqlType::AnyCompatibleArray => {
      return matches!(value, OwnedDatum::Array(_));
    }
    SqlType::RecordArray => {
      return matches!(
        value,
        OwnedDatum::Bytea(_) | OwnedDatum::Text(_) | OwnedDatum::Array(_)
      );
    }
    SqlType::Int2Vector | SqlType::OidVector => {
      return matches!(value, OwnedDatum::Text(_) | OwnedDatum::Array(_));
    }
    other if other.is_array() => return matches!(value, OwnedDatum::Array(_)),
    _ => {}
  }
  matches!(
    (value, ty),
    (OwnedDatum::Bool(_), SqlType::Bool)
      | (OwnedDatum::Int1(_), SqlType::Int1)
      | (OwnedDatum::Int2(_), SqlType::Int2 | SqlType::Year)
      | (OwnedDatum::Int4(_), SqlType::Int4)
      | (OwnedDatum::Int8(_), SqlType::Int8)
      | (OwnedDatum::Uint1(_), SqlType::Uint1)
      | (OwnedDatum::Uint2(_), SqlType::Uint2)
      | (
        OwnedDatum::Uint4(_),
        SqlType::Uint4
          | SqlType::Xid
          | SqlType::Cid
          | SqlType::Oid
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
          | SqlType::Regcollation,
      )
      | (
        OwnedDatum::Uint8(_),
        SqlType::Uint8 | SqlType::Set64 | SqlType::PgLsn | SqlType::Xid8
      )
      | (OwnedDatum::Int128(_), SqlType::Int128)
      | (OwnedDatum::Uint128(_), SqlType::Uint128)
      | (
        OwnedDatum::Float4(_),
        SqlType::Float4 | SqlType::BinaryFloat
      )
      | (
        OwnedDatum::Float8(_),
        SqlType::Float8 | SqlType::BinaryDouble
      )
      | (
        OwnedDatum::Oid(_),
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
          | SqlType::Regcollation,
      )
      | (OwnedDatum::Date(_), SqlType::Date)
      | (OwnedDatum::Time(_), SqlType::Time)
      | (OwnedDatum::TimeTz(..), SqlType::TimeTz)
      | (
        OwnedDatum::Timestamp(_),
        SqlType::Timestamp | SqlType::TimestampTz
      )
      | (OwnedDatum::Interval(_), SqlType::Interval)
      | (OwnedDatum::Uuid(_), SqlType::Uuid)
      | (OwnedDatum::Hash16(_), SqlType::Hash16)
      | (OwnedDatum::Hash32(_), SqlType::Hash32)
      | (OwnedDatum::Numeric(_), SqlType::Numeric | SqlType::Money)
      | (OwnedDatum::Jsonb(_), SqlType::Jsonb)
      | (OwnedDatum::Inet(_), SqlType::Inet | SqlType::Cidr)
      | (OwnedDatum::MacAddr(_), SqlType::MacAddr)
      | (OwnedDatum::MacAddr8(_), SqlType::MacAddr8)
      | (OwnedDatum::Bit(_), SqlType::Bit | SqlType::VarBit)
      | (OwnedDatum::Vector(_), SqlType::Vector)
      | (OwnedDatum::TsVector(_), SqlType::TsVector)
      | (OwnedDatum::TsQuery(_), SqlType::TsQuery)
      | (
        OwnedDatum::Text(_),
        SqlType::Text
          | SqlType::Char
          | SqlType::Name
          | SqlType::Varchar
          | SqlType::Bpchar
          | SqlType::Clob
          | SqlType::Citext
          | SqlType::Hstore
          | SqlType::Cstring
          | SqlType::Unknown
          | SqlType::Json
          | SqlType::Xml
          | SqlType::Tid
          | SqlType::Point
          | SqlType::Lseg
          | SqlType::Path
          | SqlType::Box
          | SqlType::Polygon
          | SqlType::Line
          | SqlType::Circle
          | SqlType::AclItem
          | SqlType::Int4Range
          | SqlType::NumRange
          | SqlType::TsRange
          | SqlType::TsTzRange
          | SqlType::DateRange
          | SqlType::Int8Range
          | SqlType::Int4MultiRange
          | SqlType::NumMultiRange
          | SqlType::TsMultiRange
          | SqlType::TsTzMultiRange
          | SqlType::DateMultiRange
          | SqlType::Int8MultiRange
          | SqlType::Jsonpath
          | SqlType::Money
          | SqlType::Record
          | SqlType::Bit
          | SqlType::VarBit
          | SqlType::MacAddr
          | SqlType::MacAddr8
          | SqlType::TsVector
          | SqlType::TsQuery
          | SqlType::Hash16
          | SqlType::Hash32
          | SqlType::RefCursor
          | SqlType::PgNodeTree
          | SqlType::PgDdlCommand
          | SqlType::TxidSnapshot
          | SqlType::PgSnapshot
          | SqlType::GtsVector
          | SqlType::PgNdistinct
          | SqlType::PgDependency
          | SqlType::PgMcvList
          | SqlType::PgBrinBloomSummary
          | SqlType::PgBrinMinmaxMultiSummary,
      )
      | (
        OwnedDatum::Bytea(_),
        SqlType::Bytea
          | SqlType::Raw
          | SqlType::Blob
          | SqlType::Money
          | SqlType::Record
          | SqlType::Bit
          | SqlType::VarBit
          | SqlType::MacAddr
          | SqlType::MacAddr8
          | SqlType::TsVector
          | SqlType::TsQuery
          | SqlType::Hash16
          | SqlType::Hash32,
      )
  )
}
