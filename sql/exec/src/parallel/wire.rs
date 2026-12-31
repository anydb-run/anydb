//! Zero-codec ownership transfer of column batches and localized aggregate states.

use core::cell::OnceCell;

use anydb_base::{
  Datum, Error as BaseError, OwnedDatum, SqlDecimal, SqlInterval, decode_datum, encode_datum,
};
use anydb_spi_type::SqlType;
use jiff::Timestamp;
use uuid::Uuid;

use crate::{
  aggregate::{AggState, GroupState, GroupValueLi, PartialVar, SumDecimal, SumMode},
  chunk::{
    DataChunk,
    column::{
      ColumnVec,
      buf::{BitBuf, ByteBuf, FixedBuf, OwnedBuf},
    },
  },
  error::{Error, Result},
};

/// One `Send`-safe column lane transferred across cores without datum boxing.
///
/// Native buffers move directly in `O(cols)` time; only the `!Send`
/// [`ColumnVec::Owned`] fallback serializes its elements.
#[derive(Clone)]
enum SendLane {
  Bool(BitBuf),
  Int1(FixedBuf<i8>),
  Int2(FixedBuf<i16>),
  Int4(FixedBuf<i32>),
  Int8(FixedBuf<i64>),
  Uint1(FixedBuf<u8>),
  Uint2(FixedBuf<u16>),
  Uint4(FixedBuf<u32>),
  Uint8(FixedBuf<u64>),
  Float4(FixedBuf<f32>),
  Float8(FixedBuf<f64>),
  Date(FixedBuf<i32>),
  Time(FixedBuf<i64>),
  Timestamp(FixedBuf<Timestamp>),
  Interval(FixedBuf<SqlInterval>),
  Uuid(FixedBuf<Uuid>),
  Int128(FixedBuf<i128>),
  Uint128(FixedBuf<u128>),
  TimeTz(FixedBuf<(i64, i32)>),
  Oid(FixedBuf<u32>),
  Decimal(FixedBuf<SqlDecimal>),
  Decimal64 {
    buf: FixedBuf<i64>,
    scale: i16,
  },
  Decimal128 {
    buf: FixedBuf<i128>,
    scale: i16,
  },
  Text(ByteBuf),
  Bytea(ByteBuf),
  Jsonb(ByteBuf),
  OwnedEncoded {
    ty: SqlType,
    row_cnt: usize,
    payload: Vec<u8>,
  },
}

impl SendLane {
  /// Moves one physical lane into its `Send` carrier without per-row encoding.
  fn from_col(col: ColumnVec) -> Result<Self> {
    Ok(match col {
      ColumnVec::Bool(buf) => Self::Bool(buf),
      ColumnVec::Int1(buf) => Self::Int1(buf),
      ColumnVec::Int2(buf) => Self::Int2(buf),
      ColumnVec::Int4(buf) => Self::Int4(buf),
      ColumnVec::Int8(buf) => Self::Int8(buf),
      ColumnVec::Uint1(buf) => Self::Uint1(buf),
      ColumnVec::Uint2(buf) => Self::Uint2(buf),
      ColumnVec::Uint4(buf) => Self::Uint4(buf),
      ColumnVec::Uint8(buf) => Self::Uint8(buf),
      ColumnVec::Float4(buf) => Self::Float4(buf),
      ColumnVec::Float8(buf) => Self::Float8(buf),
      ColumnVec::Date(buf) => Self::Date(buf),
      ColumnVec::Time(buf) => Self::Time(buf),
      ColumnVec::Timestamp(buf) => Self::Timestamp(buf),
      ColumnVec::Interval(buf) => Self::Interval(buf),
      ColumnVec::Uuid(buf) => Self::Uuid(buf),
      ColumnVec::Int128(buf) => Self::Int128(buf),
      ColumnVec::Uint128(buf) => Self::Uint128(buf),
      ColumnVec::TimeTz(buf) => Self::TimeTz(buf),
      ColumnVec::Oid(buf) => Self::Oid(buf),
      ColumnVec::Decimal(buf) => Self::Decimal(buf),
      ColumnVec::Decimal64 { buf, scale, .. } => Self::Decimal64 { buf, scale },
      ColumnVec::Decimal128 { buf, scale, .. } => Self::Decimal128 { buf, scale },
      ColumnVec::Text(buf) => Self::Text(buf),
      ColumnVec::Bytea(buf) => Self::Bytea(buf),
      ColumnVec::Jsonb(buf) => Self::Jsonb(buf),
      ColumnVec::Owned(buf) => encode_owned_lane(&buf)?,
    })
  }

  /// Clones one physical lane into its `Send` carrier without per-row encoding.
  fn from_col_ref(col: &ColumnVec) -> Result<Self> {
    Ok(match col {
      ColumnVec::Bool(buf) => Self::Bool(buf.clone()),
      ColumnVec::Int1(buf) => Self::Int1(buf.clone()),
      ColumnVec::Int2(buf) => Self::Int2(buf.clone()),
      ColumnVec::Int4(buf) => Self::Int4(buf.clone()),
      ColumnVec::Int8(buf) => Self::Int8(buf.clone()),
      ColumnVec::Uint1(buf) => Self::Uint1(buf.clone()),
      ColumnVec::Uint2(buf) => Self::Uint2(buf.clone()),
      ColumnVec::Uint4(buf) => Self::Uint4(buf.clone()),
      ColumnVec::Uint8(buf) => Self::Uint8(buf.clone()),
      ColumnVec::Float4(buf) => Self::Float4(buf.clone()),
      ColumnVec::Float8(buf) => Self::Float8(buf.clone()),
      ColumnVec::Date(buf) => Self::Date(buf.clone()),
      ColumnVec::Time(buf) => Self::Time(buf.clone()),
      ColumnVec::Timestamp(buf) => Self::Timestamp(buf.clone()),
      ColumnVec::Interval(buf) => Self::Interval(buf.clone()),
      ColumnVec::Uuid(buf) => Self::Uuid(buf.clone()),
      ColumnVec::Int128(buf) => Self::Int128(buf.clone()),
      ColumnVec::Uint128(buf) => Self::Uint128(buf.clone()),
      ColumnVec::TimeTz(buf) => Self::TimeTz(buf.clone()),
      ColumnVec::Oid(buf) => Self::Oid(buf.clone()),
      ColumnVec::Decimal(buf) => Self::Decimal(buf.clone()),
      ColumnVec::Decimal64 { buf, scale, .. } => Self::Decimal64 {
        buf: buf.clone(),
        scale: *scale,
      },
      ColumnVec::Decimal128 { buf, scale, .. } => Self::Decimal128 {
        buf: buf.clone(),
        scale: *scale,
      },
      ColumnVec::Text(buf) => Self::Text(buf.clone()),
      ColumnVec::Bytea(buf) => Self::Bytea(buf.clone()),
      ColumnVec::Jsonb(buf) => Self::Jsonb(buf.clone()),
      ColumnVec::Owned(buf) => encode_owned_lane(buf)?,
    })
  }

  /// Restores the carrier into a destination-core [`ColumnVec`].
  fn into_col(self) -> Result<ColumnVec> {
    Ok(match self {
      Self::Bool(buf) => ColumnVec::Bool(buf),
      Self::Int1(buf) => ColumnVec::Int1(buf),
      Self::Int2(buf) => ColumnVec::Int2(buf),
      Self::Int4(buf) => ColumnVec::Int4(buf),
      Self::Int8(buf) => ColumnVec::Int8(buf),
      Self::Uint1(buf) => ColumnVec::Uint1(buf),
      Self::Uint2(buf) => ColumnVec::Uint2(buf),
      Self::Uint4(buf) => ColumnVec::Uint4(buf),
      Self::Uint8(buf) => ColumnVec::Uint8(buf),
      Self::Float4(buf) => ColumnVec::Float4(buf),
      Self::Float8(buf) => ColumnVec::Float8(buf),
      Self::Date(buf) => ColumnVec::Date(buf),
      Self::Time(buf) => ColumnVec::Time(buf),
      Self::Timestamp(buf) => ColumnVec::Timestamp(buf),
      Self::Interval(buf) => ColumnVec::Interval(buf),
      Self::Uuid(buf) => ColumnVec::Uuid(buf),
      Self::Int128(buf) => ColumnVec::Int128(buf),
      Self::Uint128(buf) => ColumnVec::Uint128(buf),
      Self::TimeTz(buf) => ColumnVec::TimeTz(buf),
      Self::Oid(buf) => ColumnVec::Oid(buf),
      Self::Decimal(buf) => ColumnVec::Decimal(buf),
      Self::Decimal64 { buf, scale } => ColumnVec::Decimal64 {
        buf,
        scale,
        cache: OnceCell::new(),
      },
      Self::Decimal128 { buf, scale } => ColumnVec::Decimal128 {
        buf,
        scale,
        cache: OnceCell::new(),
      },
      Self::Text(buf) => ColumnVec::Text(buf),
      Self::Bytea(buf) => ColumnVec::Bytea(buf),
      Self::Jsonb(buf) => ColumnVec::Jsonb(buf),
      Self::OwnedEncoded {
        ty,
        row_cnt,
        payload,
      } => ColumnVec::Owned(decode_owned_lane(ty, row_cnt, &payload)?),
    })
  }
}

fn encode_owned_lane(buf: &OwnedBuf) -> Result<SendLane> {
  let row_cnt = buf.value_li.len();
  let mut payload = Vec::with_capacity(row_cnt.saturating_mul(16));
  for value in &buf.value_li {
    encode_datum(value.as_datum(), &mut payload).map_err(map_codec_err)?;
  }
  Ok(SendLane::OwnedEncoded {
    ty: buf.ty,
    row_cnt,
    payload,
  })
}

fn decode_owned_lane(ty: SqlType, row_cnt: usize, payload: &[u8]) -> Result<OwnedBuf> {
  let mut out = OwnedBuf::with_capacity(ty, row_cnt);
  let mut offset = 0usize;
  for _ in 0..row_cnt {
    out.push(take_datum(payload, &mut offset)?);
  }
  if offset != payload.len() {
    return Err(Error::CorruptSpill(
      "trailing bytes after encoded owned lane",
    ));
  }
  Ok(out)
}

/// Columnar batch moved across cores with `O(cols)` native-buffer transfer.
#[derive(Clone)]
pub(crate) struct SendChunk {
  col_ty: Vec<SqlType>,
  col_li: Vec<SendLane>,
  row_cnt: usize,
  sel_row_li: Option<Vec<u32>>,
}

const _: fn() = || {
  fn assert_send<T: Send>() {}
  assert_send::<SendChunk>();
};

impl SendChunk {
  /// Transfers ownership of one batch into a `Send` container without encoding native lanes.
  pub(crate) fn from_chunk(chunk: DataChunk) -> Result<Self> {
    let (col_ty, raw_col_li, row_cnt, sel_row_li) = chunk.into_parts();
    let mut col_li = Vec::with_capacity(raw_col_li.len());
    for col in raw_col_li {
      col_li.push(SendLane::from_col(col)?);
    }
    Ok(Self {
      col_ty,
      col_li,
      row_cnt,
      sel_row_li,
    })
  }

  /// Clones native lane buffers into a `Send` container when the caller retains `chunk`.
  pub(crate) fn from_chunk_ref(chunk: &DataChunk) -> Result<Self> {
    let col_ty = chunk.col_ty().to_vec();
    let mut col_li = Vec::with_capacity(col_ty.len());
    for col_idx in 0..col_ty.len() {
      let lane = chunk.lane(col_idx).ok_or(Error::RowWidth)?;
      col_li.push(SendLane::from_col_ref(lane)?);
    }
    Ok(Self {
      col_ty,
      col_li,
      row_cnt: chunk.physical_row_len(),
      sel_row_li: chunk.sel_row_li().map(<[u32]>::to_vec),
    })
  }

  /// Moves the column buffers back into a destination-core [`DataChunk`].
  pub(crate) fn into_chunk(self) -> Result<DataChunk> {
    let mut col_li = Vec::with_capacity(self.col_li.len());
    for lane in self.col_li {
      col_li.push(lane.into_col()?);
    }
    DataChunk::from_lane_li(self.col_ty, col_li, self.row_cnt, self.sel_row_li)
  }
}

/// Encodes one owned datum into a `Send` byte buffer.
pub(crate) fn encode_datum_wire(value: &OwnedDatum) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(16);
  encode_datum(value.as_datum(), &mut out).map_err(map_codec_err)?;
  Ok(out)
}

/// Decodes one datum written by [`encode_datum_wire`].
pub(crate) fn decode_datum_wire(raw: &[u8]) -> Result<OwnedDatum> {
  let mut offset = 0usize;
  let value = take_datum(raw, &mut offset)?;
  if offset != raw.len() {
    return Err(Error::CorruptSpill("trailing bytes after encoded datum"));
  }
  Ok(value)
}

/// Encodes a parameter lane into a `Send` byte buffer.
pub(crate) fn encode_datum_li(param_li: &[OwnedDatum]) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  put_u32(&mut out, param_li.len())?;
  for value in param_li {
    encode_datum(value.as_datum(), &mut out).map_err(map_codec_err)?;
  }
  Ok(out)
}

/// Decodes a parameter lane written by [`encode_datum_li`].
pub(crate) fn decode_datum_li(raw: &[u8]) -> Result<Vec<OwnedDatum>> {
  let mut offset = 0usize;
  let cnt = take_u32(raw, &mut offset)? as usize;
  let mut param_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    param_li.push(take_datum(raw, &mut offset)?);
  }
  if offset != raw.len() {
    return Err(Error::CorruptSpill(
      "trailing bytes after encoded parameter lane",
    ));
  }
  Ok(param_li)
}

/// Encodes localized groups and their aggregate states into a `Send` buffer.
pub(crate) fn encode_groups(group_li: &GroupValueLi) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(group_li.len().saturating_mul(64));
  put_u32(&mut out, group_li.len())?;
  for (value, state) in group_li {
    put_u32(&mut out, value.len())?;
    for datum in value {
      encode_datum(datum.as_datum(), &mut out).map_err(map_codec_err)?;
    }
    let slot_li = state.state_li();
    put_u32(&mut out, slot_li.len())?;
    for slot in slot_li {
      encode_state(&mut out, slot)?;
    }
  }
  Ok(out)
}

/// Decodes localized groups written by [`encode_groups`].
pub(crate) fn decode_groups(raw: &[u8]) -> Result<GroupValueLi> {
  let mut offset = 0usize;
  let group_cnt = take_u32(raw, &mut offset)? as usize;
  let mut group_li = Vec::with_capacity(group_cnt);
  for _ in 0..group_cnt {
    let key_cnt = take_u32(raw, &mut offset)? as usize;
    let mut value = Vec::with_capacity(key_cnt);
    for _ in 0..key_cnt {
      value.push(take_datum(raw, &mut offset)?);
    }
    let slot_cnt = take_u32(raw, &mut offset)? as usize;
    let mut state_li = Vec::with_capacity(slot_cnt);
    for _ in 0..slot_cnt {
      state_li.push(decode_state(raw, &mut offset)?);
    }
    group_li.push((value, GroupState::from_state_li(state_li)));
  }
  if offset != raw.len() {
    return Err(Error::CorruptSpill("trailing bytes after encoded groups"));
  }
  Ok(group_li)
}

/// Aggregate state tags of the wire format.
const TAG_COUNT: u8 = 1;
const TAG_SUM: u8 = 2;
const TAG_AVG: u8 = 3;
const TAG_MIN: u8 = 4;
const TAG_MAX: u8 = 5;
const TAG_BOOL_AND: u8 = 6;
const TAG_BOOL_OR: u8 = 7;
const TAG_BIT_AND: u8 = 8;
const TAG_BIT_OR: u8 = 9;
const TAG_BIT_XOR: u8 = 10;
const TAG_VAR: u8 = 11;

/// Encodes one mergeable aggregate state slot.
fn encode_state(out: &mut Vec<u8>, state: &AggState) -> Result<()> {
  match state {
    AggState::Count(value) => {
      out.push(TAG_COUNT);
      put_u64(out, *value);
    }
    AggState::Sum {
      int,
      dec,
      float,
      mode,
      cnt,
    } => {
      out.push(TAG_SUM);
      encode_sum_parts(out, *int, dec, *float, *mode, *cnt)?;
    }
    AggState::Avg {
      int,
      dec,
      float,
      mode,
      cnt,
    } => {
      out.push(TAG_AVG);
      encode_sum_parts(out, *int, dec, *float, *mode, *cnt)?;
    }
    AggState::Min(value) => {
      out.push(TAG_MIN);
      encode_option_datum(out, value)?;
    }
    AggState::Max(value) => {
      out.push(TAG_MAX);
      encode_option_datum(out, value)?;
    }
    AggState::BoolAnd {
      true_cnt,
      false_cnt,
    } => {
      out.push(TAG_BOOL_AND);
      put_u64(out, *true_cnt);
      put_u64(out, *false_cnt);
    }
    AggState::BoolOr {
      true_cnt,
      false_cnt,
    } => {
      out.push(TAG_BOOL_OR);
      put_u64(out, *true_cnt);
      put_u64(out, *false_cnt);
    }
    AggState::BitAnd(value) => {
      out.push(TAG_BIT_AND);
      encode_option_i128(out, *value);
    }
    AggState::BitOr(value) => {
      out.push(TAG_BIT_OR);
      encode_option_i128(out, *value);
    }
    AggState::BitXor(value) => {
      out.push(TAG_BIT_XOR);
      encode_option_i128(out, *value);
    }
    AggState::Var(partial) => {
      out.push(TAG_VAR);
      put_u64(out, partial.count);
      put_f64(out, partial.mean);
      put_f64(out, partial.m2);
    }
    _ => return Err(Error::Invalid("non-mergeable aggregate state")),
  }
  Ok(())
}

/// Decodes one aggregate state slot from the wire format.
fn decode_state(raw: &[u8], offset: &mut usize) -> Result<AggState> {
  let tag = take_u8(raw, offset)?;
  Ok(match tag {
    TAG_COUNT => AggState::Count(take_u64(raw, offset)?),
    TAG_SUM | TAG_AVG => {
      let (int, dec, float, mode, cnt) = decode_sum_parts(raw, offset)?;
      if tag == TAG_SUM {
        AggState::Sum {
          int,
          dec,
          float,
          mode,
          cnt,
        }
      } else {
        AggState::Avg {
          int,
          dec,
          float,
          mode,
          cnt,
        }
      }
    }
    TAG_MIN => AggState::Min(take_option_datum(raw, offset)?),
    TAG_MAX => AggState::Max(take_option_datum(raw, offset)?),
    TAG_BOOL_AND => AggState::BoolAnd {
      true_cnt: take_u64(raw, offset)?,
      false_cnt: take_u64(raw, offset)?,
    },
    TAG_BOOL_OR => AggState::BoolOr {
      true_cnt: take_u64(raw, offset)?,
      false_cnt: take_u64(raw, offset)?,
    },
    TAG_BIT_AND => AggState::BitAnd(take_option_i128(raw, offset)?),
    TAG_BIT_OR => AggState::BitOr(take_option_i128(raw, offset)?),
    TAG_BIT_XOR => AggState::BitXor(take_option_i128(raw, offset)?),
    TAG_VAR => AggState::Var(PartialVar {
      count: take_u64(raw, offset)?,
      mean: take_f64(raw, offset)?,
      m2: take_f64(raw, offset)?,
    }),
    _ => return Err(Error::CorruptSpill("unknown aggregate state tag")),
  })
}

/// Encodes the shared `SUM`/`AVG` numeric state.
fn encode_sum_parts(
  out: &mut Vec<u8>,
  int: i128,
  dec: &Option<SumDecimal>,
  float: f64,
  mode: SumMode,
  cnt: u64,
) -> Result<()> {
  let mode_tag = match mode {
    SumMode::Int => 0u8,
    SumMode::Numeric => 1u8,
    SumMode::Float => 2u8,
  };
  out.push(mode_tag);
  put_i128(out, int);
  put_f64(out, float);
  put_u64(out, cnt);
  match dec {
    Some(dec) => {
      out.push(1);
      let sql_dec = SqlDecimal::finite(dec.to_big_decimal());
      encode_datum(Datum::Numeric(&sql_dec), out).map_err(map_codec_err)?;
    }
    None => out.push(0),
  }
  Ok(())
}

/// Decoded numeric sum state: integer seed, decimal, float seed, mode, count.
type DecodedSumParts = (i128, Option<SumDecimal>, f64, SumMode, u64);

/// Decodes the shared `SUM`/`AVG` numeric state.
fn decode_sum_parts(raw: &[u8], offset: &mut usize) -> Result<DecodedSumParts> {
  let mode = match take_u8(raw, offset)? {
    0 => SumMode::Int,
    1 => SumMode::Numeric,
    2 => SumMode::Float,
    _ => return Err(Error::CorruptSpill("unknown sum mode tag")),
  };
  let int = take_i128(raw, offset)?;
  let float = take_f64(raw, offset)?;
  let cnt = take_u64(raw, offset)?;
  let dec = match take_u8(raw, offset)? {
    0 => None,
    1 => {
      let OwnedDatum::Numeric(sql_dec) = take_datum(raw, offset)? else {
        return Err(Error::CorruptSpill("sum decimal datum type mismatch"));
      };
      let big = sql_dec
        .to_big_decimal()
        .ok_or(Error::CorruptSpill("sum decimal is not finite"))?;
      Some(SumDecimal::from_big(big))
    }
    _ => return Err(Error::CorruptSpill("invalid sum decimal marker")),
  };
  Ok((int, dec, float, mode, cnt))
}

fn encode_option_datum(out: &mut Vec<u8>, value: &Option<OwnedDatum>) -> Result<()> {
  match value {
    Some(value) => {
      out.push(1);
      encode_datum(value.as_datum(), out).map_err(map_codec_err)?;
    }
    None => out.push(0),
  }
  Ok(())
}

fn take_option_datum(raw: &[u8], offset: &mut usize) -> Result<Option<OwnedDatum>> {
  match take_u8(raw, offset)? {
    0 => Ok(None),
    1 => Ok(Some(take_datum(raw, offset)?)),
    _ => Err(Error::CorruptSpill("invalid optional datum marker")),
  }
}

fn encode_option_i128(out: &mut Vec<u8>, value: Option<i128>) {
  match value {
    Some(value) => {
      out.push(1);
      put_i128(out, value);
    }
    None => out.push(0),
  }
}

fn take_option_i128(raw: &[u8], offset: &mut usize) -> Result<Option<i128>> {
  match take_u8(raw, offset)? {
    0 => Ok(None),
    1 => Ok(Some(take_i128(raw, offset)?)),
    _ => Err(Error::CorruptSpill("invalid optional integer marker")),
  }
}

fn map_codec_err(err: BaseError) -> Error {
  match err {
    BaseError::Codec(reason) => Error::CorruptSpill(reason),
    other => Error::from(other),
  }
}

fn put_u32(out: &mut Vec<u8>, value: usize) -> Result<()> {
  let value = u32::try_from(value).map_err(|_| Error::ChunkOverflow)?;
  out.extend_from_slice(&value.to_le_bytes());
  Ok(())
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
  out.extend_from_slice(&value.to_le_bytes());
}

fn put_i128(out: &mut Vec<u8>, value: i128) {
  out.extend_from_slice(&value.to_le_bytes());
}

fn put_f64(out: &mut Vec<u8>, value: f64) {
  out.extend_from_slice(&value.to_bits().to_le_bytes());
}

fn take_u8(raw: &[u8], offset: &mut usize) -> Result<u8> {
  let bytes = take_slice(raw, offset, 1)?;
  Ok(bytes[0])
}

fn take_u32(raw: &[u8], offset: &mut usize) -> Result<u32> {
  let bytes = take_slice(raw, offset, 4)?;
  let mut buf = [0u8; 4];
  buf.copy_from_slice(bytes);
  Ok(u32::from_le_bytes(buf))
}

fn take_u64(raw: &[u8], offset: &mut usize) -> Result<u64> {
  let bytes = take_slice(raw, offset, 8)?;
  let mut buf = [0u8; 8];
  buf.copy_from_slice(bytes);
  Ok(u64::from_le_bytes(buf))
}

fn take_i128(raw: &[u8], offset: &mut usize) -> Result<i128> {
  let bytes = take_slice(raw, offset, 16)?;
  let mut buf = [0u8; 16];
  buf.copy_from_slice(bytes);
  Ok(i128::from_le_bytes(buf))
}

fn take_f64(raw: &[u8], offset: &mut usize) -> Result<f64> {
  Ok(f64::from_bits(take_u64(raw, offset)?))
}

fn take_slice<'a>(raw: &'a [u8], offset: &mut usize, len: usize) -> Result<&'a [u8]> {
  let end = offset
    .checked_add(len)
    .ok_or(Error::CorruptSpill("wire offset overflow"))?;
  let slice = raw
    .get(*offset..end)
    .ok_or(Error::CorruptSpill("wire payload truncated"))?;
  *offset = end;
  Ok(slice)
}

fn take_datum(raw: &[u8], offset: &mut usize) -> Result<OwnedDatum> {
  let (value, used) = decode_datum(raw, *offset).map_err(map_codec_err)?;
  *offset = offset
    .checked_add(used)
    .ok_or(Error::CorruptSpill("wire datum offset overflow"))?;
  Ok(value)
}
