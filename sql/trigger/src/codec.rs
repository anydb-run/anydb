//! Compact row format stored inside sealed transition spill segments.
//!
//! A segment is a `u32` row count followed by `(u32 width, value*)` rows. Every
//! value carries a one-byte tag, so a segment decodes without catalog access.
//! [`anydb_frame::Frame`] adds the CRC32 trailer and adaptive LZ4 for larger
//! segments; short segments stay verbatim.

use core::{
  fmt,
  str::{FromStr, from_utf8},
};

use anydb_base::{JsonbDoc, OwnedDatum, SqlArray, SqlDecimal, SqlInterval};
use anydb_frame::Frame;
use hipstr::{LocalHipByt, LocalHipStr};
use jiff::Timestamp;
use uuid::Uuid;

use crate::{after::AfterEvent, error::EngineError, meta::Event, row::RowImage};

const TAG_NULL: u8 = 0;
const TAG_BOOL: u8 = 1;
const TAG_I8: u8 = 2;
const TAG_I16: u8 = 3;
const TAG_I32: u8 = 4;
const TAG_I64: u8 = 5;
const TAG_U8: u8 = 6;
const TAG_U16: u8 = 7;
const TAG_U32: u8 = 8;
const TAG_U64: u8 = 9;
const TAG_I128: u8 = 10;
const TAG_U128: u8 = 11;
const TAG_F32: u8 = 12;
const TAG_F64: u8 = 13;
const TAG_TEXT: u8 = 14;
const TAG_BYTEA: u8 = 15;
const TAG_UUID: u8 = 16;
const TAG_TIMESTAMP: u8 = 17;
const TAG_DATE: u8 = 18;
const TAG_TIME: u8 = 19;
const TAG_TIMETZ: u8 = 20;
const TAG_INTERVAL: u8 = 21;
const TAG_VECTOR: u8 = 22;
const TAG_OID: u8 = 23;
const TAG_JSONB: u8 = 24;
const TAG_INET: u8 = 25;
const TAG_NUMERIC: u8 = 26;
const TAG_ARRAY: u8 = 27;

/// Capacity hint ceiling for a decoded segment, in rows.
const ROW_HINT_MAX: usize = 1024;
/// Capacity hint ceiling for one decoded row, in values.
const VALUE_HINT_MAX: usize = 256;
/// Capacity hint ceiling for one decoded vector, in elements.
const VECTOR_HINT_MAX: usize = 1024;
/// Stack buffer for one text-encoded value; wider decimals fall back to heap.
const TEXT_STACK_CAP: usize = 128;

fn corrupt() -> EngineError {
  EngineError::SpillCodec("transition segment is malformed")
}

/// Encodes and frames a whole segment.
pub(crate) fn encode_segment(row_li: &[RowImage]) -> Result<Vec<u8>, EngineError> {
  let count = u32::try_from(row_li.len()).map_err(|_| corrupt())?;
  let capacity = row_li
    .iter()
    .map(|row| 4usize.saturating_add(row.val_li.len().saturating_mul(9)))
    .sum::<usize>()
    .saturating_add(4);
  let mut out = Vec::with_capacity(capacity);
  out.extend_from_slice(&count.to_le_bytes());
  for row in row_li {
    encode_row(row, &mut out)?;
  }
  Frame::pack_adaptive(&out)
    .map_err(|_| EngineError::SpillCodec("transition segment encoding failed"))
}

/// Unframes and decodes a whole segment.
pub(crate) fn decode_segment(raw: &[u8]) -> Result<Vec<RowImage>, EngineError> {
  let body = Frame::unpack(raw).map_err(|_| corrupt())?;
  let mut cursor = Cursor::new(body.as_ref());
  let count = cursor.u32()? as usize;
  let mut row_li = Vec::with_capacity(count.min(cursor.remaining()).min(ROW_HINT_MAX));
  for _ in 0..count {
    row_li.push(decode_row(&mut cursor)?);
  }
  if cursor.remaining() != 0 {
    return Err(corrupt());
  }
  Ok(row_li)
}

/// Encodes and frames a unified `AFTER` event queue segment.
pub(crate) fn encode_after_segment(item_li: &[AfterEvent]) -> Result<Vec<u8>, EngineError> {
  let count = u32::try_from(item_li.len()).map_err(|_| corrupt())?;
  let capacity = item_li
    .iter()
    .map(|item| {
      let old_len = item.old.as_ref().map_or(0, |r| {
        4usize.saturating_add(r.val_li.len().saturating_mul(9))
      });
      let new_len = item.new.as_ref().map_or(0, |r| {
        4usize.saturating_add(r.val_li.len().saturating_mul(9))
      });
      9usize.saturating_add(old_len).saturating_add(new_len)
    })
    .sum::<usize>()
    .saturating_add(4);
  let mut out = Vec::with_capacity(capacity);
  out.extend_from_slice(&count.to_le_bytes());
  for item in item_li {
    let flags = (item.event as u8)
      | (u8::from(item.old.is_some()) << 2)
      | (u8::from(item.new.is_some()) << 3);
    out.push(flags);
    out.extend_from_slice(&item.scope_id.to_le_bytes());
    out.extend_from_slice(&item.target_col_li_idx.to_le_bytes());
    if let Some(old) = &item.old {
      encode_row(old, &mut out)?;
    }
    if let Some(new) = &item.new {
      encode_row(new, &mut out)?;
    }
  }
  Frame::pack_adaptive(&out)
    .map_err(|_| EngineError::SpillCodec("after-queue segment encoding failed"))
}

/// Unframes and decodes a unified `AFTER` event queue segment.
pub(crate) fn decode_after_segment(raw: &[u8]) -> Result<Vec<AfterEvent>, EngineError> {
  let body = Frame::unpack(raw).map_err(|_| corrupt())?;
  let mut cursor = Cursor::new(body.as_ref());
  let count = cursor.u32()? as usize;
  let mut item_li = Vec::with_capacity(count.min(cursor.remaining()).min(ROW_HINT_MAX));
  for _ in 0..count {
    let flags = cursor.u8()?;
    let event = match flags & 0x03 {
      0 => Event::Insert,
      1 => Event::Update,
      2 => Event::Delete,
      3 => Event::Truncate,
      _ => return Err(corrupt()),
    };
    let has_old = flags & 0x04 != 0;
    let has_new = flags & 0x08 != 0;
    let scope_id = cursor.u32()?;
    let target_col_li_idx = cursor.u32()?;
    let old = if has_old {
      Some(decode_row(&mut cursor)?)
    } else {
      None
    };
    let new = if has_new {
      Some(decode_row(&mut cursor)?)
    } else {
      None
    };
    item_li.push(AfterEvent {
      scope_id,
      event,
      target_col_li_idx,
      old,
      new,
    });
  }
  if cursor.remaining() != 0 {
    return Err(corrupt());
  }
  Ok(item_li)
}

fn encode_row(row: &RowImage, out: &mut Vec<u8>) -> Result<(), EngineError> {
  let width = u32::try_from(row.len()).map_err(|_| corrupt())?;
  out.extend_from_slice(&width.to_le_bytes());
  for value in &row.val_li {
    encode_value(value, out)?;
  }
  Ok(())
}

fn decode_row(cursor: &mut Cursor<'_>) -> Result<RowImage, EngineError> {
  let width = cursor.u32()? as usize;
  let mut val_li = Vec::with_capacity(width.min(cursor.remaining()).min(VALUE_HINT_MAX));
  for _ in 0..width {
    val_li.push(decode_value(cursor)?);
  }
  Ok(RowImage { val_li })
}

fn encode_value(value: &OwnedDatum, out: &mut Vec<u8>) -> Result<(), EngineError> {
  match value {
    OwnedDatum::Null => out.push(TAG_NULL),
    OwnedDatum::Bool(value) => {
      out.push(TAG_BOOL);
      out.push(u8::from(*value));
    }
    OwnedDatum::Int1(value) => {
      out.push(TAG_I8);
      out.push(*value as u8);
    }
    OwnedDatum::Int2(value) => {
      out.push(TAG_I16);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::Int4(value) => {
      out.push(TAG_I32);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::Int8(value) => {
      out.push(TAG_I64);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::Uint1(value) => {
      out.push(TAG_U8);
      out.push(*value);
    }
    OwnedDatum::Uint2(value) => {
      out.push(TAG_U16);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::Uint4(value) => {
      out.push(TAG_U32);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::Uint8(value) => {
      out.push(TAG_U64);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::Int128(value) => {
      out.push(TAG_I128);
      out.extend_from_slice(&value.get().to_le_bytes());
    }
    OwnedDatum::Uint128(value) => {
      out.push(TAG_U128);
      out.extend_from_slice(&value.get().to_le_bytes());
    }
    OwnedDatum::Float4(value) => {
      out.push(TAG_F32);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::Float8(value) => {
      out.push(TAG_F64);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::Text(value) => {
      out.push(TAG_TEXT);
      push_raw(out, value.as_bytes())?;
    }
    OwnedDatum::Bytea(value) => {
      out.push(TAG_BYTEA);
      push_raw(out, value.as_slice())?;
    }
    OwnedDatum::Uuid(value) => {
      out.push(TAG_UUID);
      out.extend_from_slice(value.as_bytes());
    }
    OwnedDatum::Timestamp(value) => {
      out.push(TAG_TIMESTAMP);
      out.extend_from_slice(&value.as_nanosecond().to_le_bytes());
    }
    OwnedDatum::Date(value) => {
      out.push(TAG_DATE);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::Time(value) => {
      out.push(TAG_TIME);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::TimeTz(value, offset) => {
      out.push(TAG_TIMETZ);
      out.extend_from_slice(&value.to_le_bytes());
      out.extend_from_slice(&offset.to_le_bytes());
    }
    OwnedDatum::Interval(value) => {
      out.push(TAG_INTERVAL);
      out.extend_from_slice(&value.month.to_le_bytes());
      out.extend_from_slice(&value.day.to_le_bytes());
      out.extend_from_slice(&value.micro.to_le_bytes());
    }
    OwnedDatum::Vector(value) => {
      out.push(TAG_VECTOR);
      let count = u32::try_from(value.len()).map_err(|_| corrupt())?;
      out.extend_from_slice(&count.to_le_bytes());
      for element in value {
        out.extend_from_slice(&element.to_le_bytes());
      }
    }
    OwnedDatum::Oid(value) => {
      out.push(TAG_OID);
      out.extend_from_slice(&value.to_le_bytes());
    }
    OwnedDatum::Jsonb(value) => {
      out.push(TAG_JSONB);
      push_raw(out, value.as_bytes())?;
    }
    OwnedDatum::Inet(value) => {
      out.push(TAG_INET);
      write_display_bytes(out, value)?;
    }
    OwnedDatum::Numeric(value) => {
      out.push(TAG_NUMERIC);
      write_display_bytes(out, value)?;
    }
    OwnedDatum::Array(value) => {
      out.push(TAG_ARRAY);
      push_raw(out, value.as_bytes())?;
    }
  }
  Ok(())
}

fn decode_value(cursor: &mut Cursor<'_>) -> Result<OwnedDatum, EngineError> {
  Ok(match cursor.u8()? {
    TAG_NULL => OwnedDatum::Null,
    TAG_BOOL => OwnedDatum::Bool(cursor.u8()? != 0),
    TAG_I8 => OwnedDatum::Int1(cursor.u8()? as i8),
    TAG_I16 => OwnedDatum::Int2(i16::from_le_bytes(cursor.array()?)),
    TAG_I32 => OwnedDatum::Int4(i32::from_le_bytes(cursor.array()?)),
    TAG_I64 => OwnedDatum::Int8(i64::from_le_bytes(cursor.array()?)),
    TAG_U8 => OwnedDatum::Uint1(cursor.u8()?),
    TAG_U16 => OwnedDatum::Uint2(u16::from_le_bytes(cursor.array()?)),
    TAG_U32 => OwnedDatum::Uint4(u32::from_le_bytes(cursor.array()?)),
    TAG_U64 => OwnedDatum::Uint8(u64::from_le_bytes(cursor.array()?)),
    TAG_I128 => OwnedDatum::Int128(i128::from_le_bytes(cursor.array()?).into()),
    TAG_U128 => OwnedDatum::Uint128(u128::from_le_bytes(cursor.array()?).into()),
    TAG_F32 => OwnedDatum::Float4(f32::from_le_bytes(cursor.array()?)),
    TAG_F64 => OwnedDatum::Float8(f64::from_le_bytes(cursor.array()?)),
    TAG_TEXT => OwnedDatum::Text(LocalHipStr::from(cursor.text()?)),
    TAG_BYTEA => OwnedDatum::Bytea(LocalHipByt::from(cursor.raw_slice()?)),
    TAG_UUID => OwnedDatum::Uuid(Uuid::from_bytes(cursor.array::<16>()?)),
    TAG_TIMESTAMP => OwnedDatum::Timestamp(
      Timestamp::from_nanosecond(i128::from_le_bytes(cursor.array()?))
        .map_err(|_| EngineError::SpillCodec("transition timestamp is invalid"))?,
    ),
    TAG_DATE => OwnedDatum::Date(i32::from_le_bytes(cursor.array()?)),
    TAG_TIME => OwnedDatum::Time(i64::from_le_bytes(cursor.array()?)),
    TAG_TIMETZ => OwnedDatum::TimeTz(
      i64::from_le_bytes(cursor.array()?),
      i32::from_le_bytes(cursor.array()?),
    ),
    TAG_INTERVAL => OwnedDatum::Interval(SqlInterval {
      month: i32::from_le_bytes(cursor.array()?),
      day: i32::from_le_bytes(cursor.array()?),
      micro: i64::from_le_bytes(cursor.array()?),
    }),
    TAG_VECTOR => {
      let count = cursor.u32()? as usize;
      let mut value = Vec::with_capacity(count.min(cursor.remaining() / 4).min(VECTOR_HINT_MAX));
      for _ in 0..count {
        value.push(f32::from_le_bytes(cursor.array()?));
      }
      OwnedDatum::Vector(value)
    }
    TAG_OID => OwnedDatum::Oid(u32::from_le_bytes(cursor.array()?)),
    TAG_JSONB => OwnedDatum::Jsonb(
      JsonbDoc::from_raw_bytes(LocalHipByt::from(cursor.raw_slice()?)).ok_or_else(corrupt)?,
    ),
    TAG_INET => {
      let inet = cursor
        .text()?
        .parse()
        .map_err(|_| EngineError::SpillCodec("transition inet is invalid"))?;
      OwnedDatum::Inet(inet)
    }
    TAG_NUMERIC => OwnedDatum::Numeric(
      SqlDecimal::from_str(cursor.text()?)
        .map_err(|_| EngineError::SpillCodec("transition numeric is invalid"))?,
    ),
    TAG_ARRAY => OwnedDatum::Array(
      SqlArray::from_raw_bytes(LocalHipByt::from(cursor.raw_slice()?)).ok_or_else(corrupt)?,
    ),
    _ => return Err(corrupt()),
  })
}

/// Formats one display value into a stack buffer and appends the bytes.
///
/// Values that exceed the stack buffer (a very wide `numeric`) fall back to a
/// heap string, so the common path never allocates.
fn write_display_bytes(out: &mut Vec<u8>, value: &impl fmt::Display) -> Result<(), EngineError> {
  let mut buf = [0u8; TEXT_STACK_CAP];
  let mut writer = SliceWriter::new(&mut buf);
  match fmt::write(&mut writer, format_args!("{value}")) {
    Ok(()) => push_raw(out, writer.finish()),
    Err(_) => {
      let text = value.to_string();
      push_raw(out, text.as_bytes())
    }
  }
}

/// Stack writer turning one formatted value into borrowed bytes.
struct SliceWriter<'a> {
  buf: &'a mut [u8],
  len: usize,
}

impl<'a> SliceWriter<'a> {
  /// Wraps one stack buffer.
  const fn new(buf: &'a mut [u8]) -> Self {
    Self { buf, len: 0 }
  }

  /// Written prefix of the buffer.
  fn finish(self) -> &'a [u8] {
    &self.buf[..self.len]
  }
}

impl fmt::Write for SliceWriter<'_> {
  fn write_str(&mut self, text: &str) -> fmt::Result {
    let end = self.len.checked_add(text.len()).ok_or(fmt::Error)?;
    let slot = self.buf.get_mut(self.len..end).ok_or(fmt::Error)?;
    slot.copy_from_slice(text.as_bytes());
    self.len = end;
    Ok(())
  }
}

fn push_raw(out: &mut Vec<u8>, raw: &[u8]) -> Result<(), EngineError> {
  let len = u32::try_from(raw.len()).map_err(|_| corrupt())?;
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(raw);
  Ok(())
}

/// Bounds-checked slice reader.
struct Cursor<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> Cursor<'a> {
  const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  const fn remaining(&self) -> usize {
    self.raw.len().saturating_sub(self.pos)
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8], EngineError> {
    let end = self.pos.checked_add(len).ok_or_else(corrupt)?;
    let slice = self.raw.get(self.pos..end).ok_or_else(corrupt)?;
    self.pos = end;
    Ok(slice)
  }

  fn u8(&mut self) -> Result<u8, EngineError> {
    let byte = *self.raw.get(self.pos).ok_or_else(corrupt)?;
    self.pos += 1;
    Ok(byte)
  }

  fn u32(&mut self) -> Result<u32, EngineError> {
    Ok(u32::from_le_bytes(self.array()?))
  }

  fn array<const N: usize>(&mut self) -> Result<[u8; N], EngineError> {
    <[u8; N]>::try_from(self.take(N)?).map_err(|_| corrupt())
  }

  fn raw_slice(&mut self) -> Result<&'a [u8], EngineError> {
    let len = self.u32()? as usize;
    self.take(len)
  }

  fn text(&mut self) -> Result<&'a str, EngineError> {
    from_utf8(self.raw_slice()?).map_err(|_| corrupt())
  }
}
