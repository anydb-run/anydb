//! Binary row and outbox codecs for the `anydb_spi_rel` KV bridge.
//!
//! Opaque row payloads without the `SROW` header are stored and returned
//! verbatim so callers can supply arbitrary encoded bytes when no secondary
//! index maintenance is required.

use core::str::from_utf8;

use anydb_spi_rel::OutboxItem;
use anydb_spi_type::{ColId, OwnedDatum};

const ROW_MAGIC: [u8; 4] = *b"SROW";
const OUTBOX_MAGIC: [u8; 4] = *b"SOBX";

const TAG_NULL: u8 = 0;
const TAG_BOOL: u8 = 1;
const TAG_INT1: u8 = 2;
const TAG_INT2: u8 = 3;
const TAG_INT4: u8 = 4;
const TAG_INT8: u8 = 5;
const TAG_UINT8: u8 = 6;
const TAG_FLOAT4: u8 = 7;
const TAG_FLOAT8: u8 = 8;
const TAG_TEXT: u8 = 9;
const TAG_BYTEA: u8 = 10;
const TAG_TIMESTAMP: u8 = 11;
const TAG_DATE: u8 = 12;

/// Encodes `(ColId, OwnedDatum)` pairs into a tagged SPI row payload.
pub fn encode_spi_row(col_li: &[(ColId, OwnedDatum)]) -> Vec<u8> {
  let mut out = Vec::with_capacity(8 + col_li.len() * 16);
  out.extend_from_slice(&ROW_MAGIC);
  out.extend_from_slice(&(col_li.len() as u32).to_be_bytes());
  for (col_id, val) in col_li {
    out.extend_from_slice(&col_id.get().to_be_bytes());
    encode_owned_tagged(&mut out, val);
  }
  out
}

/// Decodes a row encoded by [`encode_spi_row`]; returns `None` for opaque raw payloads.
pub fn decode_spi_row(raw: &[u8]) -> Option<Vec<(ColId, OwnedDatum)>> {
  if raw.len() < 8 || raw.get(..4)? != ROW_MAGIC {
    return None;
  }
  let mut cur = raw.get(4..)?;
  let count = read_u32(&mut cur)? as usize;
  let mut out = Vec::with_capacity(count.min(256));
  for _ in 0..count {
    let col_id = ColId::new(read_u32(&mut cur)?);
    let val = decode_owned_tagged(&mut cur)?;
    out.push((col_id, val));
  }
  if !cur.is_empty() {
    return None;
  }
  Some(out)
}

/// Extracts ordered key values for `key_col_li` from a decoded row.
pub(crate) fn extract_key_li(row: &[(ColId, OwnedDatum)], key_col_li: &[ColId]) -> Vec<OwnedDatum> {
  let mut out = Vec::with_capacity(key_col_li.len());
  for cid in key_col_li {
    let found = row
      .iter()
      .find(|(id, _)| id == cid)
      .map(|(_, v)| v.clone())
      .unwrap_or(OwnedDatum::Null);
    out.push(found);
  }
  out
}

/// Whether any datum in `col_li` is SQL `NULL`.
#[inline]
pub(crate) fn has_null_owned(col_li: &[OwnedDatum]) -> bool {
  col_li.iter().any(|d| matches!(d, OwnedDatum::Null))
}

/// Encodes one [`OutboxItem`] into KV bytes.
pub(crate) fn encode_outbox(item: &OutboxItem) -> Vec<u8> {
  let mut out = Vec::with_capacity(28 + item.topic.len() + item.key.len() + item.payload.len());
  out.extend_from_slice(&OUTBOX_MAGIC);
  out.extend_from_slice(&item.hop.to_be_bytes());
  out.extend_from_slice(&item.max_hop.to_be_bytes());
  out.extend_from_slice(&item.deliver_after_ms.to_be_bytes());
  write_bytes(&mut out, item.topic.as_bytes());
  write_bytes(&mut out, &item.key);
  write_bytes(&mut out, &item.payload);
  out
}

/// Decodes an [`OutboxItem`] encoded by [`encode_outbox`].
pub(crate) fn decode_outbox(raw: &[u8]) -> Option<OutboxItem> {
  if raw.len() < 16 || raw.get(..4)? != OUTBOX_MAGIC {
    return None;
  }
  let mut cur = raw.get(4..)?;
  let hop = read_u16(&mut cur)?;
  let max_hop = read_u16(&mut cur)?;
  let deliver_after_ms = read_u64(&mut cur)?;
  let topic_raw = read_bytes(&mut cur)?;
  let topic = from_utf8(topic_raw).ok()?.to_owned();
  let key = read_bytes(&mut cur)?.to_vec();
  let payload = read_bytes(&mut cur)?.to_vec();
  if !cur.is_empty() {
    return None;
  }
  Some(OutboxItem {
    topic,
    key,
    payload,
    hop,
    max_hop,
    deliver_after_ms,
  })
}

fn encode_owned_tagged(out: &mut Vec<u8>, val: &OwnedDatum) {
  match val {
    OwnedDatum::Null => out.push(TAG_NULL),
    OwnedDatum::Bool(v) => {
      out.push(TAG_BOOL);
      out.push(u8::from(*v));
    }
    OwnedDatum::Int1(v) => {
      out.push(TAG_INT1);
      out.push(*v as u8);
    }
    OwnedDatum::Int2(v) => {
      out.push(TAG_INT2);
      out.extend_from_slice(&v.to_be_bytes());
    }
    OwnedDatum::Int4(v) => {
      out.push(TAG_INT4);
      out.extend_from_slice(&v.to_be_bytes());
    }
    OwnedDatum::Int8(v) => {
      out.push(TAG_INT8);
      out.extend_from_slice(&v.to_be_bytes());
    }
    OwnedDatum::Uint8(v) => {
      out.push(TAG_UINT8);
      out.extend_from_slice(&v.to_be_bytes());
    }
    OwnedDatum::Float4(v) => {
      out.push(TAG_FLOAT4);
      out.extend_from_slice(&v.to_be_bytes());
    }
    OwnedDatum::Float8(v) => {
      out.push(TAG_FLOAT8);
      out.extend_from_slice(&v.to_be_bytes());
    }
    OwnedDatum::Text(v) => {
      out.push(TAG_TEXT);
      write_bytes(out, v.as_bytes());
    }
    OwnedDatum::Bytea(v) => {
      out.push(TAG_BYTEA);
      write_bytes(out, v);
    }
    OwnedDatum::Timestamp(v) => {
      out.push(TAG_TIMESTAMP);
      out.extend_from_slice(&v.to_be_bytes());
    }
    OwnedDatum::Date(v) => {
      out.push(TAG_DATE);
      out.extend_from_slice(&v.to_be_bytes());
    }
    _ => out.push(TAG_NULL),
  }
}

fn decode_owned_tagged(cur: &mut &[u8]) -> Option<OwnedDatum> {
  let tag = read_u8(cur)?;
  Some(match tag {
    TAG_NULL => OwnedDatum::Null,
    TAG_BOOL => OwnedDatum::Bool(read_u8(cur)? != 0),
    TAG_INT1 => OwnedDatum::Int1(read_u8(cur)? as i8),
    TAG_INT2 => OwnedDatum::Int2(i16::from_be_bytes([read_u8(cur)?, read_u8(cur)?])),
    TAG_INT4 => OwnedDatum::Int4(read_u32(cur)? as i32),
    TAG_INT8 => OwnedDatum::Int8(read_u64(cur)? as i64),
    TAG_UINT8 => OwnedDatum::Uint8(read_u64(cur)?),
    TAG_FLOAT4 => OwnedDatum::Float4(f32::from_bits(read_u32(cur)?)),
    TAG_FLOAT8 => OwnedDatum::Float8(f64::from_bits(read_u64(cur)?)),
    TAG_TEXT => {
      let raw = read_bytes(cur)?;
      OwnedDatum::Text(from_utf8(raw).ok()?.into())
    }
    TAG_BYTEA => OwnedDatum::Bytea(read_bytes(cur)?.into()),
    TAG_TIMESTAMP => OwnedDatum::Timestamp(read_u64(cur)? as i64),
    TAG_DATE => OwnedDatum::Date(read_u32(cur)? as i32),
    _ => return None,
  })
}

#[inline]
fn write_bytes(out: &mut Vec<u8>, raw: &[u8]) {
  out.extend_from_slice(&(raw.len() as u32).to_be_bytes());
  out.extend_from_slice(raw);
}

#[inline]
fn read_bytes<'a>(cur: &mut &'a [u8]) -> Option<&'a [u8]> {
  let len = read_u32(cur)? as usize;
  let (head, tail) = cur.split_at_checked(len)?;
  *cur = tail;
  Some(head)
}

#[inline]
fn read_u8(cur: &mut &[u8]) -> Option<u8> {
  let (&first, tail) = cur.split_first()?;
  *cur = tail;
  Some(first)
}

#[inline]
fn read_u16(cur: &mut &[u8]) -> Option<u16> {
  let (head, tail) = cur.split_at_checked(2)?;
  *cur = tail;
  Some(u16::from_be_bytes(head.try_into().ok()?))
}

#[inline]
fn read_u32(cur: &mut &[u8]) -> Option<u32> {
  let (head, tail) = cur.split_at_checked(4)?;
  *cur = tail;
  Some(u32::from_be_bytes(head.try_into().ok()?))
}

#[inline]
fn read_u64(cur: &mut &[u8]) -> Option<u64> {
  let (head, tail) = cur.split_at_checked(8)?;
  *cur = tail;
  Some(u64::from_be_bytes(head.try_into().ok()?))
}
