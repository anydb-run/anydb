//! Deterministic binary row, order-preserving index key, outbox, and FTS codecs for mocks.

use core::{cmp::Ordering, mem::take, str::from_utf8};

use anydb_spi_rel::OutboxItem;
use anydb_spi_type::{ColId, Datum, OwnedDatum};
use ihash::hash64;

/// Magic header tagging rows encoded by [`encode_row`].
const ROW_MAGIC: [u8; 4] = *b"MROW";

/// Magic header tagging outbox records encoded by [`encode_outbox`].
const OUTBOX_MAGIC: [u8; 4] = *b"MOBX";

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

/// Encodes a list of `(ColId, OwnedDatum)` pairs into a tagged mock row buffer.
pub fn encode_row(col_li: &[(ColId, OwnedDatum)]) -> Vec<u8> {
  let mut out = Vec::with_capacity(8 + col_li.len() * 16);
  out.extend_from_slice(&ROW_MAGIC);
  out.extend_from_slice(&(col_li.len() as u32).to_be_bytes());
  for (col_id, val) in col_li {
    out.extend_from_slice(&col_id.get().to_be_bytes());
    encode_owned_tagged(&mut out, val);
  }
  out
}

/// Decodes a row encoded by [`encode_row`]; returns `None` for opaque raw payloads.
pub fn decode_row(raw: &[u8]) -> Option<Vec<(ColId, OwnedDatum)>> {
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

/// Extracts ordered key values for `key_col_li` from a decoded mock row.
pub fn extract_key_li(row: &[(ColId, OwnedDatum)], key_col_li: &[ColId]) -> Vec<OwnedDatum> {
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

/// Encodes borrowed key datums in deterministic order-preserving byte order.
pub fn encode_key_col(col_li: &[Datum<'_>], out: &mut Vec<u8>) {
  for datum in col_li {
    encode_datum_ord(*datum, out);
  }
}

/// Encodes owned key datums in deterministic order-preserving byte order.
pub fn encode_owned_key_col(col_li: &[OwnedDatum], out: &mut Vec<u8>) {
  for datum in col_li {
    encode_datum_ord(datum.as_datum(), out);
  }
}

/// Returns whether any datum in `col_li` is SQL `NULL`.
#[inline]
pub fn has_null_owned(col_li: &[OwnedDatum]) -> bool {
  col_li.iter().any(|d| matches!(d, OwnedDatum::Null))
}

/// Returns whether any borrowed datum in `col_li` is SQL `NULL`.
#[inline]
pub fn has_null_datum(col_li: &[Datum<'_>]) -> bool {
  col_li.iter().any(|d| d.is_null())
}

/// Simple lowercase ASCII alphanumeric tokenizer for mock full-text indexes.
pub fn tokenize_text(text: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut cur = String::new();
  for ch in text.chars() {
    if ch.is_alphanumeric() {
      for low in ch.to_lowercase() {
        cur.push(low);
      }
    } else if !cur.is_empty() {
      out.push(take(&mut cur));
    }
  }
  if !cur.is_empty() {
    out.push(cur);
  }
  out.sort();
  out.dedup();
  out
}

/// Computes a deterministic hash bucket remainder for partition routing.
pub fn hash_partition_bucket(key_li: &[Datum<'_>], modulus: u32) -> u32 {
  if modulus == 0 {
    return 0;
  }
  let mut buf = Vec::new();
  encode_key_col(key_li, &mut buf);
  (hash64(&buf) % u64::from(modulus)) as u32
}

/// Compares two owned datums for mock range partition pruning and routing.
pub fn cmp_owned_datum(a: &OwnedDatum, b: &OwnedDatum) -> Option<Ordering> {
  match (a, b) {
    (OwnedDatum::Null, OwnedDatum::Null) => Some(Ordering::Equal),
    (OwnedDatum::Bool(x), OwnedDatum::Bool(y)) => Some(x.cmp(y)),
    (OwnedDatum::Int1(x), OwnedDatum::Int1(y)) => Some(x.cmp(y)),
    (OwnedDatum::Int2(x), OwnedDatum::Int2(y)) => Some(x.cmp(y)),
    (OwnedDatum::Int4(x), OwnedDatum::Int4(y)) => Some(x.cmp(y)),
    (OwnedDatum::Int8(x), OwnedDatum::Int8(y)) => Some(x.cmp(y)),
    (OwnedDatum::Uint8(x), OwnedDatum::Uint8(y)) => Some(x.cmp(y)),
    (OwnedDatum::Int4(x), OwnedDatum::Int8(y)) => Some(i64::from(*x).cmp(y)),
    (OwnedDatum::Int8(x), OwnedDatum::Int4(y)) => Some(x.cmp(&i64::from(*y))),
    (OwnedDatum::Text(x), OwnedDatum::Text(y)) => Some(x.cmp(y)),
    (OwnedDatum::Bytea(x), OwnedDatum::Bytea(y)) => Some(x.cmp(y)),
    (OwnedDatum::Timestamp(x), OwnedDatum::Timestamp(y)) => Some(x.cmp(y)),
    (OwnedDatum::Date(x), OwnedDatum::Date(y)) => Some(x.cmp(y)),
    _ => None,
  }
}

/// Encodes one [`OutboxItem`] into KV bytes.
pub fn encode_outbox(item: &OutboxItem) -> Vec<u8> {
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
pub fn decode_outbox(raw: &[u8]) -> Option<OutboxItem> {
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

fn encode_datum_ord(datum: Datum<'_>, out: &mut Vec<u8>) {
  match datum {
    Datum::Null => out.push(TAG_NULL),
    Datum::Bool(v) => {
      out.push(TAG_BOOL);
      out.push(u8::from(v));
    }
    Datum::Int1(v) => {
      out.push(TAG_INT1);
      out.push((v as u8) ^ 0x80);
    }
    Datum::Int2(v) => {
      out.push(TAG_INT2);
      out.extend_from_slice(&((v as u16) ^ 0x8000).to_be_bytes());
    }
    Datum::Int4(v) => {
      out.push(TAG_INT4);
      out.extend_from_slice(&((v as u32) ^ (1u32 << 31)).to_be_bytes());
    }
    Datum::Int8(v) => {
      out.push(TAG_INT8);
      out.extend_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
    }
    Datum::Uint8(v) => {
      out.push(TAG_UINT8);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Float4(v) => {
      out.push(TAG_FLOAT4);
      out.extend_from_slice(&ord_f32(v).to_be_bytes());
    }
    Datum::Float8(v) => {
      out.push(TAG_FLOAT8);
      out.extend_from_slice(&ord_f64(v).to_be_bytes());
    }
    Datum::Text(v) => {
      out.push(TAG_TEXT);
      push_escaped(out, v.as_bytes());
    }
    Datum::Bytea(v) => {
      out.push(TAG_BYTEA);
      push_escaped(out, v);
    }
    Datum::Timestamp(v) => {
      out.push(TAG_TIMESTAMP);
      out.extend_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
    }
    Datum::Date(v) => {
      out.push(TAG_DATE);
      out.extend_from_slice(&((v as u32) ^ (1u32 << 31)).to_be_bytes());
    }
    other => {
      out.push(0xFE);
      out.extend_from_slice(&hash64(format!("{other:?}").as_bytes()).to_be_bytes());
    }
  }
}

fn push_escaped(out: &mut Vec<u8>, bytes: &[u8]) {
  for &b in bytes {
    if b == 0 {
      out.push(0);
      out.push(0xFF);
    } else {
      out.push(b);
    }
  }
  out.push(0);
  out.push(0);
}

fn ord_f32(v: f32) -> u32 {
  let bits = v.to_bits();
  if bits & (1u32 << 31) != 0 {
    !bits
  } else {
    bits ^ (1u32 << 31)
  }
}

fn ord_f64(v: f64) -> u64 {
  let bits = v.to_bits();
  if bits & (1u64 << 63) != 0 {
    !bits
  } else {
    bits ^ (1u64 << 63)
  }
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

fn write_bytes(out: &mut Vec<u8>, raw: &[u8]) {
  out.extend_from_slice(&(raw.len() as u32).to_be_bytes());
  out.extend_from_slice(raw);
}

fn read_bytes<'a>(cur: &mut &'a [u8]) -> Option<&'a [u8]> {
  let len = read_u32(cur)? as usize;
  let (head, tail) = cur.split_at_checked(len)?;
  *cur = tail;
  Some(head)
}

fn read_u8(cur: &mut &[u8]) -> Option<u8> {
  let (&first, tail) = cur.split_first()?;
  *cur = tail;
  Some(first)
}

fn read_u16(cur: &mut &[u8]) -> Option<u16> {
  let (head, tail) = cur.split_at_checked(2)?;
  *cur = tail;
  Some(u16::from_be_bytes(head.try_into().ok()?))
}

fn read_u32(cur: &mut &[u8]) -> Option<u32> {
  let (head, tail) = cur.split_at_checked(4)?;
  *cur = tail;
  Some(u32::from_be_bytes(head.try_into().ok()?))
}

fn read_u64(cur: &mut &[u8]) -> Option<u64> {
  let (head, tail) = cur.split_at_checked(8)?;
  *cur = tail;
  Some(u64::from_be_bytes(head.try_into().ok()?))
}
