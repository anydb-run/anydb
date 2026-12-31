//! Datum encoding and covering/include decoding for index keys and values.

use std::{borrow::Cow, net::IpAddr};

use anydb_base::{Datum, HandleKind};
use anydb_int::{ExtInt, Int128, Uint128};
use anydb_spi_type::InetAddr;
use anydb_tuple::{
  CLUSTERED_NON_UNIQUE_INDEX_VALUE, INT_HANDLE_LEN, KeyDatum, NON_UNIQUE_INDEX_VALUE,
  VectorFloat32Ref, decode_key, decode_value, encode_date_wire, encode_inet_key_into, encode_key,
  encode_numeric_key_into, encode_value, key_datum_len, value_datum_len,
};
use ordkey::{encode_bytes, encode_u64_arr};

use super::{
  HandleRef, IndexKeyBuf, LOCAL_INCLUDE_TAG, LOCAL_UNIQUE_INCLUDE_TAG, ScalarValue,
  decode_unique_value_ref,
};
use crate::error::{Error, Result};

/// Converts scalar variants whose key and `INCLUDE` encodings are identical.
fn common_datum(value: Datum<'_>) -> Option<Result<KeyDatum<'_>>> {
  Some(Ok(match value {
    Datum::Null => KeyDatum::Null,
    Datum::Bool(value) => KeyDatum::Int(i64::from(value)),
    Datum::Int1(value) => KeyDatum::Int(i64::from(value)),
    Datum::Int2(value) => KeyDatum::Int(i64::from(value)),
    Datum::Int4(value) => KeyDatum::Int(i64::from(value)),
    Datum::Int8(value) => KeyDatum::Int(value),
    Datum::Uint1(value) => KeyDatum::Uint(u64::from(value)),
    Datum::Uint2(value) => KeyDatum::Uint(u64::from(value)),
    Datum::Uint4(value) => KeyDatum::Uint(u64::from(value)),
    Datum::Uint8(value) => KeyDatum::Uint(value),
    Datum::Float4(value) => KeyDatum::Float(f64::from(value)),
    Datum::Float8(value) => KeyDatum::Float(value),
    Datum::Text(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
    Datum::Bytea(value) => KeyDatum::Bytea(Cow::Borrowed(value)),
    Datum::Uuid(value) => KeyDatum::Bytea(Cow::Owned(value.as_bytes().to_vec())),
    Datum::Hash16(value) => KeyDatum::Bytea(Cow::Owned(value.as_slice().to_vec())),
    Datum::Hash32(value) => KeyDatum::Bytea(Cow::Owned(value.to_vec())),
    Datum::Date(value) => KeyDatum::Int(encode_date_wire(value)),
    Datum::Time(value) => KeyDatum::Int(value),
    Datum::Timestamp(value) => KeyDatum::Int(value.as_microsecond()),
    Datum::Oid(value) => KeyDatum::Uint(u64::from(value)),
    Datum::MacAddr(value) => KeyDatum::Bytea(Cow::Owned(value.to_vec())),
    Datum::MacAddr8(value) => KeyDatum::Bytea(Cow::Owned(value.to_vec())),
    Datum::Vector(value) => {
      let Ok(vec) = VectorFloat32Ref::from_f32(value) else {
        return Some(Err(Error::InvalidVector));
      };
      KeyDatum::Vector(vec.into())
    }
    _ => return None,
  }))
}

/// Converts one SQL value into comparable key form.
pub fn key_datum(value: Datum<'_>) -> Result<KeyDatum<'_>> {
  if let Some(res) = common_datum(value) {
    return res;
  }
  Ok(match value {
    Datum::Int128(value) => {
      let mut raw = [0_u8; 16];
      Int128::new(value.get())
        .encode_memcmp(&mut raw)
        .map_err(|_| Error::InvalidSpec("i128 key encoding"))?;
      KeyDatum::Bytea(Cow::Owned(raw.to_vec()))
    }
    Datum::Uint128(value) => {
      let mut raw = [0_u8; 16];
      Uint128::new(value.get())
        .encode_memcmp(&mut raw)
        .map_err(|_| Error::InvalidSpec("u128 key encoding"))?;
      KeyDatum::Bytea(Cow::Owned(raw.to_vec()))
    }
    Datum::Numeric(value) => {
      let mut out = Vec::with_capacity(24);
      encode_numeric_key_into(value, &mut out)?;
      KeyDatum::Bytea(Cow::Owned(out))
    }
    Datum::Inet(value) => {
      // Reuse `anydb_tuple::encode_inet_key_into` so family, masked network,
      // prefix length, and host address stay byte-identical across engines.
      let spi_inet = match value.addr() {
        IpAddr::V4(addr) => InetAddr::V4 {
          addr: addr.octets(),
          prefix: value.prefix_len(),
        },
        IpAddr::V6(addr) => InetAddr::V6 {
          addr: addr.octets(),
          prefix: value.prefix_len(),
        },
      };
      let mut raw = Vec::with_capacity(34);
      encode_inet_key_into(spi_inet, &mut raw)?;
      KeyDatum::Bytea(Cow::Owned(raw))
    }
    // Canonical equality bytes make numerically equal documents share one key,
    // so uniqueness, equality probes and deletes agree on the same entry.
    Datum::Jsonb(value) => {
      let mut out = Vec::with_capacity(value.as_bytes().len());
      value.try_write_canonical_key(&mut out)?;
      KeyDatum::Bytea(Cow::Owned(out))
    }
    Datum::Bit(value) => {
      // Prefix-free payload bytes followed by big-endian bit length match `BitRef::cmp_pg`.
      let mut out = Vec::with_capacity(value.payload().len() + 10);
      encode_bytes(value.payload(), &mut out);
      out.extend_from_slice(&encode_u64_arr(value.bit_len()));
      KeyDatum::Bytea(Cow::Owned(out))
    }
    Datum::TsVector(_) => return Err(Error::InvalidSpec("unsupported index key type: tsvector")),
    Datum::TsQuery(_) => return Err(Error::InvalidSpec("unsupported index key type: tsquery")),
    _ => return Err(Error::InvalidSpec("unsupported index key type")),
  })
}

/// Converts one SQL value into the lossless payload used by `INCLUDE`
/// columns.
///
/// Unlike [`key_datum`] this form never normalizes or drops precision: values
/// whose comparable encoding is deliberately lossy (numeric scale, wide
/// integers, temporal and container types) become raw bytes and decode back as
/// [`ScalarValue::Raw`].
pub fn include_datum(value: Datum<'_>) -> Result<KeyDatum<'_>> {
  if let Some(res) = common_datum(value) {
    return res;
  }
  Ok(match value {
    Datum::Int128(value) => KeyDatum::Bytea(Cow::Owned(value.get().to_be_bytes().to_vec())),
    Datum::Uint128(value) => KeyDatum::Bytea(Cow::Owned(value.get().to_be_bytes().to_vec())),
    Datum::Numeric(value) => {
      let mut out = Vec::with_capacity(24);
      value.write_text_bytes(&mut out);
      KeyDatum::Bytea(Cow::Owned(out))
    }
    Datum::Inet(value) => KeyDatum::Bytea(Cow::Owned(value.to_string().into_bytes())),
    Datum::Jsonb(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
    Datum::TimeTz(micro, offset) => {
      let mut out = Vec::with_capacity(12);
      out.extend_from_slice(&micro.to_be_bytes());
      out.extend_from_slice(&offset.to_be_bytes());
      KeyDatum::Bytea(Cow::Owned(out))
    }
    Datum::Interval(value) => {
      let mut out = Vec::with_capacity(16);
      out.extend_from_slice(&value.month.to_be_bytes());
      out.extend_from_slice(&value.day.to_be_bytes());
      out.extend_from_slice(&value.micro.to_be_bytes());
      KeyDatum::Bytea(Cow::Owned(out))
    }
    Datum::Array(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
    Datum::Bit(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
    Datum::TsVector(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
    Datum::TsQuery(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
    _ => return Err(Error::InvalidSpec("unsupported include value type")),
  })
}

/// Encodes one comparable key column into a stack buffer.
pub fn encode_key_col_into(value: Datum<'_>, out: &mut IndexKeyBuf) -> Result<()> {
  match value {
    Datum::Uuid(uuid) => {
      encode_key(&KeyDatum::Bytea(Cow::Borrowed(uuid.as_bytes())), out)?;
    }
    Datum::Hash16(hash) => {
      encode_key(&KeyDatum::Bytea(Cow::Borrowed(hash.as_slice())), out)?;
    }
    Datum::Hash32(hash) => {
      encode_key(&KeyDatum::Bytea(Cow::Borrowed(hash)), out)?;
    }
    Datum::MacAddr(value) => encode_key(&KeyDatum::Bytea(Cow::Borrowed(&value)), out)?,
    Datum::MacAddr8(value) => encode_key(&KeyDatum::Bytea(Cow::Borrowed(&value)), out)?,
    Datum::Int128(value) => {
      let mut raw = [0_u8; 16];
      Int128::new(value.get())
        .encode_memcmp(&mut raw)
        .map_err(|_| Error::InvalidSpec("i128 key encoding"))?;
      encode_key(&KeyDatum::Bytea(Cow::Borrowed(&raw)), out)?;
    }
    Datum::Uint128(value) => {
      let mut raw = [0_u8; 16];
      Uint128::new(value.get())
        .encode_memcmp(&mut raw)
        .map_err(|_| Error::InvalidSpec("u128 key encoding"))?;
      encode_key(&KeyDatum::Bytea(Cow::Borrowed(&raw)), out)?;
    }
    _ => encode_key(&key_datum(value)?, out)?,
  }
  Ok(())
}

/// Encodes one lossless `INCLUDE` value payload.
pub fn encode_value_datum(value: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  match value {
    Datum::Uuid(uuid) => {
      encode_value(&KeyDatum::Bytea(Cow::Borrowed(uuid.as_bytes())), out)?;
    }
    Datum::Hash16(hash) => {
      encode_value(&KeyDatum::Bytea(Cow::Borrowed(hash.as_slice())), out)?;
    }
    Datum::Hash32(hash) => {
      encode_value(&KeyDatum::Bytea(Cow::Borrowed(hash)), out)?;
    }
    Datum::MacAddr(value) => encode_value(&KeyDatum::Bytea(Cow::Borrowed(&value)), out)?,
    Datum::MacAddr8(value) => encode_value(&KeyDatum::Bytea(Cow::Borrowed(&value)), out)?,
    Datum::Int128(value) => {
      let raw = value.get().to_be_bytes();
      encode_value(&KeyDatum::Bytea(Cow::Borrowed(&raw)), out)?;
    }
    Datum::Uint128(value) => {
      let raw = value.get().to_be_bytes();
      encode_value(&KeyDatum::Bytea(Cow::Borrowed(&raw)), out)?;
    }
    Datum::TimeTz(micro, offset) => {
      let mut raw = [0_u8; 12];
      raw[..8].copy_from_slice(&micro.to_be_bytes());
      raw[8..].copy_from_slice(&offset.to_be_bytes());
      encode_value(&KeyDatum::Bytea(Cow::Borrowed(&raw)), out)?;
    }
    Datum::Interval(value) => {
      let mut raw = [0_u8; 16];
      raw[..4].copy_from_slice(&value.month.to_be_bytes());
      raw[4..8].copy_from_slice(&value.day.to_be_bytes());
      raw[8..].copy_from_slice(&value.micro.to_be_bytes());
      encode_value(&KeyDatum::Bytea(Cow::Borrowed(&raw)), out)?;
    }
    _ => encode_value(&include_datum(value)?, out)?,
  }
  Ok(())
}

/// Converts one decoded datum into its owned scalar form.
fn scalar(value: KeyDatum<'_>) -> ScalarValue {
  match value {
    KeyDatum::Null => ScalarValue::Null,
    KeyDatum::Int(value) => ScalarValue::Int(value),
    KeyDatum::Uint(value) => ScalarValue::Uint(value),
    KeyDatum::Float(value) => ScalarValue::Float(value),
    KeyDatum::Bytea(raw) => ScalarValue::Raw(raw.into_owned()),
    KeyDatum::Vector(vector) => ScalarValue::Vector(vector_of(vector.as_raw())),
  }
}

/// Decodes a little-endian `f32` payload.
fn vector_of(raw: &[u8]) -> Vec<f32> {
  raw
    .as_chunks::<4>()
    .0
    .iter()
    .map(|chunk| f32::from_le_bytes(*chunk))
    .collect()
}

/// Consume the key columns, leaving the handle in the borrowed input.
pub(crate) fn decode_key_datum_li(data: &mut &[u8], count: usize) -> Result<Vec<ScalarValue>> {
  let mut out = Vec::with_capacity(count);
  for _ in 0..count {
    out.push(scalar(decode_key(data)?));
  }
  Ok(out)
}

/// Decodes every non-comparable datum in a value payload.
pub fn decode_value_datum_li(raw: &[u8]) -> Result<Vec<ScalarValue>> {
  let mut data = raw;
  let mut out = Vec::new();
  while !data.is_empty() {
    let value = decode_value(&mut data)?;
    out.push(scalar(value));
  }
  Ok(out)
}

/// Validates the declared number of `INCLUDE` datums without allocating.
pub(crate) fn validate_include_value(raw: &[u8], expected_len: usize) -> Result<()> {
  decode_covering_value_into(raw, expected_len, &[], &mut Vec::new())
}

/// Skips `count` encoded key columns without allocating, returning whether any
/// column was `NULL` and the remaining handle tail slice.
pub(crate) fn skip_key_cols(raw: &[u8], count: usize) -> Result<(bool, &[u8])> {
  let mut data = raw;
  let mut any_null = false;
  for _ in 0..count {
    any_null |= data.first() == Some(&0x00);
    let len = key_datum_len(data)?;
    data = data
      .get(len..)
      .ok_or(Error::CorruptEntry("truncated datum in an index entry"))?;
  }
  Ok((any_null, data))
}

/// Decodes only the sorted `need_pos_li` key columns from `raw` into `out`.
///
/// Unrequested columns are skipped without allocating and the unconsumed handle
/// tail is returned along with whether any key column was `NULL`.
pub(crate) fn decode_covering_key_into<'a>(
  raw: &'a [u8],
  count: usize,
  need_pos_li: &[usize],
  out: &mut Vec<ScalarValue>,
) -> Result<(bool, &'a [u8])> {
  out.clear();
  let mut data = raw;
  let mut any_null = false;
  let mut next_idx = 0usize;
  for pos in 0..count {
    any_null |= data.first() == Some(&0x00);
    if need_pos_li.get(next_idx) == Some(&pos) {
      let value = decode_key(&mut data)?;
      out.push(scalar(value));
      next_idx += 1;
    } else {
      let len = key_datum_len(data)?;
      data = data
        .get(len..)
        .ok_or(Error::CorruptEntry("truncated datum in an index entry"))?;
    }
  }
  if next_idx != need_pos_li.len() {
    return Err(Error::InvalidSpec("covering key position out of range"));
  }
  Ok((any_null, data))
}

/// Splits a local unique `INCLUDE` value into `(handle, include_raw)` using
/// the declared `kind`.
fn split_local_unique_include(value: &[u8], kind: HandleKind) -> Result<(HandleRef<'_>, &[u8])> {
  let Some((&tag, rest)) = value.split_first() else {
    return Err(Error::CorruptEntry("local unique include header"));
  };
  if tag != LOCAL_UNIQUE_INCLUDE_TAG {
    return Err(Error::CorruptEntry("unique include entry has no tag"));
  }
  match kind {
    HandleKind::IntHandle => {
      let (&raw, include_raw) = rest
        .split_first_chunk::<INT_HANDLE_LEN>()
        .ok_or(Error::CorruptEntry("local unique integer handle width"))?;
      Ok((HandleRef::Int(i64::from_be_bytes(raw)), include_raw))
    }
    HandleKind::CommonHandle => {
      let (&len_raw, body) = rest
        .split_first_chunk::<2>()
        .ok_or(Error::CorruptEntry("local unique include header"))?;
      let len = usize::from(u16::from_le_bytes(len_raw));
      if len == 0 {
        return Err(Error::CorruptEntry("empty common handle"));
      }
      let (handle_raw, include_raw) = body
        .split_at_checked(len)
        .ok_or(Error::CorruptEntry("local unique include handle"))?;
      Ok((HandleRef::Common(handle_raw), include_raw))
    }
  }
}

/// Borrowed handle and `INCLUDE` payload extracted from an entry value.
pub(crate) type ParsedEntryValue<'a> = (Option<HandleRef<'a>>, Option<&'a [u8]>);

/// Validates an entry value and borrows its value-resident handle and
/// `INCLUDE` payload slice without allocating.
pub(crate) fn parse_entry_value(
  unique: bool,
  has_include: bool,
  handle_kind: HandleKind,
  payload: &[u8],
  has_tail: bool,
) -> Result<ParsedEntryValue<'_>> {
  match (unique, has_tail, has_include) {
    (false, false, _) => Err(Error::CorruptEntry("non-unique entry has no handle tail")),
    (_, true, true) => match payload.split_first() {
      Some((&LOCAL_INCLUDE_TAG, rest)) => Ok((None, Some(rest))),
      _ if unique => Err(Error::CorruptEntry(
        "demoted unique entry has no include tag",
      )),
      _ => Err(Error::CorruptEntry("covered entry has no include tag")),
    },
    (_, true, false) => {
      let expected = match handle_kind {
        HandleKind::IntHandle => NON_UNIQUE_INDEX_VALUE.as_slice(),
        HandleKind::CommonHandle => CLUSTERED_NON_UNIQUE_INDEX_VALUE.as_slice(),
      };
      if payload == expected {
        Ok((None, None))
      } else {
        Err(Error::CorruptEntry("unexpected non-unique index value"))
      }
    }
    (true, false, true) => {
      let (handle, include_raw) = split_local_unique_include(payload, handle_kind)?;
      Ok((Some(handle), Some(include_raw)))
    }
    (true, false, false) => Ok((Some(decode_unique_value_ref(payload, handle_kind)?), None)),
  }
}

/// Decodes only the sorted `need_pos_li` `INCLUDE` columns from `raw` into `out`.
///
/// Unrequested columns are skipped without allocating while still validating
/// every column boundary, sentinel tag and total column count.
pub(crate) fn decode_covering_value_into(
  raw: &[u8],
  expected_len: usize,
  need_pos_li: &[usize],
  out: &mut Vec<ScalarValue>,
) -> Result<()> {
  out.clear();
  let mut data = raw;
  let mut next_idx = 0usize;
  for pos in 0..expected_len {
    if data.is_empty() {
      return Err(Error::CorruptEntry("include column count mismatch"));
    }
    if need_pos_li.get(next_idx) == Some(&pos) {
      let value = decode_value(&mut data)?;
      out.push(scalar(value));
      next_idx += 1;
    } else {
      let len = value_datum_len(data)?;
      data = data
        .get(len..)
        .ok_or(Error::CorruptEntry("truncated datum in an index entry"))?;
    }
  }
  if next_idx != need_pos_li.len() {
    return Err(Error::InvalidSpec("covering include position out of range"));
  }
  if !data.is_empty() {
    return Err(Error::CorruptEntry("include column count mismatch"));
  }
  Ok(())
}
