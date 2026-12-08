//! Indexed binary JSONB encoding from a parsed JSON value.

use core::fmt;

use itoa::Buffer as ItoaBuffer;
use sonic_rs::{JsonContainerTrait, JsonType, JsonValueTrait, Value};
use zmij::Buffer as ZmijBuffer;

use super::{
  COUNT_MASK, JSONB_BIN_MAGIC, KIND_ARRAY, KIND_OBJECT, KIND_SCALAR, KIND_SHIFT, OFF_MASK,
  TAG_CONTAINER, TAG_FALSE, TAG_INT64, TAG_NULL, TAG_NUMBER, TAG_SHIFT, TAG_STRING, TAG_TRUE,
  cmp_key_bytes, read_jentry, validate::MAX_JSON_DEPTH,
};
use crate::{array::SqlArrayRef, datum::write_hex_bytea, error::Error, numeric::SqlDecimal};

pub(crate) fn encode_value(value: &Value, out: &mut Vec<u8>, depth: usize) -> Result<(), Error> {
  if depth > MAX_JSON_DEPTH {
    return Err(Error::LimitExceeded("jsonb nesting exceeds 64 levels"));
  }
  match value.get_type() {
    JsonType::Object | JsonType::Array => encode_container(value, out, depth),
    _ => {
      let header = (KIND_SCALAR << KIND_SHIFT) | 1;
      out.extend_from_slice(&header.to_le_bytes());
      let entry_pos = out.len();
      out.extend_from_slice(&0_u32.to_le_bytes());
      let payload_start = out.len();
      let tag = write_scalar_payload(value, out)?;
      let payload_len = out.len() - payload_start;
      if payload_len > OFF_MASK as usize {
        return Err(Error::LimitExceeded("jsonb scalar exceeds 512 MiB"));
      }
      let entry = (tag << TAG_SHIFT) | (payload_len as u32);
      out[entry_pos..entry_pos + 4].copy_from_slice(&entry.to_le_bytes());
      Ok(())
    }
  }
}

fn encode_container(value: &Value, out: &mut Vec<u8>, depth: usize) -> Result<(), Error> {
  if depth >= MAX_JSON_DEPTH {
    return Err(Error::LimitExceeded("jsonb nesting exceeds 64 levels"));
  }
  if let Some(arr) = value.as_array() {
    let count = arr.len();
    if count > COUNT_MASK as usize {
      return Err(Error::LimitExceeded("jsonb array element count overflow"));
    }
    let header = (KIND_ARRAY << KIND_SHIFT) | (count as u32);
    out.extend_from_slice(&header.to_le_bytes());
    let table_start = out.len();
    let table_len = count
      .checked_mul(4)
      .ok_or(Error::LimitExceeded("jsonb entry table overflow"))?;
    out.resize(
      table_start
        .checked_add(table_len)
        .ok_or(Error::LimitExceeded("jsonb entry table overflow"))?,
      0,
    );
    let payload_start = out.len();
    for (idx, item) in arr.into_iter().enumerate() {
      let tag = write_any_payload(item, out, depth + 1)?;
      let cumulative_end = out.len() - payload_start;
      if cumulative_end > OFF_MASK as usize {
        return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
      }
      let entry = (tag << TAG_SHIFT) | (cumulative_end as u32);
      let pos = table_start + idx * 4;
      out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
    }
    return Ok(());
  }
  let Some(obj) = value.as_object() else {
    return Err(Error::Protocol("expected jsonb container"));
  };
  let mut pair_li: Vec<(&str, &Value)> = obj.iter().collect();
  pair_li.sort_by(|a, b| cmp_key_bytes(a.0.as_bytes(), b.0.as_bytes()));
  // Keep the last value when duplicate keys appear, matching PostgreSQL jsonb.
  pair_li.dedup_by(|later, kept| {
    if later.0 == kept.0 {
      kept.1 = later.1;
      true
    } else {
      false
    }
  });
  let count = pair_li.len();
  if count > COUNT_MASK as usize {
    return Err(Error::LimitExceeded("jsonb object key count overflow"));
  }
  let header = (KIND_OBJECT << KIND_SHIFT) | (count as u32);
  out.extend_from_slice(&header.to_le_bytes());
  let table_start = out.len();
  let table_len = count
    .checked_mul(8)
    .ok_or(Error::LimitExceeded("jsonb entry table overflow"))?;
  out.resize(
    table_start
      .checked_add(table_len)
      .ok_or(Error::LimitExceeded("jsonb entry table overflow"))?,
    0,
  );
  let payload_start = out.len();

  for (idx, (key, _)) in pair_li.iter().enumerate() {
    out.extend_from_slice(key.as_bytes());
    let cumulative_end = out.len() - payload_start;
    if cumulative_end > OFF_MASK as usize {
      return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
    }
    let entry = (TAG_STRING << TAG_SHIFT) | (cumulative_end as u32);
    let pos = table_start + idx * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  for (idx, (_, val)) in pair_li.iter().enumerate() {
    let tag = write_any_payload(val, out, depth + 1)?;
    let cumulative_end = out.len() - payload_start;
    if cumulative_end > OFF_MASK as usize {
      return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
    }
    let entry = (tag << TAG_SHIFT) | (cumulative_end as u32);
    let pos = table_start + (count + idx) * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  Ok(())
}

fn write_any_payload(value: &Value, out: &mut Vec<u8>, depth: usize) -> Result<u32, Error> {
  match value.get_type() {
    JsonType::Object | JsonType::Array => {
      encode_container(value, out, depth)?;
      Ok(TAG_CONTAINER)
    }
    _ => write_scalar_payload(value, out),
  }
}

fn write_scalar_payload(value: &Value, out: &mut Vec<u8>) -> Result<u32, Error> {
  match value.get_type() {
    JsonType::Null => Ok(TAG_NULL),
    JsonType::Boolean => {
      if value.as_bool() == Some(true) {
        Ok(TAG_TRUE)
      } else {
        Ok(TAG_FALSE)
      }
    }
    JsonType::Number => {
      if let Some(int_val) = value.as_i64() {
        out.extend_from_slice(&int_val.to_le_bytes());
        Ok(TAG_INT64)
      } else {
        let rendered =
          sonic_rs::to_string(value).map_err(|_| Error::Protocol("jsonb number encode failed"))?;
        out.extend_from_slice(rendered.as_bytes());
        Ok(TAG_NUMBER)
      }
    }
    JsonType::String => {
      let text = value
        .as_str()
        .ok_or(Error::Protocol("jsonb string missing"))?;
      out.extend_from_slice(text.as_bytes());
      Ok(TAG_STRING)
    }
    _ => Err(Error::Protocol("expected jsonb scalar")),
  }
}

/// Encodes one SQL datum directly into an indexed binary payload.
///
/// Returns the `JEntry` tag and appends the payload bytes.
pub(crate) fn write_datum_payload(
  datum: super::super::Datum<'_>,
  out: &mut Vec<u8>,
  depth: usize,
) -> Result<u32, Error> {
  use super::super::Datum;
  if depth > MAX_JSON_DEPTH {
    return Err(Error::LimitExceeded("jsonb nesting exceeds 64 levels"));
  }
  match datum {
    Datum::Null => Ok(TAG_NULL),
    Datum::Bool(value) => Ok(if value { TAG_TRUE } else { TAG_FALSE }),
    Datum::Int1(value) => push_i64(i64::from(value), out),
    Datum::Uint1(value) => push_i64(i64::from(value), out),
    Datum::Int2(value) => push_i64(i64::from(value), out),
    Datum::Uint2(value) => push_i64(i64::from(value), out),
    Datum::Int4(value) => push_i64(i64::from(value), out),
    Datum::Uint4(value) => push_i64(i64::from(value), out),
    Datum::Int8(value) => push_i64(value, out),
    Datum::Uint8(value) => push_u64(value, out),
    Datum::Oid(value) => push_u64(u64::from(value), out),
    Datum::Int128(value) => push_i128(value.get(), out),
    Datum::Uint128(value) => push_u128(value.get(), out),
    Datum::Text(value) => {
      out.extend_from_slice(value.as_bytes());
      Ok(TAG_STRING)
    }
    Datum::Bytea(raw) => {
      write_hex_bytea(raw, out);
      Ok(TAG_STRING)
    }
    Datum::Jsonb(raw) => {
      // Validate the borrowed document in place; an owned clone would double
      // the copy cost before the bytes are appended anyway.
      if raw.first().copied() != Some(JSONB_BIN_MAGIC) {
        return Err(Error::InvalidText("invalid jsonb datum"));
      }
      let container = &raw[1..];
      let doc_depth = super::validate::validate_container(container, 0)
        .ok_or(Error::InvalidText("invalid jsonb datum"))?;
      if depth + doc_depth > MAX_JSON_DEPTH {
        return Err(Error::LimitExceeded("jsonb nesting exceeds 64 levels"));
      }
      let header = u32::from_le_bytes(
        container
          .get(..4)
          .and_then(|raw| raw.try_into().ok())
          .ok_or(Error::InvalidText("invalid jsonb datum"))?,
      );
      if header >> KIND_SHIFT != KIND_SCALAR {
        // Arrays and objects embed their container block unchanged.
        out.extend_from_slice(container);
        return Ok(TAG_CONTAINER);
      }
      // A scalar document contributes its single scalar payload directly so
      // the enclosing container stores a scalar element, not a nested wrapper.
      let entry = read_jentry(container, 0).ok_or(Error::InvalidText("invalid jsonb datum"))?;
      let payload_len = (entry & OFF_MASK) as usize;
      let payload = container
        .get(8..8 + payload_len)
        .ok_or(Error::InvalidText("invalid jsonb datum"))?;
      out.extend_from_slice(payload);
      Ok(entry >> TAG_SHIFT)
    }
    Datum::Float4(value) => push_f32(value, out),
    Datum::Float8(value) => push_f64(value, out),
    Datum::Numeric(value) => push_numeric(value, out),
    Datum::Vector(value_li) => {
      if value_li.len() > COUNT_MASK as usize {
        return Err(Error::LimitExceeded("jsonb array element count overflow"));
      }
      let header = (KIND_ARRAY << KIND_SHIFT) | (value_li.len() as u32);
      out.extend_from_slice(&header.to_le_bytes());
      let table_start = out.len();
      let table_len = value_li
        .len()
        .checked_mul(4)
        .ok_or(Error::LimitExceeded("jsonb entry table overflow"))?;
      out.resize(table_start + table_len, 0);
      let payload_start = out.len();
      for (idx, value) in value_li.iter().enumerate() {
        let tag = push_f32(*value, out)?;
        let cumulative_end = out.len() - payload_start;
        if cumulative_end > OFF_MASK as usize {
          return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
        }
        let entry = (tag << TAG_SHIFT) | (cumulative_end as u32);
        let pos = table_start + idx * 4;
        out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
      }
      Ok(TAG_CONTAINER)
    }
    Datum::Array(array) => {
      let ndim = array.ndim();
      let mut dim_li = [0_usize; 6];
      for (idx, slot) in dim_li[..ndim].iter_mut().enumerate() {
        *slot = array
          .dim_len(idx)
          .and_then(|value| usize::try_from(value).ok())
          .unwrap_or(0);
      }
      let mut flat_idx = 0_usize;
      write_array_payload(array, &dim_li[..ndim], &mut flat_idx, out, depth)
    }
    Datum::Uuid(_)
    | Datum::Timestamp(_)
    | Datum::Date(_)
    | Datum::Time(_)
    | Datum::TimeTz(..)
    | Datum::Interval(_)
    | Datum::Inet(_) => {
      super::build::write_scalar_text(datum, &mut ByteSink(out))?;
      Ok(TAG_STRING)
    }
  }
}

/// Encodes one packed array dimension as a nested JSON array container.
fn write_array_payload(
  array: SqlArrayRef<'_>,
  dim_li: &[usize],
  flat_idx: &mut usize,
  out: &mut Vec<u8>,
  depth: usize,
) -> Result<u32, Error> {
  if depth >= MAX_JSON_DEPTH {
    return Err(Error::LimitExceeded("jsonb nesting exceeds 64 levels"));
  }
  if dim_li.is_empty() {
    out.extend_from_slice(&(KIND_ARRAY << KIND_SHIFT).to_le_bytes());
    return Ok(TAG_CONTAINER);
  }
  let count = dim_li[0];
  if count > COUNT_MASK as usize {
    return Err(Error::LimitExceeded("jsonb array element count overflow"));
  }
  let header = (KIND_ARRAY << KIND_SHIFT) | (count as u32);
  out.extend_from_slice(&header.to_le_bytes());
  let table_start = out.len();
  let table_len = count
    .checked_mul(4)
    .ok_or(Error::LimitExceeded("jsonb entry table overflow"))?;
  out.resize(
    table_start
      .checked_add(table_len)
      .ok_or(Error::LimitExceeded("jsonb entry table overflow"))?,
    0,
  );
  let payload_start = out.len();
  for idx in 0..count {
    let tag = if dim_li.len() == 1 {
      let item = array
        .get_owned(*flat_idx)
        .unwrap_or(super::super::OwnedDatum::Null);
      *flat_idx += 1;
      write_datum_payload(item.as_datum(), out, depth + 1)?
    } else {
      write_array_payload(array, &dim_li[1..], flat_idx, out, depth + 1)?
    };
    let cumulative_end = out.len() - payload_start;
    if cumulative_end > OFF_MASK as usize {
      return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
    }
    let entry = (tag << TAG_SHIFT) | (cumulative_end as u32);
    let pos = table_start + idx * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  Ok(TAG_CONTAINER)
}

/// Lightweight `fmt::Write` adapter appending formatted text straight to bytes.
struct ByteSink<'a>(&'a mut Vec<u8>);

impl fmt::Write for ByteSink<'_> {
  #[inline]
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

fn push_i64(value: i64, out: &mut Vec<u8>) -> Result<u32, Error> {
  out.extend_from_slice(&value.to_le_bytes());
  Ok(TAG_INT64)
}

fn push_u64(value: u64, out: &mut Vec<u8>) -> Result<u32, Error> {
  match i64::try_from(value) {
    Ok(value) => push_i64(value, out),
    Err(_) => {
      out.extend_from_slice(ItoaBuffer::new().format(value).as_bytes());
      Ok(TAG_NUMBER)
    }
  }
}

fn push_i128(value: i128, out: &mut Vec<u8>) -> Result<u32, Error> {
  match i64::try_from(value) {
    Ok(value) => push_i64(value, out),
    Err(_) => {
      out.extend_from_slice(ItoaBuffer::new().format(value).as_bytes());
      Ok(TAG_NUMBER)
    }
  }
}

fn push_u128(value: u128, out: &mut Vec<u8>) -> Result<u32, Error> {
  match i64::try_from(value) {
    Ok(value) => push_i64(value, out),
    Err(_) => {
      out.extend_from_slice(ItoaBuffer::new().format(value).as_bytes());
      Ok(TAG_NUMBER)
    }
  }
}

/// Encodes one `float4` at its own precision so `0.1_f32` stays `0.1`.
fn push_f32(value: f32, out: &mut Vec<u8>) -> Result<u32, Error> {
  if value.is_nan() || value.is_infinite() {
    let text = if value.is_nan() {
      "NaN"
    } else if value.is_sign_negative() {
      "-Infinity"
    } else {
      "Infinity"
    };
    out.extend_from_slice(text.as_bytes());
    Ok(TAG_STRING)
  } else {
    out.extend_from_slice(ZmijBuffer::new().format_finite(value).as_bytes());
    Ok(TAG_NUMBER)
  }
}

fn push_f64(value: f64, out: &mut Vec<u8>) -> Result<u32, Error> {
  if value.is_nan() || value.is_infinite() {
    let text = if value.is_nan() {
      "NaN"
    } else if value.is_sign_negative() {
      "-Infinity"
    } else {
      "Infinity"
    };
    out.extend_from_slice(text.as_bytes());
    Ok(TAG_STRING)
  } else {
    out.extend_from_slice(ZmijBuffer::new().format_finite(value).as_bytes());
    Ok(TAG_NUMBER)
  }
}

fn push_numeric(value: &SqlDecimal, out: &mut Vec<u8>) -> Result<u32, Error> {
  match value {
    SqlDecimal::NaN => {
      out.extend_from_slice(b"NaN");
      Ok(TAG_STRING)
    }
    SqlDecimal::Infinity => {
      out.extend_from_slice(b"Infinity");
      Ok(TAG_STRING)
    }
    SqlDecimal::NegInfinity => {
      out.extend_from_slice(b"-Infinity");
      Ok(TAG_STRING)
    }
    _ => {
      value.write_text_bytes(out);
      Ok(TAG_NUMBER)
    }
  }
}
