//! Direct SQL-datum to indexed binary JSONB builders.

use core::{fmt, fmt::Write as _, str::from_utf8};

use hipstr::LocalHipByt;
use itoa::Buffer as ItoaBuffer;
use zmij::Buffer as ZmijBuffer;

use super::{
  JSONB_BIN_MAGIC, JsonbDoc, JsonbRef, KIND_ARRAY, KIND_OBJECT, KIND_SCALAR, KIND_SHIFT, OFF_MASK,
  TAG_SHIFT, cmp_key_bytes, encode::write_datum_payload, escape::write_escaped_json_str,
  validate::MAX_JSON_DEPTH,
};
use crate::{
  array::SqlArrayRef,
  datum::{Datum, MICRO_PER_DAY, OwnedDatum, write_date, write_time, write_time_tz},
  error::Error,
  numeric::SqlDecimal,
};

/// Builds a JSONB array from SQL values.
pub fn jsonb_build_array(value_li: &[Datum<'_>]) -> Result<JsonbDoc, Error> {
  if value_li.len() > super::COUNT_MASK as usize {
    return Err(Error::LimitExceeded("jsonb array element count overflow"));
  }
  let mut out = Vec::with_capacity(16 + value_li.len() * 16);
  out.push(JSONB_BIN_MAGIC);
  let header = (KIND_ARRAY << KIND_SHIFT) | (value_li.len() as u32);
  out.extend_from_slice(&header.to_le_bytes());
  let table_start = out.len();
  out.resize(table_start + value_li.len() * 4, 0);
  let payload_start = out.len();
  for (idx, value) in value_li.iter().enumerate() {
    let tag = write_datum_payload(*value, &mut out, 1)?;
    let cumulative_end = out.len() - payload_start;
    if cumulative_end > OFF_MASK as usize {
      return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
    }
    let entry = (tag << TAG_SHIFT) | (cumulative_end as u32);
    let pos = table_start + idx * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  Ok(JsonbDoc::from_validated(LocalHipByt::from(out)))
}

/// Builds a JSONB object from SQL key/value pairs.
pub fn jsonb_build_object(pair_li: &[(&str, Datum<'_>)]) -> Result<JsonbDoc, Error> {
  let mut sorted_li: Vec<(&str, Datum<'_>)> = pair_li.to_vec();
  sorted_li.sort_by(|a, b| cmp_key_bytes(a.0.as_bytes(), b.0.as_bytes()));
  // Keep the last value when duplicate keys appear, matching PostgreSQL jsonb.
  sorted_li.dedup_by(|later, kept| {
    if later.0 == kept.0 {
      kept.1 = later.1;
      true
    } else {
      false
    }
  });
  if sorted_li.len() > super::COUNT_MASK as usize {
    return Err(Error::LimitExceeded("jsonb object key count overflow"));
  }
  let count = sorted_li.len();
  let mut out = Vec::with_capacity(16 + count * 24);
  out.push(JSONB_BIN_MAGIC);
  let header = (KIND_OBJECT << KIND_SHIFT) | (count as u32);
  out.extend_from_slice(&header.to_le_bytes());
  let table_start = out.len();
  out.resize(table_start + count * 8, 0);
  let payload_start = out.len();
  for (idx, (key, _)) in sorted_li.iter().enumerate() {
    out.extend_from_slice(key.as_bytes());
    let cumulative_end = out.len() - payload_start;
    if cumulative_end > OFF_MASK as usize {
      return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
    }
    let entry = (super::TAG_STRING << TAG_SHIFT) | (cumulative_end as u32);
    let pos = table_start + idx * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  for (idx, (_, value)) in sorted_li.iter().enumerate() {
    let tag = write_datum_payload(*value, &mut out, 1)?;
    let cumulative_end = out.len() - payload_start;
    if cumulative_end > OFF_MASK as usize {
      return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
    }
    let entry = (tag << TAG_SHIFT) | (cumulative_end as u32);
    let pos = table_start + (count + idx) * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  Ok(JsonbDoc::from_validated(LocalHipByt::from(out)))
}

/// Converts one SQL value into a JSONB document.
pub fn jsonb_from_datum(datum: Datum<'_>) -> Result<JsonbDoc, Error> {
  if let Datum::Jsonb(raw) = datum {
    return JsonbDoc::from_raw_bytes(LocalHipByt::from(raw))
      .ok_or(Error::InvalidText("invalid jsonb datum"));
  }
  let mut out = Vec::with_capacity(16);
  out.push(JSONB_BIN_MAGIC);
  // A vector or packed array payload is already a complete container block;
  // every other datum is a scalar that needs a header and one `JEntry`.
  let entry_pos = if matches!(datum, Datum::Vector(_) | Datum::Array(_)) {
    None
  } else {
    out.extend_from_slice(&((KIND_SCALAR << KIND_SHIFT) | 1).to_le_bytes());
    let pos = out.len();
    out.extend_from_slice(&0_u32.to_le_bytes());
    Some(pos)
  };
  let payload_start = out.len();
  let tag = write_datum_payload(datum, &mut out, 0)?;
  if let Some(pos) = entry_pos {
    let payload_len = out.len() - payload_start;
    if payload_len > OFF_MASK as usize {
      return Err(Error::LimitExceeded("jsonb scalar exceeds 512 MiB"));
    }
    let entry = (tag << TAG_SHIFT) | (payload_len as u32);
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  Ok(JsonbDoc::from_validated(LocalHipByt::from(out)))
}

/// Writes one SQL value as JSON text.
pub fn write_datum_json(datum: Datum<'_>, out: &mut String) -> Result<(), Error> {
  match datum {
    Datum::Null => out.push_str("null"),
    Datum::Bool(value) => out.push_str(if value { "true" } else { "false" }),
    Datum::Int1(value) => out.push_str(ItoaBuffer::new().format(value)),
    Datum::Uint1(value) => out.push_str(ItoaBuffer::new().format(value)),
    Datum::Int2(value) => out.push_str(ItoaBuffer::new().format(value)),
    Datum::Uint2(value) => out.push_str(ItoaBuffer::new().format(value)),
    Datum::Int4(value) => out.push_str(ItoaBuffer::new().format(value)),
    Datum::Uint4(value) => out.push_str(ItoaBuffer::new().format(value)),
    Datum::Int8(value) => out.push_str(ItoaBuffer::new().format(value)),
    Datum::Uint8(value) => out.push_str(ItoaBuffer::new().format(value)),
    Datum::Int128(value) => out.push_str(ItoaBuffer::new().format(value.get())),
    Datum::Uint128(value) => out.push_str(ItoaBuffer::new().format(value.get())),
    Datum::Float4(value) => write_f32_json(value, out),
    Datum::Float8(value) => write_float_json(value, out),
    Datum::Text(value) => write_escaped_json_str(value, out),
    Datum::Bytea(raw) => {
      const HEX: &[u8; 16] = b"0123456789abcdef";
      // The JSON string escapes the leading backslash of `\x<hex>`.
      out.push_str("\"\\\\x");
      for &byte in raw {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
      }
      out.push('"');
    }
    Datum::Uuid(_)
    | Datum::Timestamp(_)
    | Datum::Date(_)
    | Datum::Time(_)
    | Datum::TimeTz(..)
    | Datum::Interval(_)
    | Datum::Inet(_) => {
      out.push('"');
      write_scalar_text(datum, out)?;
      out.push('"');
    }
    Datum::Vector(value_li) => {
      out.push('[');
      for (index, value) in value_li.iter().enumerate() {
        if index != 0 {
          out.push(',');
        }
        write_f32_json(*value, out);
      }
      out.push(']');
    }
    Datum::Oid(value) => out.push_str(ItoaBuffer::new().format(value)),
    Datum::Jsonb(raw) => {
      let reader = JsonbRef::from_bytes(raw).ok_or(Error::InvalidText(
        "jsonb datum is not a validated binary document",
      ))?;
      let mut text = Vec::with_capacity(raw.len());
      reader.write_json(&mut text);
      match from_utf8(&text) {
        Ok(text) => out.push_str(text),
        Err(_) => return Err(Error::InvalidText("jsonb text is not valid utf-8")),
      }
    }
    Datum::Numeric(value) => match value {
      SqlDecimal::NaN => out.push_str("\"NaN\""),
      SqlDecimal::Infinity => out.push_str("\"Infinity\""),
      SqlDecimal::NegInfinity => out.push_str("\"-Infinity\""),
      _ => {
        let _ = write!(out, "{value}");
      }
    },
    Datum::Array(array) => write_array_datum_json(&array, out)?,
  }
  Ok(())
}

/// Writes the unquoted text form of a string-like scalar.
pub(crate) fn write_scalar_text(datum: Datum<'_>, out: &mut impl fmt::Write) -> Result<(), Error> {
  match datum {
    Datum::Uuid(value) => {
      let _ = write!(out, "{value}");
    }
    Datum::Timestamp(value) => {
      let _ = write!(out, "{value}");
    }
    Datum::Date(day) => {
      let _ = write_date(out, day);
    }
    Datum::Time(micro) => {
      let _ = write_time(out, normalize_time_micro(micro));
    }
    Datum::TimeTz(micro, offset) => {
      let _ = write_time_tz(out, normalize_time_micro(micro), offset);
    }
    Datum::Interval(value) => {
      let _ = write!(out, "{value}");
    }
    Datum::Inet(value) => {
      let _ = write!(out, "{value}");
    }
    _ => return Err(Error::DatumType),
  }
  Ok(())
}

/// Normalizes a `time` microsecond count while preserving PostgreSQL's legal
/// end-of-day value (`24:00:00`, exactly `MICRO_PER_DAY`).
fn normalize_time_micro(micro: i64) -> i64 {
  if (0..=MICRO_PER_DAY).contains(&micro) {
    micro
  } else {
    micro.rem_euclid(MICRO_PER_DAY)
  }
}

/// Writes one `float4` as JSON, keeping the shortest spelling for its own
/// precision so `0.1_f32` renders as `0.1`.
fn write_f32_json(value: f32, out: &mut String) {
  if value.is_nan() {
    out.push_str("\"NaN\"");
  } else if value.is_infinite() {
    out.push_str(if value.is_sign_negative() {
      "\"-Infinity\""
    } else {
      "\"Infinity\""
    });
  } else {
    out.push_str(ZmijBuffer::new().format_finite(value));
  }
}

fn write_float_json(value: f64, out: &mut String) {
  if value.is_nan() {
    out.push_str("\"NaN\"");
  } else if value.is_infinite() {
    out.push_str(if value.is_sign_negative() {
      "\"-Infinity\""
    } else {
      "\"Infinity\""
    });
  } else {
    out.push_str(ZmijBuffer::new().format_finite(value));
  }
}

/// Writes a packed array as nested JSON arrays that preserve its dimensions.
fn write_array_datum_json(array: &SqlArrayRef<'_>, out: &mut String) -> Result<(), Error> {
  let ndim = array.ndim();
  if ndim == 0 || array.is_empty() {
    out.push_str("[]");
    return Ok(());
  }
  let mut dim_li = [0_usize; 6];
  for (idx, slot) in dim_li[..ndim].iter_mut().enumerate() {
    let dim_len = array
      .dim_len(idx)
      .and_then(|value| usize::try_from(value).ok())
      .unwrap_or(0);
    *slot = dim_len;
  }
  let mut flat_idx = 0_usize;
  write_array_dim_json(array, &dim_li[..ndim], &mut flat_idx, out)
}

fn write_array_dim_json(
  array: &SqlArrayRef<'_>,
  dim_li: &[usize],
  flat_idx: &mut usize,
  out: &mut String,
) -> Result<(), Error> {
  out.push('[');
  let count = dim_li[0];
  if dim_li.len() == 1 {
    for idx in 0..count {
      if idx != 0 {
        out.push(',');
      }
      let value = array.get_owned(*flat_idx).unwrap_or(OwnedDatum::Null);
      write_datum_json(value.as_datum(), out)?;
      *flat_idx += 1;
    }
  } else {
    for idx in 0..count {
      if idx != 0 {
        out.push(',');
      }
      write_array_dim_json(array, &dim_li[1..], flat_idx, out)?;
    }
  }
  out.push(']');
  Ok(())
}

/// Maximum nesting accepted by the datum writer.
const _: () = assert!(MAX_JSON_DEPTH >= 1);
