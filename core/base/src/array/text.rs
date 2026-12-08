//! PostgreSQL array literal rendering and shared quoting primitives.

use core::fmt::{self, Write};

use itoa::Buffer as ItoaBuffer;
use jiff::{
  Error as JiffError, Timestamp,
  fmt::{Write as JiffWrite, strtime::BrokenDownTime},
};
use zmij::Buffer as ZmijBuffer;

use super::{
  MAX_ARRAY_DIM, SqlArrayRef,
  elem::{is_text_like_elem, write_fixed_elem_text},
};
use crate::{
  datum::{OwnedDatum, write_date, write_hex_bytea, write_time, write_time_tz},
  error::Error,
  json::JsonbRef,
};

/// Adapts a byte buffer to [`fmt::Write`] without intermediate strings.
struct VecWriter<'a>(&'a mut Vec<u8>);

impl fmt::Write for VecWriter<'_> {
  #[inline]
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

impl JiffWrite for VecWriter<'_> {
  #[inline]
  fn write_str(&mut self, text: &str) -> Result<(), JiffError> {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

/// Renders `array` as PostgreSQL array literal text into `out`.
pub(super) fn write_pg_text(array: &SqlArrayRef<'_>, out: &mut Vec<u8>) {
  let ndim = array.ndim();
  let total = array.len();
  if ndim == 0 || total == 0 {
    out.extend_from_slice(b"{}");
    return;
  }
  let mut dim_li = [0_usize; MAX_ARRAY_DIM];
  for (idx, slot) in dim_li[..ndim].iter_mut().enumerate() {
    let dim_val = array.dim_len(idx).unwrap_or(0);
    *slot = usize::try_from(dim_val).unwrap_or(0);
  }
  let mut flat_idx = 0_usize;
  // One scratch buffer renders every element that needs the owned fallback,
  // instead of allocating per element.
  let mut scratch = Vec::new();
  write_dim_text(array, &dim_li[..ndim], &mut flat_idx, out, &mut scratch);
}

fn write_dim_text(
  array: &SqlArrayRef<'_>,
  dim_li: &[usize],
  flat_idx: &mut usize,
  out: &mut Vec<u8>,
  scratch: &mut Vec<u8>,
) {
  out.push(b'{');
  let count = dim_li[0];
  if dim_li.len() == 1 {
    for idx in 0..count {
      if idx != 0 {
        out.push(b',');
      }
      write_pg_array_elem_with(array, *flat_idx, out, scratch);
      *flat_idx += 1;
    }
  } else {
    for idx in 0..count {
      if idx != 0 {
        out.push(b',');
      }
      write_dim_text(array, &dim_li[1..], flat_idx, out, scratch);
    }
  }
  out.push(b'}');
}

/// Writes one element, reusing `scratch` for the owned fallback render.
fn write_pg_array_elem_with(
  array: &SqlArrayRef<'_>,
  idx: usize,
  out: &mut Vec<u8>,
  scratch: &mut Vec<u8>,
) {
  if array.is_null(idx) {
    out.extend_from_slice(b"NULL");
    return;
  }
  let Some(raw) = array.raw_elem_slice(idx) else {
    out.extend_from_slice(b"NULL");
    return;
  };
  let ty = array.elem_type();
  if is_text_like_elem(ty) {
    write_pg_quoted_raw(raw, out);
    return;
  }
  if write_fixed_elem_text(ty, raw, out) {
    return;
  }
  let Some(owned) = array.get_owned(idx) else {
    out.extend_from_slice(b"NULL");
    return;
  };
  scratch.clear();
  write_owned_elem_text(&owned, scratch);
  write_pg_quoted_raw(scratch, out);
}

/// Writes one owned scalar in PostgreSQL text form directly into `out`.
fn write_owned_elem_text(datum: &OwnedDatum, out: &mut Vec<u8>) {
  match datum {
    OwnedDatum::Null => out.extend_from_slice(b"NULL"),
    OwnedDatum::Bool(v) => out.push(if *v { b't' } else { b'f' }),
    OwnedDatum::Int1(v) => push_int(out, *v),
    OwnedDatum::Uint1(v) => push_int(out, *v),
    OwnedDatum::Int2(v) => push_int(out, *v),
    OwnedDatum::Uint2(v) => push_int(out, *v),
    OwnedDatum::Int4(v) => push_int(out, *v),
    OwnedDatum::Uint4(v) => push_int(out, *v),
    OwnedDatum::Int8(v) => push_int(out, *v),
    OwnedDatum::Uint8(v) => push_int(out, *v),
    OwnedDatum::Int128(v) => push_int(out, v.get()),
    OwnedDatum::Uint128(v) => push_int(out, v.get()),
    OwnedDatum::Oid(v) => push_int(out, *v),
    OwnedDatum::Float4(v) => write_f32_text(*v, out),
    OwnedDatum::Float8(v) => write_float_text(*v, out),
    OwnedDatum::Text(v) => out.extend_from_slice(v.as_bytes()),
    OwnedDatum::Bytea(raw) => write_hex_bytea(raw.as_slice(), out),
    OwnedDatum::Uuid(v) => {
      let _ = write!(VecWriter(out), "{v}");
    }
    OwnedDatum::Date(day) => {
      let _ = write_date(&mut VecWriter(out), *day);
    }
    OwnedDatum::Time(micro) => {
      let _ = write_time(&mut VecWriter(out), *micro);
    }
    OwnedDatum::TimeTz(micro, offset) => {
      let _ = write_time_tz(&mut VecWriter(out), *micro, *offset);
    }
    OwnedDatum::Timestamp(stamp) => write_timestamp(*stamp, out),
    OwnedDatum::Interval(interval) => {
      let _ = write!(VecWriter(out), "{interval}");
    }
    OwnedDatum::Jsonb(raw) => {
      if let Some(reader) = JsonbRef::from_bytes(raw.as_slice()) {
        reader.write_json(out);
      } else {
        out.extend_from_slice(raw.as_slice());
      }
    }
    OwnedDatum::Inet(net) => {
      let _ = write!(VecWriter(out), "{net}");
    }
    OwnedDatum::Numeric(num) => num.write_text_bytes(out),
    OwnedDatum::Vector(vec) => {
      out.push(b'[');
      for (idx, val) in vec.iter().enumerate() {
        if idx != 0 {
          out.push(b',');
        }
        // Keep std shortest-form float spelling (`1` not `1.0`) for vector
        // elements embedded in array literals.
        let _ = write!(VecWriter(out), "{val}");
      }
      out.push(b']');
    }
    OwnedDatum::Array(arr) => write_pg_text(&arr.as_ref(), out),
  }
}

#[inline]
fn push_int<T: itoa::Integer>(out: &mut Vec<u8>, value: T) {
  let mut buffer = ItoaBuffer::new();
  out.extend_from_slice(buffer.format(value).as_bytes());
}

/// Writes one `float4` with PostgreSQL's special-value spelling.
///
/// The value is formatted at its own precision so `0.1_f32` renders as `0.1`
/// instead of the widened `f64` expansion.
pub(crate) fn write_f32_text(value: f32, out: &mut Vec<u8>) {
  if value.is_nan() {
    out.extend_from_slice(b"NaN");
  } else if value.is_infinite() {
    out.extend_from_slice(if value.is_sign_negative() {
      b"-Infinity"
    } else {
      b"Infinity"
    });
  } else {
    let mut buffer = ZmijBuffer::new();
    out.extend_from_slice(buffer.format_finite(value).as_bytes());
  }
}

/// Writes one float with PostgreSQL's special-value spelling.
pub(crate) fn write_float_text(value: f64, out: &mut Vec<u8>) {
  if value.is_nan() {
    out.extend_from_slice(b"NaN");
  } else if value.is_infinite() {
    out.extend_from_slice(if value.is_sign_negative() {
      b"-Infinity"
    } else {
      b"Infinity"
    });
  } else {
    let mut buffer = ZmijBuffer::new();
    out.extend_from_slice(buffer.format_finite(value).as_bytes());
  }
}

fn write_timestamp(stamp: Timestamp, out: &mut Vec<u8>) {
  let start = out.len();
  if BrokenDownTime::from(stamp)
    .format("%Y-%m-%d %H:%M:%S%.6f", &mut VecWriter(out))
    .is_err()
  {
    out.truncate(start);
    return;
  }
  let Some(dot) = out[start..].iter().position(|&byte| byte == b'.') else {
    return;
  };
  let dot = start + dot;
  while out.len() > dot + 1 && out.ends_with(b"0") {
    out.pop();
  }
  if out.len() == dot + 1 {
    out.truncate(dot);
  }
}

/// Writes a raw element with PostgreSQL quoting and escaping.
fn write_pg_quoted_raw(elem: &[u8], out: &mut Vec<u8>) {
  let needs_quote = elem.is_empty()
    || elem.eq_ignore_ascii_case(b"NULL")
    || elem.iter().any(|&byte| {
      byte == b'{'
        || byte == b'}'
        || byte == b','
        || byte == b'"'
        || byte == b'\\'
        || byte.is_ascii_whitespace()
    });
  if !needs_quote {
    out.extend_from_slice(elem);
    return;
  }
  out.push(b'"');
  for &byte in elem {
    if byte == b'"' || byte == b'\\' {
      out.push(b'\\');
    }
    out.push(byte);
  }
  out.push(b'"');
}

pub(super) fn parse_hex_bytea(raw: &str) -> Result<Vec<u8>, Error> {
  let Some(hex) = raw.strip_prefix("\\x").or_else(|| raw.strip_prefix("\\X")) else {
    return Ok(raw.as_bytes().to_vec());
  };
  if !hex.len().is_multiple_of(2) {
    return Err(Error::InvalidText("invalid hex bytea array element"));
  }
  let mut out = Vec::with_capacity(hex.len() / 2);
  for chunk in hex.as_bytes().as_chunks::<2>().0 {
    let hi = hex_nibble(chunk[0]).ok_or(Error::InvalidText("invalid hex byte"))?;
    let lo = hex_nibble(chunk[1]).ok_or(Error::InvalidText("invalid hex byte"))?;
    out.push((hi << 4) | lo);
  }
  Ok(out)
}

#[inline]
const fn hex_nibble(ch: u8) -> Option<u8> {
  match ch {
    b'0'..=b'9' => Some(ch - b'0'),
    b'a'..=b'f' => Some(ch - b'a' + 10),
    b'A'..=b'F' => Some(ch - b'A' + 10),
    _ => None,
  }
}
