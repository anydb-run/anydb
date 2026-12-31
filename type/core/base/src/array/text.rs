//! PostgreSQL array literal rendering and shared quoting primitives.

use core::fmt::{self, Write};

use anydb_spi_type::SqlType;
use itoa::Buffer as ItoaBuffer;
use pg_bytea::error::Error as ByteaError;
use zmij::Buffer as ZmijBuffer;

use super::{
  MAX_ARRAY_DIM, SqlArrayRef,
  elem::{is_text_like_elem, write_fixed_elem_text},
};
use crate::{
  datum::{OwnedDatum, write_date, write_mac, write_time, write_time_tz, write_timestamp},
  error::Error,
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

/// Renders `array` as PostgreSQL array literal text into `out`.
pub(super) fn write_pg_text(array: &SqlArrayRef<'_>, out: &mut Vec<u8>) {
  let _ = try_write_pg_text(array, out);
}

/// Renders `array` as PostgreSQL array literal text into `out`, propagating
/// element serialization failures (such as malformed or over-deep `jsonb`).
pub(super) fn try_write_pg_text(array: &SqlArrayRef<'_>, out: &mut Vec<u8>) -> Result<(), Error> {
  let ndim = array.ndim();
  let total = array.len();
  if ndim == 0 || total == 0 {
    out.extend_from_slice(b"{}");
    return Ok(());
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
  let start = out.len();
  if let Err(err) = try_write_dim_text(array, &dim_li[..ndim], &mut flat_idx, out, &mut scratch) {
    out.truncate(start);
    return Err(err);
  }
  Ok(())
}

fn try_write_dim_text(
  array: &SqlArrayRef<'_>,
  dim_li: &[usize],
  flat_idx: &mut usize,
  out: &mut Vec<u8>,
  scratch: &mut Vec<u8>,
) -> Result<(), Error> {
  out.push(b'{');
  let count = dim_li[0];
  if dim_li.len() == 1 {
    for idx in 0..count {
      if idx != 0 {
        out.push(b',');
      }
      try_write_pg_array_elem_with(array, *flat_idx, out, scratch)?;
      *flat_idx += 1;
    }
  } else {
    for idx in 0..count {
      if idx != 0 {
        out.push(b',');
      }
      try_write_dim_text(array, &dim_li[1..], flat_idx, out, scratch)?;
    }
  }
  out.push(b'}');
  Ok(())
}

/// Writes one element, reusing `scratch` for the owned fallback render.
fn try_write_pg_array_elem_with(
  array: &SqlArrayRef<'_>,
  idx: usize,
  out: &mut Vec<u8>,
  scratch: &mut Vec<u8>,
) -> Result<(), Error> {
  if array.is_null(idx) {
    out.extend_from_slice(b"NULL");
    return Ok(());
  }
  let Some(raw) = array.raw_elem_slice(idx) else {
    out.extend_from_slice(b"NULL");
    return Ok(());
  };
  let ty = array.elem_type();
  if is_text_like_elem(ty) {
    write_pg_quoted_raw(raw, out);
    return Ok(());
  }
  if write_fixed_elem_text(ty, raw, out) || write_borrowed_elem_text(ty, raw, out) {
    return Ok(());
  }
  let Some(owned) = array.get_owned(idx) else {
    out.extend_from_slice(b"NULL");
    return Ok(());
  };
  scratch.clear();
  try_write_owned_elem_text(&owned, scratch)?;
  write_pg_quoted_raw(scratch, out);
  Ok(())
}

/// Writes one owned scalar in PostgreSQL text form directly into `out`.
fn try_write_owned_elem_text(datum: &OwnedDatum, out: &mut Vec<u8>) -> Result<(), Error> {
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
    OwnedDatum::Bytea(raw) => pg_bytea::write(raw.as_slice(), out),
    OwnedDatum::Uuid(v) => {
      let _ = write!(VecWriter(out), "{v}");
    }
    OwnedDatum::Hash16(v) => pg_bytea::write(v.as_slice(), out),
    OwnedDatum::Hash32(v) => pg_bytea::write(v.as_slice(), out),
    OwnedDatum::Date(day) => {
      let _ = write_date(&mut VecWriter(out), *day);
    }
    OwnedDatum::Time(micro) => {
      let _ = write_time(&mut VecWriter(out), *micro);
    }
    OwnedDatum::TimeTz(micro, offset) => {
      let _ = write_time_tz(&mut VecWriter(out), *micro, *offset);
    }
    OwnedDatum::Timestamp(stamp) => {
      let _ = write_timestamp(&mut VecWriter(out), stamp.as_microsecond());
    }
    OwnedDatum::Interval(interval) => {
      let _ = write!(VecWriter(out), "{interval}");
    }
    OwnedDatum::Jsonb(value) => value.as_ref().try_write_json(out)?,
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
    OwnedDatum::Array(arr) => try_write_pg_text(&arr.as_ref(), out)?,
    OwnedDatum::MacAddr(value) => {
      let _ = write_mac(&mut VecWriter(out), value);
    }
    OwnedDatum::MacAddr8(value) => {
      let _ = write_mac(&mut VecWriter(out), value);
    }
    OwnedDatum::Bit(value) => {
      let view = value.as_view();
      for idx in 0..view.bit_len() {
        out.push(if view.bit_at(idx) == Some(true) {
          b'1'
        } else {
          b'0'
        });
      }
    }
    OwnedDatum::TsVector(value) => pg_bytea::write(value.as_bytes(), out),
    OwnedDatum::TsQuery(value) => pg_bytea::write(value.as_bytes(), out),
  }
  Ok(())
}

/// Writes a borrowed fixed-width element that does not need `OwnedDatum` boxing.
fn write_borrowed_elem_text(ty: SqlType, raw: &[u8], out: &mut Vec<u8>) -> bool {
  match ty {
    SqlType::Hash16 if raw.len() == 16 => write_pg_quoted_hex(raw, out),
    SqlType::Hash32 if raw.len() == 32 => write_pg_quoted_hex(raw, out),
    SqlType::MacAddr if raw.len() == 6 => {
      let _ = write_mac(&mut VecWriter(out), raw);
    }
    SqlType::MacAddr8 if raw.len() == 8 => {
      let _ = write_mac(&mut VecWriter(out), raw);
    }
    _ => return false,
  }
  true
}

/// Writes `raw` as a double-quoted PostgreSQL `\x<hex>` array element without intermediate boxing.
#[inline]
fn write_pg_quoted_hex(raw: &[u8], out: &mut Vec<u8>) {
  out.extend_from_slice(b"\"\\\\x");
  pg_bytea::write_hex(raw, out);
  out.push(b'"');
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
  pg_bytea::decode_hex(hex.as_bytes()).map_err(|err| match err {
    ByteaError::OddLength => Error::InvalidText("invalid hex bytea array element"),
    _ => Error::InvalidText("invalid hex byte"),
  })
}
