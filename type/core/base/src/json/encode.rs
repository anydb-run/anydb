//! SQL-datum to indexed binary JSONB payload encoding.

use core::fmt;

use itoa::Buffer as ItoaBuffer;
use jsonb_doc::{JsonbTag, write_array_with, write_embedded_jsonb};
use zmij::Buffer as ZmijBuffer;

use super::build::write_scalar_text;
use crate::{
  array::SqlArrayRef,
  datum::{Datum, OwnedDatum},
  error::Error,
  numeric::SqlDecimal,
};

/// Encodes one SQL datum directly into an indexed binary payload.
///
/// Returns the `JEntry` tag and appends the payload bytes.
pub(crate) fn write_datum_payload(
  datum: Datum<'_>,
  out: &mut Vec<u8>,
  depth: usize,
) -> Result<JsonbTag, Error> {
  match datum {
    Datum::Null => Ok(JsonbTag::Null),
    Datum::Bool(value) => Ok(if value {
      JsonbTag::True
    } else {
      JsonbTag::False
    }),
    Datum::Int1(value) => Ok(push_i64(i64::from(value), out)),
    Datum::Uint1(value) => Ok(push_i64(i64::from(value), out)),
    Datum::Int2(value) => Ok(push_i64(i64::from(value), out)),
    Datum::Uint2(value) => Ok(push_i64(i64::from(value), out)),
    Datum::Int4(value) => Ok(push_i64(i64::from(value), out)),
    Datum::Uint4(value) => Ok(push_i64(i64::from(value), out)),
    Datum::Int8(value) => Ok(push_i64(value, out)),
    Datum::Uint8(value) => Ok(push_u64(value, out)),
    Datum::Oid(value) => Ok(push_u64(u64::from(value), out)),
    Datum::Int128(value) => Ok(push_i128(value.get(), out)),
    Datum::Uint128(value) => Ok(push_u128(value.get(), out)),
    Datum::Text(value) => Ok(push_str(value.as_bytes(), out)),
    Datum::Bytea(raw) => {
      pg_bytea::write(raw, out);
      Ok(JsonbTag::String)
    }
    Datum::Jsonb(view) => write_embedded_jsonb(view.0, out, depth).map_err(Error::from),
    Datum::Float4(value) => Ok(push_f32(value, out)),
    Datum::Float8(value) => Ok(push_f64(value, out)),
    Datum::Numeric(value) => Ok(push_numeric(value, out)),
    Datum::Vector(value_li) => {
      write_array_with(value_li.len(), out, depth, |idx, buf, child_depth| {
        let value = value_li.get(idx).copied().unwrap_or(0.0);
        write_datum_payload(Datum::Float4(value), buf, child_depth)
      })?;
      Ok(JsonbTag::Container)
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
    | Datum::Hash16(_)
    | Datum::Hash32(_)
    | Datum::Timestamp(_)
    | Datum::Date(_)
    | Datum::Time(_)
    | Datum::TimeTz(..)
    | Datum::Interval(_)
    | Datum::Inet(_)
    | Datum::MacAddr(_)
    | Datum::MacAddr8(_)
    | Datum::Bit(_) => {
      write_scalar_text(datum, &mut ByteSink(out))?;
      Ok(JsonbTag::String)
    }
    Datum::TsVector(view) => {
      pg_bytea::write(view.as_bytes(), out);
      Ok(JsonbTag::String)
    }
    Datum::TsQuery(view) => {
      pg_bytea::write(view.as_bytes(), out);
      Ok(JsonbTag::String)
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
) -> Result<JsonbTag, Error> {
  let Some((&count, rest)) = dim_li.split_first() else {
    write_array_with::<_, Error>(0, out, depth, |_, _, _| Ok(JsonbTag::Null))?;
    return Ok(JsonbTag::Container);
  };
  write_array_with(count, out, depth, |_idx, buf, child_depth| {
    if rest.is_empty() {
      let item = array.get_owned(*flat_idx).unwrap_or(OwnedDatum::Null);
      *flat_idx += 1;
      write_datum_payload(item.as_datum(), buf, child_depth)
    } else {
      write_array_payload(array, rest, flat_idx, buf, child_depth)
    }
  })?;
  Ok(JsonbTag::Container)
}

/// Lightweight `fmt::Write` adapter appending formatted text straight to bytes.
struct ByteSink<'a>(&'a mut Vec<u8>);

impl fmt::Write for ByteSink<'_> {
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

fn push_i64(value: i64, out: &mut Vec<u8>) -> JsonbTag {
  out.extend_from_slice(&value.to_le_bytes());
  JsonbTag::Int64
}

fn push_str(bytes: &[u8], out: &mut Vec<u8>) -> JsonbTag {
  out.extend_from_slice(bytes);
  JsonbTag::String
}

macro_rules! push_wide {
  ($($name:ident: $ty:ty),*) => {
    $(fn $name(value: $ty, out: &mut Vec<u8>) -> JsonbTag {
      match i64::try_from(value) {
        Ok(small) => push_i64(small, out),
        Err(_) => { out.extend_from_slice(ItoaBuffer::new().format(value).as_bytes()); JsonbTag::Number }
      }
    })*
  };
}
push_wide!(push_u64: u64, push_i128: i128, push_u128: u128);

macro_rules! push_float {
  ($($name:ident: $ty:ty),*) => {
    $(fn $name(value: $ty, out: &mut Vec<u8>) -> JsonbTag {
      if value.is_finite() {
        out.extend_from_slice(ZmijBuffer::new().format_finite(value).as_bytes());
        JsonbTag::Number
      } else {
        let text = if value.is_nan() {
          "NaN"
        } else if value.is_sign_negative() {
          "-Infinity"
        } else {
          "Infinity"
        };
        out.extend_from_slice(text.as_bytes());
        JsonbTag::String
      }
    })*
  };
}
push_float!(push_f32: f32, push_f64: f64);

fn push_numeric(value: &SqlDecimal, out: &mut Vec<u8>) -> JsonbTag {
  match value {
    SqlDecimal::NaN => push_str(b"NaN", out),
    SqlDecimal::Infinity => push_str(b"Infinity", out),
    SqlDecimal::NegInfinity => push_str(b"-Infinity", out),
    _ => {
      value.write_text_bytes(out);
      JsonbTag::Number
    }
  }
}
