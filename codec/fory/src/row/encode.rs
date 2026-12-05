//! Dynamic row value encoding.

use core::str;

use anydb_base::{Datum, RowSlice};

use crate::{
  decimal,
  error::{Error, Result},
  meta::{MetaWrite, TypeCatalog},
  row::{
    DecodeSpec, Projection,
    coerce::{datum_to_bool, datum_to_f64, datum_to_i128, datum_to_u128},
    decode_shared,
  },
  schema::{ForyType, TypeDef},
  type_id as tid,
  wire::{
    Reader, put_bin, put_str, put_timestamp, put_var_i32, put_var_i64, put_var_u32, put_var_u64,
  },
};

pub(crate) fn encode_body(
  out: &mut Vec<u8>,
  schema: &TypeDef,
  row: &RowSlice<'_>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaWrite>,
) -> Result<()> {
  if row.len() > schema.field_li.len() {
    return Err(Error::Value("row has more values than the schema fields"));
  }
  let mut meta = meta;
  for (index, field) in schema.field_li.iter().enumerate() {
    let datum = row.get(index).unwrap_or(Datum::Null);
    if field.nullable {
      if datum.is_null() {
        out.push(tid::REF_NULL as u8);
        continue;
      }
      out.push(tid::REF_NOT_NULL as u8);
    } else if datum.is_null() {
      return Err(Error::Value("required field is missing"));
    }
    encode_value(out, &field.ty, datum, catalog, meta.as_deref_mut())?;
  }
  Ok(())
}

pub(crate) fn encode_value(
  out: &mut Vec<u8>,
  ty: &ForyType,
  datum: Datum<'_>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaWrite>,
) -> Result<()> {
  match ty.base() {
    ForyType::Bool => out.push(u8::from(datum_to_bool(datum)?)),
    ForyType::I8 => {
      let value = i8::try_from(datum_to_i128(datum)?)
        .map_err(|_| Error::Value("integer is outside the i8 range"))?;
      out.push(value as u8);
    }
    ForyType::U8 => {
      let value = u8::try_from(datum_to_u128(datum)?)
        .map_err(|_| Error::Value("integer is outside the u8 range"))?;
      out.push(value);
    }
    ForyType::I16 => {
      let value = i16::try_from(datum_to_i128(datum)?)
        .map_err(|_| Error::Value("integer is outside the i16 range"))?;
      out.extend_from_slice(&value.to_le_bytes());
    }
    ForyType::U16 => {
      let value = u16::try_from(datum_to_u128(datum)?)
        .map_err(|_| Error::Value("integer is outside the u16 range"))?;
      out.extend_from_slice(&value.to_le_bytes());
    }
    ForyType::I32 => {
      let value = i32::try_from(datum_to_i128(datum)?)
        .map_err(|_| Error::Value("integer is outside the i32 range"))?;
      put_var_i32(out, value);
    }
    ForyType::U32 => {
      let value = u32::try_from(datum_to_u128(datum)?)
        .map_err(|_| Error::Value("integer is outside the u32 range"))?;
      put_var_u32(out, value);
    }
    ForyType::I64 => {
      let value = i64::try_from(datum_to_i128(datum)?)
        .map_err(|_| Error::Value("integer is outside the i64 range"))?;
      put_var_i64(out, value);
    }
    ForyType::U64 => {
      let value = u64::try_from(datum_to_u128(datum)?)
        .map_err(|_| Error::Value("integer is outside the u64 range"))?;
      put_var_u64(out, value);
    }
    ForyType::I128 => out.extend_from_slice(&datum_to_i128(datum)?.to_le_bytes()),
    ForyType::U128 => out.extend_from_slice(&datum_to_u128(datum)?.to_le_bytes()),
    ForyType::F32 => {
      let value = datum_to_f64(datum)?;
      if value.is_finite() && (value < f64::from(f32::MIN) || value > f64::from(f32::MAX)) {
        return Err(Error::Value("float is outside the f32 range"));
      }
      out.extend_from_slice(&(value as f32).to_le_bytes());
    }
    ForyType::F64 => out.extend_from_slice(&datum_to_f64(datum)?.to_le_bytes()),
    ForyType::Text | ForyType::Json => {
      let text = match datum {
        Datum::Text(text) => text,
        Datum::Bytea(raw) => {
          str::from_utf8(raw).map_err(|_| Error::Value("bytes are not valid UTF-8 text"))?
        }
        Datum::Jsonb(raw) => {
          str::from_utf8(raw).map_err(|_| Error::Value("jsonb is not valid UTF-8 text"))?
        }
        _ => return Err(Error::Value("value is not text")),
      };
      put_str(out, text);
    }
    ForyType::Jsonb => match datum {
      Datum::Jsonb(raw) | Datum::Bytea(raw) => put_bin(out, raw)?,
      Datum::Text(text) => put_bin(out, text.as_bytes())?,
      _ => return Err(Error::Value("value is not bytes")),
    },
    ForyType::Bytes => {
      let raw = datum.as_bytea().ok_or(Error::Value("value is not bytes"))?;
      put_bin(out, raw)?;
    }
    ForyType::Uuid => match datum {
      Datum::Uuid(uuid) => put_bin(out, uuid.as_bytes())?,
      Datum::Bytea(raw) if raw.len() == 16 => put_bin(out, raw)?,
      Datum::Bytea(_) => return Err(Error::Value("uuid payload is not sixteen bytes")),
      _ => return Err(Error::Value("value is not a uuid")),
    },
    ForyType::Timestamp => match datum {
      Datum::Timestamp(timestamp) => {
        put_timestamp(out, timestamp.as_second(), timestamp.subsec_nanosecond());
      }
      _ => return Err(Error::Value("value is not a timestamp")),
    },
    ForyType::Decimal => match datum {
      Datum::Numeric(value) => decimal::put_numeric(out, value)?,
      _ => return Err(Error::Value("value is not numeric")),
    },
    ForyType::Enum(_) => {
      let ordinal = match datum {
        Datum::Int1(value) => u32::try_from(value).map_err(|_| Error::Value("enum is negative"))?,
        Datum::Uint1(value) => u32::from(value),
        Datum::Int2(value) => u32::try_from(value).map_err(|_| Error::Value("enum is negative"))?,
        Datum::Uint2(value) => u32::from(value),
        Datum::Int4(value) => u32::try_from(value).map_err(|_| Error::Value("enum is negative"))?,
        Datum::Uint4(value) => value,
        Datum::Int8(value) => u32::try_from(value).map_err(|_| Error::Value("enum is negative"))?,
        Datum::Uint8(value) => {
          u32::try_from(value).map_err(|_| Error::Value("enum is too large"))?
        }
        _ => return Err(Error::Value("value is not an enum ordinal")),
      };
      put_var_u32(out, ordinal);
    }
    ForyType::Struct(type_id) => {
      let raw = datum
        .as_bytea()
        .ok_or(Error::Value("nested struct value is not a raw body"))?;
      let catalog = catalog.ok_or(Error::Schema("nested struct needs a type catalog"))?;
      let type_def = catalog
        .get_type(*type_id)
        .ok_or(Error::Schema("nested struct type is not defined"))?;
      match meta {
        Some(meta) => encode_nested(out, type_def, raw, catalog, meta)?,
        None => {
          validate_raw(raw, ty.base(), Some(catalog))?;
          out.extend_from_slice(raw);
        }
      }
    }
    ForyType::List(_) | ForyType::Map(..) => {
      if meta.is_some() && carries_type_info(ty) {
        // A shared-schema body stores nested struct bodies without the inline
        // TypeDef headers a self-describing stream needs, so a blind copy
        // would produce an unreadable payload.
        return Err(Error::Value(
          "self-describing collections with nested structs are unsupported",
        ));
      }
      let raw = datum
        .as_bytea()
        .ok_or(Error::Value("collection value is not a raw body"))?;
      validate_raw(raw, ty.base(), catalog)?;
      out.extend_from_slice(raw);
    }
    ForyType::Optional(_) => return Err(Error::Value("nested optional value is unsupported")),
    ForyType::Opaque => return Err(Error::Value("value type has no local representation")),
  }
  Ok(())
}

/// Re-encodes one shared-form struct body with inline TypeDef headers.
///
/// A self-describing payload must carry a type header for every nested struct,
/// at every depth, because the reader resolves each level from the stream
/// table. The raw body supplied by the row is shared-form, so it is decoded
/// once with the catalog definition and re-encoded under the stream metadata
/// table, which also assigns stream-global type indices.
fn encode_nested(
  out: &mut Vec<u8>,
  type_def: &TypeDef,
  raw: &[u8],
  catalog: &TypeCatalog,
  meta: &mut MetaWrite,
) -> Result<()> {
  let mut numeric_li = Vec::new();
  let spec = DecodeSpec {
    remote: type_def,
    local: type_def,
    catalog: Some(catalog),
    projection: Projection::All,
    missing: Datum::Null,
  };
  let row = decode_shared(raw, spec, &mut numeric_li)?;
  meta.write_type_info(out, type_def)?;
  encode_body(out, type_def, &row, Some(catalog), Some(meta))
}

/// Whether a value or any collection element inside it carries struct metadata.
fn carries_type_info(ty: &ForyType) -> bool {
  match ty.base() {
    ForyType::Struct(_) => true,
    ForyType::List(elem) => carries_type_info(elem),
    ForyType::Map(key, value) => carries_type_info(key) || carries_type_info(value),
    _ => false,
  }
}

/// Checks that a raw nested body is exactly one well-formed Fory value.
fn validate_raw(raw: &[u8], ty: &ForyType, catalog: Option<&TypeCatalog>) -> Result<()> {
  let wire = ty.field_type(false);
  let mut reader = Reader::new(raw);
  super::skip::skip_value(&mut reader, &wire, Some(ty), catalog, None, 0)?;
  if !reader.is_empty() {
    return Err(Error::Value("raw body has trailing bytes"));
  }
  Ok(())
}
