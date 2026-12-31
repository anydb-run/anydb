//! Binary JSONB encoding and rendering helpers over `anydb_spi_type::OwnedJsonb`.

use core::fmt::Write as _;

use anydb_base::write_mac;
use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::{Datum, JsonbRef, OwnedJsonb};
pub use jsonb_doc::is_json_number;
use jsonb_doc::{JsonbDoc, JsonbError, JsonbRef as CoreRef, JsonbTag};

use crate::{datum::plugin_err, sqlstate::SQLSTATE_DATA_EXCEPTION};

/// Maximum JSONB container nesting depth enforced across parse, encode, validate, and render.
pub const MAX_JSONB_DEPTH: usize = 256;

fn jsonb_err(err: JsonbError) -> PluginErr {
  plugin_err(SQLSTATE_DATA_EXCEPTION, err.to_string())
}

fn to_owned(doc: JsonbDoc) -> OwnedJsonb {
  OwnedJsonb::from(doc.into_bytes().into_vec())
}

struct BuildErr(PluginErr);

impl From<JsonbError> for BuildErr {
  fn from(err: JsonbError) -> Self {
    Self(jsonb_err(err))
  }
}

macro_rules! api {
  ($($lt:lifetime),*) => {
    $(pub fn jsonb_from_vec(raw: Vec<u8>) -> Option<OwnedJsonb> { JsonbDoc::from_vec_with_depth(raw, MAX_JSONB_DEPTH).ok().map(to_owned) }
    pub fn try_jsonb_from_vec(raw: Vec<u8>) -> PluginResult<OwnedJsonb> { JsonbDoc::from_vec_with_depth(raw, MAX_JSONB_DEPTH).map(to_owned).map_err(jsonb_err) }
    pub fn jsonb_from_json_str(raw: &str) -> PluginResult<OwnedJsonb> { JsonbDoc::from_json_str_with_depth(raw, MAX_JSONB_DEPTH).map(to_owned).map_err(jsonb_err) }
    pub fn try_jsonb_to_string(doc: JsonbRef<$lt>) -> PluginResult<String> { jsonb_doc::render_raw_to_string_with_depth(doc.as_bytes(), MAX_JSONB_DEPTH).map_err(jsonb_err) }
    pub fn jsonb_build_object(entry_li: &[(&str, Datum<$lt>)]) -> PluginResult<OwnedJsonb> { let pairs = entry_li.iter().map(|(key, datum)| (*key, *datum)); let doc = jsonb_doc::build_object_with_depth(pairs, MAX_JSONB_DEPTH, |datum, out, depth| write_entry(datum, out, depth).map_err(BuildErr)).map_err(|err| err.0)?; Ok(to_owned(doc)) })*
  };
}
api!('_);

fn put(text: &str, tag: JsonbTag, out: &mut Vec<u8>) -> JsonbTag {
  out.extend_from_slice(text.as_bytes());
  tag
}

fn special(nan: bool, neg: bool) -> &'static str {
  if nan {
    "NaN"
  } else if neg {
    "-Infinity"
  } else {
    "Infinity"
  }
}

fn int_payload(value: i128, out: &mut Vec<u8>) -> JsonbTag {
  match i64::try_from(value) {
    Ok(small) => {
      out.extend_from_slice(&small.to_le_bytes());
      JsonbTag::Int64
    }
    Err(_) => put(&value.to_string(), JsonbTag::Number, out),
  }
}

fn u128_payload(value: u128, out: &mut Vec<u8>) -> JsonbTag {
  match i64::try_from(value) {
    Ok(small) => int_payload(i128::from(small), out),
    Err(_) => put(&value.to_string(), JsonbTag::Number, out),
  }
}

macro_rules! datum_writer {
  ($($lt:lifetime),*) => {
    $(pub fn write_datum_json(datum: Datum<$lt>, out: &mut String) {
      match datum {
        Datum::Null => out.push_str("null"),
        Datum::Bool(val) => out.push_str(if val { "true" } else { "false" }),
        Datum::Int4(val) => { let _ = write!(out, "{val}"); }
        Datum::Int8(val) => { let _ = write!(out, "{val}"); }
        Datum::Text(text) => jsonb_doc::write_escaped_json_str(text, out),
        Datum::MacAddr(bytes) => { let mut text = String::new(); let _ = write_mac(&mut text, &bytes); jsonb_doc::write_escaped_json_str(&text, out) },
        Datum::MacAddr8(bytes) => { let mut text = String::new(); let _ = write_mac(&mut text, &bytes); jsonb_doc::write_escaped_json_str(&text, out) },
        Datum::Bit(bit) => { let mut text = String::new(); let _ = bit.write_text(&mut text); jsonb_doc::write_escaped_json_str(&text, out) },
        Datum::TsVector(view) => jsonb_doc::write_escaped_json_str(&pg_bytea::encode(view.as_bytes()), out),
        Datum::TsQuery(view) => jsonb_doc::write_escaped_json_str(&pg_bytea::encode(view.as_bytes()), out),
        other => jsonb_doc::write_escaped_json_str(&format!("{other:?}"), out),
      }
    })*
  };
}
datum_writer!('_);

macro_rules! entry_writer {
  ($($lt:lifetime),*) => {
    $(fn write_entry(datum: Datum<$lt>, out: &mut Vec<u8>, depth: usize) -> PluginResult<JsonbTag> {
      Ok(match datum {
        Datum::Null => JsonbTag::Null,
        Datum::Bool(val) => if val { JsonbTag::True } else { JsonbTag::False },
        Datum::Int1(val) => int_payload(i128::from(val), out),
        Datum::Uint1(val) => int_payload(i128::from(val), out),
        Datum::Int2(val) => int_payload(i128::from(val), out),
        Datum::Uint2(val) => int_payload(i128::from(val), out),
        Datum::Int4(val) => int_payload(i128::from(val), out),
        Datum::Uint4(val) | Datum::Oid(val) => int_payload(i128::from(val), out),
        Datum::Int8(val) => int_payload(i128::from(val), out),
        Datum::Uint8(val) => int_payload(i128::from(val), out),
        Datum::Int128(val) => int_payload(val.get(), out),
        Datum::Uint128(val) => u128_payload(val.get(), out),
        Datum::Float4(val) if val.is_finite() => put(&val.to_string(), JsonbTag::Number, out),
        Datum::Float4(val) => put(special(val.is_nan(), val.is_sign_negative()), JsonbTag::String, out),
        Datum::Float8(val) if val.is_finite() => put(&val.to_string(), JsonbTag::Number, out),
        Datum::Float8(val) => put(special(val.is_nan(), val.is_sign_negative()), JsonbTag::String, out),
        Datum::Text(text) => put(text, JsonbTag::String, out),
        Datum::MacAddr(bytes) => { let mut text = String::new(); let _ = write_mac(&mut text, &bytes); put(&text, JsonbTag::String, out) },
        Datum::MacAddr8(bytes) => { let mut text = String::new(); let _ = write_mac(&mut text, &bytes); put(&text, JsonbTag::String, out) },
        Datum::Bit(bit) => { let mut text = String::new(); let _ = bit.write_text(&mut text); put(&text, JsonbTag::String, out) },
        Datum::TsVector(view) => put(&pg_bytea::encode(view.as_bytes()), JsonbTag::String, out),
        Datum::TsQuery(view) => put(&pg_bytea::encode(view.as_bytes()), JsonbTag::String, out),
        Datum::Jsonb(view) => {
          let inner = CoreRef::try_from_bytes_with_depth(view.as_bytes(), MAX_JSONB_DEPTH).map_err(jsonb_err)?;
          jsonb_doc::write_embedded_jsonb_with_depth(inner, out, depth, MAX_JSONB_DEPTH).map_err(jsonb_err)?
        }
        other => return Err(plugin_err(SQLSTATE_DATA_EXCEPTION, format!("unsupported jsonb object value: {other:?}"))),
      })
    })*
  };
}
entry_writer!('_);
