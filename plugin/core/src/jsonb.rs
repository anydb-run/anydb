//! Binary JSONB encoding and rendering helpers over `anydb_spi_type::OwnedJsonb`.
//!
//! Layout matches the core `JsonbDoc` binary container format:
//! - Leading magic byte: `0x01`
//! - Container header (`u32_le`): top 2 bits = kind (`1` Array, `2` Object, `3` Scalar), low 30 bits = count
//! - `JEntry` table (`u32_le` per entry): top 3 bits = tag (`Null=0`, `False=1`, `True=2`,
//!   `Int64=3`, `Number=4`, `String=5`, `Container=6`), low 29 bits = cumulative payload end offset.
//! - Payload bytes: object keys sorted by `(key.len(), key.as_bytes())`, followed by values.

use core::{fmt::Write, str::from_utf8};

use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{Datum, JsonbRef, OwnedJsonb};

use crate::{datum::plugin_err, sqlstate::SQLSTATE_DATA_EXCEPTION};

const JSONB_BIN_MAGIC: u8 = 0x01;
const KIND_SHIFT: u32 = 30;
const COUNT_MASK: u32 = (1 << 30) - 1;
const KIND_ARRAY: u32 = 1;
const KIND_OBJECT: u32 = 2;
const KIND_SCALAR: u32 = 3;

const TAG_SHIFT: u32 = 29;
const OFF_MASK: u32 = (1 << 29) - 1;
const TAG_NULL: u32 = 0;
const TAG_FALSE: u32 = 1;
const TAG_TRUE: u32 = 2;
const TAG_INT64: u32 = 3;
const TAG_NUMBER: u32 = 4;
const TAG_STRING: u32 = 5;
const TAG_CONTAINER: u32 = 6;

/// Validates raw binary JSONB container bytes and returns [`OwnedJsonb`] when well-formed.
#[must_use]
pub fn jsonb_from_vec(raw: Vec<u8>) -> Option<OwnedJsonb> {
  if raw.first().copied() != Some(JSONB_BIN_MAGIC) || raw.len() < 5 {
    return None;
  }
  let hdr = u32::from_le_bytes([raw[1], raw[2], raw[3], raw[4]]);
  let kind = hdr >> KIND_SHIFT;
  if !matches!(kind, KIND_ARRAY | KIND_OBJECT | KIND_SCALAR) {
    return None;
  }
  Some(OwnedJsonb::from(raw))
}

/// Writes a canonical JSON-escaped string literal (`"..."`) to `out`.
pub fn write_datum_json(datum: Datum<'_>, out: &mut String) {
  match datum {
    Datum::Null => out.push_str("null"),
    Datum::Bool(val) => out.push_str(if val { "true" } else { "false" }),
    Datum::Int4(val) => {
      let _ = write!(out, "{val}");
    }
    Datum::Int8(val) => {
      let _ = write!(out, "{val}");
    }
    Datum::Text(text) => write_json_escaped(text, out),
    other => write_json_escaped(&format!("{other:?}"), out),
  }
}

/// Encodes `(key, Datum)` entries into an indexed binary [`OwnedJsonb`] object.
pub fn jsonb_build_object(entry_li: &[(&str, Datum<'_>)]) -> PluginResult<OwnedJsonb> {
  let mut sorted: Vec<(&str, Datum<'_>)> = entry_li.to_vec();
  sorted.sort_by(|left, right| {
    left
      .0
      .len()
      .cmp(&right.0.len())
      .then_with(|| left.0.as_bytes().cmp(right.0.as_bytes()))
  });
  sorted.dedup_by(|later, kept| {
    if later.0 == kept.0 {
      kept.1 = later.1;
      true
    } else {
      false
    }
  });
  encode_object_pairs(
    &sorted
      .into_iter()
      .map(|(k, d)| match d {
        Datum::Null => (k, JsonVal::Null),
        Datum::Bool(b) => (k, JsonVal::Bool(b)),
        Datum::Int8(i) => (k, JsonVal::Int64(i)),
        Datum::Int4(i) => (k, JsonVal::Int64(i64::from(i))),
        Datum::Text(s) => (k, JsonVal::String(s.to_owned())),
        other => (k, JsonVal::String(format!("{other:?}"))),
      })
      .collect::<Vec<_>>(),
  )
}

/// Parses a UTF-8 JSON object string into an indexed binary [`OwnedJsonb`] document.
pub fn jsonb_from_json_str(raw: &str) -> PluginResult<OwnedJsonb> {
  let bytes = raw.trim().as_bytes();
  let mut pos = 0_usize;
  let val = parse_json_val(bytes, &mut pos)?;
  skip_ws(bytes, &mut pos);
  if pos != bytes.len() {
    return Err(plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      "trailing characters after JSON document",
    ));
  }
  let mut out = vec![JSONB_BIN_MAGIC];
  encode_json_val(&val, &mut out)?;
  Ok(OwnedJsonb::from(out))
}

/// Formats a binary [`JsonbRef`] back into canonical JSON text.
#[must_use]
pub fn jsonb_to_string(doc: JsonbRef<'_>) -> String {
  let mut out = String::new();
  let raw = doc.as_bytes();
  if raw.first().copied() == Some(JSONB_BIN_MAGIC) {
    let _ = render_container(&raw[1..], &mut out);
  }
  out
}

enum JsonVal {
  Null,
  Bool(bool),
  Int64(i64),
  Number(String),
  String(String),
  Array(Vec<JsonVal>),
  Object(Vec<(String, JsonVal)>),
}

fn encode_object_pairs(pair_li: &[(&str, JsonVal)]) -> PluginResult<OwnedJsonb> {
  let mut out = vec![JSONB_BIN_MAGIC];
  write_object_container(pair_li, &mut out)?;
  Ok(OwnedJsonb::from(out))
}

fn write_object_container(pair_li: &[(&str, JsonVal)], out: &mut Vec<u8>) -> PluginResult<()> {
  let count = pair_li.len();
  let header = (KIND_OBJECT << KIND_SHIFT) | (count as u32);
  out.extend_from_slice(&header.to_le_bytes());
  let table_start = out.len();
  out.resize(table_start + count * 8, 0);
  let payload_start = out.len();
  for (idx, (key, _)) in pair_li.iter().enumerate() {
    out.extend_from_slice(key.as_bytes());
    let end = out.len() - payload_start;
    let entry = (TAG_STRING << TAG_SHIFT) | (end as u32);
    let pos = table_start + idx * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  for (idx, (_, val)) in pair_li.iter().enumerate() {
    let tag = write_val_payload(val, out)?;
    let end = out.len() - payload_start;
    let entry = (tag << TAG_SHIFT) | (end as u32);
    let pos = table_start + (count + idx) * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  Ok(())
}

fn encode_json_val(val: &JsonVal, out: &mut Vec<u8>) -> PluginResult<()> {
  match val {
    JsonVal::Array(items) => {
      let count = items.len();
      let header = (KIND_ARRAY << KIND_SHIFT) | (count as u32);
      out.extend_from_slice(&header.to_le_bytes());
      let table_start = out.len();
      out.resize(table_start + count * 4, 0);
      let payload_start = out.len();
      for (idx, item) in items.iter().enumerate() {
        let tag = write_val_payload(item, out)?;
        let end = out.len() - payload_start;
        let entry = (tag << TAG_SHIFT) | (end as u32);
        let pos = table_start + idx * 4;
        out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
      }
      Ok(())
    }
    JsonVal::Object(pairs) => {
      let mut sorted: Vec<(&str, &JsonVal)> = pairs.iter().map(|(k, v)| (k.as_str(), v)).collect();
      sorted.sort_by(|left, right| {
        left
          .0
          .len()
          .cmp(&right.0.len())
          .then_with(|| left.0.as_bytes().cmp(right.0.as_bytes()))
      });
      sorted.dedup_by(|later, kept| {
        if later.0 == kept.0 {
          kept.1 = later.1;
          true
        } else {
          false
        }
      });
      let count = sorted.len();
      let header = (KIND_OBJECT << KIND_SHIFT) | (count as u32);
      out.extend_from_slice(&header.to_le_bytes());
      let table_start = out.len();
      out.resize(table_start + count * 8, 0);
      let payload_start = out.len();
      for (idx, (key, _)) in sorted.iter().enumerate() {
        out.extend_from_slice(key.as_bytes());
        let end = out.len() - payload_start;
        let entry = (TAG_STRING << TAG_SHIFT) | (end as u32);
        let pos = table_start + idx * 4;
        out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
      }
      for (idx, (_, value)) in sorted.iter().enumerate() {
        let tag = write_val_payload(value, out)?;
        let end = out.len() - payload_start;
        let entry = (tag << TAG_SHIFT) | (end as u32);
        let pos = table_start + (count + idx) * 4;
        out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
      }
      Ok(())
    }
    scalar => {
      let header = (KIND_SCALAR << KIND_SHIFT) | 1;
      out.extend_from_slice(&header.to_le_bytes());
      let entry_pos = out.len();
      out.extend_from_slice(&0_u32.to_le_bytes());
      let payload_start = out.len();
      let tag = write_val_payload(scalar, out)?;
      let end = out.len() - payload_start;
      let entry = (tag << TAG_SHIFT) | (end as u32);
      out[entry_pos..entry_pos + 4].copy_from_slice(&entry.to_le_bytes());
      Ok(())
    }
  }
}

fn write_val_payload(val: &JsonVal, out: &mut Vec<u8>) -> PluginResult<u32> {
  match val {
    JsonVal::Null => Ok(TAG_NULL),
    JsonVal::Bool(false) => Ok(TAG_FALSE),
    JsonVal::Bool(true) => Ok(TAG_TRUE),
    JsonVal::Int64(v) => {
      out.extend_from_slice(&v.to_le_bytes());
      Ok(TAG_INT64)
    }
    JsonVal::Number(s) => {
      out.extend_from_slice(s.as_bytes());
      Ok(TAG_NUMBER)
    }
    JsonVal::String(s) => {
      out.extend_from_slice(s.as_bytes());
      Ok(TAG_STRING)
    }
    JsonVal::Array(_) | JsonVal::Object(_) => {
      encode_json_val(val, out)?;
      Ok(TAG_CONTAINER)
    }
  }
}

fn write_json_escaped(text: &str, out: &mut String) {
  out.push('"');
  for ch in text.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\x08' => out.push_str("\\b"),
      '\x0c' => out.push_str("\\f"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      c if (c as u32) < 0x20 => {
        let _ = write!(out, "\\u{:04x}", c as u32);
      }
      c => out.push(c),
    }
  }
  out.push('"');
}

fn render_container(raw: &[u8], out: &mut String) -> Option<()> {
  if raw.len() < 4 {
    return None;
  }
  let hdr = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
  let kind = hdr >> KIND_SHIFT;
  let count = (hdr & COUNT_MASK) as usize;
  match kind {
    KIND_SCALAR => {
      let entry = read_u32(raw, 4)?;
      let tag = entry >> TAG_SHIFT;
      let end = (entry & OFF_MASK) as usize;
      render_entry(tag, raw.get(8..8 + end)?, out)
    }
    KIND_ARRAY => {
      let payload_base = 4 + count * 4;
      out.push('[');
      let mut prev = 0_usize;
      for idx in 0..count {
        if idx > 0 {
          out.push(',');
        }
        let entry = read_u32(raw, 4 + idx * 4)?;
        let tag = entry >> TAG_SHIFT;
        let end = (entry & OFF_MASK) as usize;
        render_entry(tag, raw.get(payload_base + prev..payload_base + end)?, out)?;
        prev = end;
      }
      out.push(']');
      Some(())
    }
    KIND_OBJECT => {
      let payload_base = 4 + count * 8;
      out.push('{');
      let mut prev = 0_usize;
      let mut val_prev;
      for idx in 0..count {
        let key_entry = read_u32(raw, 4 + idx * 4)?;
        let key_end = (key_entry & OFF_MASK) as usize;
        prev = key_end;
        let _ = idx;
      }
      val_prev = prev;
      prev = 0;
      for idx in 0..count {
        if idx > 0 {
          out.push(',');
        }
        let key_entry = read_u32(raw, 4 + idx * 4)?;
        let key_end = (key_entry & OFF_MASK) as usize;
        let key = from_utf8(raw.get(payload_base + prev..payload_base + key_end)?).ok()?;
        write_json_escaped(key, out);
        out.push(':');
        prev = key_end;
        let val_entry = read_u32(raw, 4 + (count + idx) * 4)?;
        let tag = val_entry >> TAG_SHIFT;
        let val_end = (val_entry & OFF_MASK) as usize;
        render_entry(
          tag,
          raw.get(payload_base + val_prev..payload_base + val_end)?,
          out,
        )?;
        val_prev = val_end;
      }
      out.push('}');
      Some(())
    }
    _ => None,
  }
}

fn render_entry(tag: u32, payload: &[u8], out: &mut String) -> Option<()> {
  match tag {
    TAG_NULL => out.push_str("null"),
    TAG_FALSE => out.push_str("false"),
    TAG_TRUE => out.push_str("true"),
    TAG_INT64 => {
      let bytes: [u8; 8] = payload.try_into().ok()?;
      let _ = write!(out, "{}", i64::from_le_bytes(bytes));
    }
    TAG_NUMBER => {
      out.push_str(from_utf8(payload).ok()?);
    }
    TAG_STRING => {
      write_json_escaped(from_utf8(payload).ok()?, out);
    }
    TAG_CONTAINER => {
      render_container(payload, out)?;
    }
    _ => return None,
  }
  Some(())
}

fn read_u32(raw: &[u8], off: usize) -> Option<u32> {
  let bytes = raw.get(off..off + 4)?;
  Some(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn skip_ws(bytes: &[u8], pos: &mut usize) {
  while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
    *pos += 1;
  }
}

fn parse_json_val(bytes: &[u8], pos: &mut usize) -> PluginResult<JsonVal> {
  skip_ws(bytes, pos);
  match bytes.get(*pos) {
    Some(b'n') if bytes[*pos..].starts_with(b"null") => {
      *pos += 4;
      Ok(JsonVal::Null)
    }
    Some(b't') if bytes[*pos..].starts_with(b"true") => {
      *pos += 4;
      Ok(JsonVal::Bool(true))
    }
    Some(b'f') if bytes[*pos..].starts_with(b"false") => {
      *pos += 5;
      Ok(JsonVal::Bool(false))
    }
    Some(b'"') => Ok(JsonVal::String(parse_json_str(bytes, pos)?)),
    Some(b'{') => parse_json_obj(bytes, pos),
    Some(b'[') => parse_json_arr(bytes, pos),
    Some(b'-' | b'0'..=b'9') => parse_json_num(bytes, pos),
    _ => Err(plugin_err(SQLSTATE_DATA_EXCEPTION, "invalid JSON token")),
  }
}

fn parse_json_str(bytes: &[u8], pos: &mut usize) -> PluginResult<String> {
  *pos += 1;
  let mut out = String::new();
  while *pos < bytes.len() {
    let b = bytes[*pos];
    *pos += 1;
    if b == b'"' {
      return Ok(out);
    }
    if b == b'\\' {
      let esc = *bytes
        .get(*pos)
        .ok_or_else(|| plugin_err(SQLSTATE_DATA_EXCEPTION, "unterminated JSON escape"))?;
      *pos += 1;
      match esc {
        b'"' => out.push('"'),
        b'\\' => out.push('\\'),
        b'/' => out.push('/'),
        b'b' => out.push('\x08'),
        b'f' => out.push('\x0c'),
        b'n' => out.push('\n'),
        b'r' => out.push('\r'),
        b't' => out.push('\t'),
        b'u' => {
          let hex = bytes
            .get(*pos..*pos + 4)
            .and_then(|s| from_utf8(s).ok())
            .and_then(|s| u32::from_str_radix(s, 16).ok())
            .and_then(char::from_u32)
            .ok_or_else(|| plugin_err(SQLSTATE_DATA_EXCEPTION, "invalid JSON unicode escape"))?;
          *pos += 4;
          out.push(hex);
        }
        _ => return Err(plugin_err(SQLSTATE_DATA_EXCEPTION, "invalid JSON escape")),
      }
    } else {
      let start = *pos - 1;
      while *pos < bytes.len() && bytes[*pos] != b'"' && bytes[*pos] != b'\\' {
        *pos += 1;
      }
      let chunk = from_utf8(&bytes[start..*pos])
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "invalid UTF-8 in JSON string"))?;
      out.push_str(chunk);
    }
  }
  Err(plugin_err(
    SQLSTATE_DATA_EXCEPTION,
    "unterminated JSON string",
  ))
}

fn parse_json_num(bytes: &[u8], pos: &mut usize) -> PluginResult<JsonVal> {
  let start = *pos;
  if bytes.get(*pos) == Some(&b'-') {
    *pos += 1;
  }
  while *pos < bytes.len() && matches!(bytes[*pos], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
  {
    *pos += 1;
  }
  let raw = from_utf8(&bytes[start..*pos])
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "invalid JSON number"))?;
  if !raw.contains(['.', 'e', 'E'])
    && let Ok(i) = raw.parse::<i64>()
  {
    return Ok(JsonVal::Int64(i));
  }
  raw
    .parse::<f64>()
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "invalid JSON number"))?;
  Ok(JsonVal::Number(raw.to_owned()))
}

fn parse_json_arr(bytes: &[u8], pos: &mut usize) -> PluginResult<JsonVal> {
  *pos += 1;
  let mut items = Vec::new();
  skip_ws(bytes, pos);
  if bytes.get(*pos) == Some(&b']') {
    *pos += 1;
    return Ok(JsonVal::Array(items));
  }
  loop {
    items.push(parse_json_val(bytes, pos)?);
    skip_ws(bytes, pos);
    match bytes.get(*pos) {
      Some(b',') => *pos += 1,
      Some(b']') => {
        *pos += 1;
        return Ok(JsonVal::Array(items));
      }
      _ => return Err(plugin_err(SQLSTATE_DATA_EXCEPTION, "invalid JSON array")),
    }
  }
}

fn parse_json_obj(bytes: &[u8], pos: &mut usize) -> PluginResult<JsonVal> {
  *pos += 1;
  let mut pairs = Vec::new();
  skip_ws(bytes, pos);
  if bytes.get(*pos) == Some(&b'}') {
    *pos += 1;
    return Ok(JsonVal::Object(pairs));
  }
  loop {
    skip_ws(bytes, pos);
    if bytes.get(*pos) != Some(&b'"') {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        "expected JSON object key",
      ));
    }
    let key = parse_json_str(bytes, pos)?;
    skip_ws(bytes, pos);
    if bytes.get(*pos) != Some(&b':') {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        "expected ':' in JSON object",
      ));
    }
    *pos += 1;
    let val = parse_json_val(bytes, pos)?;
    pairs.push((key, val));
    skip_ws(bytes, pos);
    match bytes.get(*pos) {
      Some(b',') => *pos += 1,
      Some(b'}') => {
        *pos += 1;
        return Ok(JsonVal::Object(pairs));
      }
      _ => return Err(plugin_err(SQLSTATE_DATA_EXCEPTION, "invalid JSON object")),
    }
  }
}
