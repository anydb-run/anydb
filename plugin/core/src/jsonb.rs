//! Binary JSONB encoding and rendering helpers over `anydb_spi_type::OwnedJsonb`.
//!
//! Layout matches the core `JsonbDoc` binary container format:
//! - Leading magic byte: `0x01`
//! - Container header (`u32_le`): top 2 bits = kind (`1` Array, `2` Object, `3` Scalar), low 30 bits = count
//! - `JEntry` table (`u32_le` per entry): top 3 bits = tag (`Null=0`, `False=1`, `True=2`,
//!   `Int64=3`, `Number=4`, `String=5`, `Container=6`), low 29 bits = cumulative payload end offset.
//! - Payload bytes: object keys sorted by `(key.len(), key.as_bytes())`, followed by values.

use core::{cmp::Ordering, fmt::Write, mem, str::from_utf8};

use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::{Datum, JsonbRef, OwnedJsonb};

use crate::{datum::plugin_err, sqlstate::SQLSTATE_DATA_EXCEPTION};

/// Maximum JSONB container nesting depth enforced across parse, encode, validate, and render.
pub const MAX_JSONB_DEPTH: usize = 256;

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

fn jsonb_err(msg: &str) -> PluginErr {
  plugin_err(SQLSTATE_DATA_EXCEPTION, msg)
}

/// Validates raw binary JSONB container bytes and returns [`OwnedJsonb`] when structurally valid.
#[must_use]
pub fn jsonb_from_vec(raw: Vec<u8>) -> Option<OwnedJsonb> {
  if raw.first().copied() != Some(JSONB_BIN_MAGIC) {
    return None;
  }
  validate_container(&raw[1..], 0).ok()?;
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
  let mut pairs: Vec<(&str, JsonVal)> = entry_li
    .iter()
    .map(|(k, d)| {
      let val = match *d {
        Datum::Null => JsonVal::Null,
        Datum::Bool(b) => JsonVal::Bool(b),
        Datum::Int8(i) => JsonVal::Int64(i),
        Datum::Int4(i) => JsonVal::Int64(i64::from(i)),
        Datum::Text(s) => JsonVal::String(s.to_owned()),
        other => JsonVal::String(format!("{other:?}")),
      };
      (*k, val)
    })
    .collect();
  sort_dedup_object_pairs(&mut pairs);
  let mut keys = Vec::with_capacity(pairs.len());
  let mut vals = Vec::with_capacity(pairs.len());
  for (k, v) in &pairs {
    keys.push(*k);
    vals.push(v);
  }
  let mut out = vec![JSONB_BIN_MAGIC];
  write_container_entries(KIND_OBJECT, &keys, &vals, &mut out, 0)?;
  Ok(OwnedJsonb::from(out))
}

/// Parses a UTF-8 JSON document string into an indexed binary [`OwnedJsonb`] document.
pub fn jsonb_from_json_str(raw: &str) -> PluginResult<OwnedJsonb> {
  let bytes = raw.trim().as_bytes();
  let mut pos = 0_usize;
  let val = parse_json_val(bytes, &mut pos, 0)?;
  skip_ws(bytes, &mut pos);
  if pos != bytes.len() {
    return Err(jsonb_err("trailing characters after JSON document"));
  }
  let mut out = vec![JSONB_BIN_MAGIC];
  encode_json_val(&val, &mut out, 0)?;
  Ok(OwnedJsonb::from(out))
}

/// Formats a validated binary [`JsonbRef`] back into canonical JSON text, propagating corruption errors.
pub fn try_jsonb_to_string(doc: JsonbRef<'_>) -> PluginResult<String> {
  let raw = doc.as_bytes();
  if raw.first().copied() != Some(JSONB_BIN_MAGIC) {
    return Err(jsonb_err("invalid JSONB magic byte"));
  }
  let mut out = String::new();
  render_container(&raw[1..], &mut out, 0)?;
  Ok(out)
}

/// Formats a binary [`JsonbRef`] back into canonical JSON text (returning empty string on malformed input).
#[must_use]
pub fn jsonb_to_string(doc: JsonbRef<'_>) -> String {
  try_jsonb_to_string(doc).unwrap_or_default()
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

fn sort_dedup_object_pairs<T>(pairs: &mut Vec<(&str, T)>) {
  pairs.sort_by(|left, right| {
    left
      .0
      .len()
      .cmp(&right.0.len())
      .then_with(|| left.0.as_bytes().cmp(right.0.as_bytes()))
  });
  // `sort_by` is stable so the later duplicate overwrites the earlier kept slot.
  pairs.dedup_by(|later, kept| {
    if later.0 == kept.0 {
      mem::swap(&mut kept.1, &mut later.1);
      true
    } else {
      false
    }
  });
}

fn checked_count_and_offset(count: usize, kind: u32) -> PluginResult<(u32, usize)> {
  if count > COUNT_MASK as usize {
    return Err(jsonb_err(
      "JSONB container entry count exceeds 30-bit limit",
    ));
  }
  let count_u32 = u32::try_from(count).map_err(|_| jsonb_err("JSONB count overflow"))?;
  let jentry_cnt = if kind == KIND_OBJECT {
    count
      .checked_mul(2)
      .ok_or_else(|| jsonb_err("JSONB object entry table size overflow"))?
  } else {
    count
  };
  let table_bytes = jentry_cnt
    .checked_mul(4)
    .ok_or_else(|| jsonb_err("JSONB entry table byte overflow"))?;
  Ok(((kind << KIND_SHIFT) | count_u32, table_bytes))
}

fn pack_jentry(tag: u32, payload_end: usize) -> PluginResult<u32> {
  if payload_end > OFF_MASK as usize {
    return Err(jsonb_err(
      "JSONB container payload exceeds 29-bit offset limit",
    ));
  }
  let off_u32 = u32::try_from(payload_end).map_err(|_| jsonb_err("JSONB offset overflow"))?;
  Ok((tag << TAG_SHIFT) | off_u32)
}

fn write_container_entries(
  kind: u32,
  key_li: &[&str],
  val_li: &[&JsonVal],
  out: &mut Vec<u8>,
  depth: usize,
) -> PluginResult<()> {
  if depth >= MAX_JSONB_DEPTH {
    return Err(jsonb_err("JSONB maximum nesting depth exceeded"));
  }
  let count = val_li.len();
  let (header, table_bytes) = checked_count_and_offset(count, kind)?;
  out.extend_from_slice(&header.to_le_bytes());
  let table_start = out.len();
  let table_end = table_start
    .checked_add(table_bytes)
    .ok_or_else(|| jsonb_err("JSONB buffer size overflow"))?;
  out.resize(table_end, 0);
  let payload_start = out.len();

  if kind == KIND_OBJECT {
    for (idx, key) in key_li.iter().enumerate() {
      out.extend_from_slice(key.as_bytes());
      let entry = pack_jentry(TAG_STRING, out.len() - payload_start)?;
      let pos = table_start + idx * 4;
      out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
    }
  }

  let val_depth = if kind == KIND_SCALAR {
    depth
  } else {
    depth + 1
  };
  let val_slot_base = if kind == KIND_OBJECT { count } else { 0 };
  for (idx, val) in val_li.iter().enumerate() {
    let tag = write_val_payload(val, out, val_depth)?;
    let entry = pack_jentry(tag, out.len() - payload_start)?;
    let pos = table_start + (val_slot_base + idx) * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  Ok(())
}

fn encode_json_val(val: &JsonVal, out: &mut Vec<u8>, depth: usize) -> PluginResult<()> {
  if depth >= MAX_JSONB_DEPTH && matches!(val, JsonVal::Array(_) | JsonVal::Object(_)) {
    return Err(jsonb_err("JSONB maximum nesting depth exceeded"));
  }
  if depth > MAX_JSONB_DEPTH {
    return Err(jsonb_err("JSONB maximum nesting depth exceeded"));
  }
  match val {
    JsonVal::Array(items) => {
      let vals: Vec<&JsonVal> = items.iter().collect();
      write_container_entries(KIND_ARRAY, &[], &vals, out, depth)
    }
    JsonVal::Object(pairs) => {
      let mut sorted: Vec<(&str, &JsonVal)> = pairs.iter().map(|(k, v)| (k.as_str(), v)).collect();
      sort_dedup_object_pairs(&mut sorted);
      let mut keys = Vec::with_capacity(sorted.len());
      let mut vals = Vec::with_capacity(sorted.len());
      for (k, v) in sorted {
        keys.push(k);
        vals.push(v);
      }
      write_container_entries(KIND_OBJECT, &keys, &vals, out, depth)
    }
    scalar => write_container_entries(KIND_SCALAR, &[], &[scalar], out, depth),
  }
}

fn write_val_payload(val: &JsonVal, out: &mut Vec<u8>, depth: usize) -> PluginResult<u32> {
  if depth > MAX_JSONB_DEPTH {
    return Err(jsonb_err("JSONB maximum nesting depth exceeded"));
  }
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
      encode_json_val(val, out, depth)?;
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

fn cmp_key_bytes(left: &[u8], right: &[u8]) -> Ordering {
  left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

fn container_table_bounds(raw: &[u8], depth: usize) -> PluginResult<(u32, usize, usize, usize)> {
  let hdr = read_u32(raw, 0)?;
  let kind = hdr >> KIND_SHIFT;
  let count = (hdr & COUNT_MASK) as usize;
  let jentry_cnt = match kind {
    KIND_ARRAY => count,
    KIND_OBJECT => count
      .checked_mul(2)
      .ok_or_else(|| jsonb_err("JSONB object count overflow"))?,
    KIND_SCALAR if depth == 0 && count == 1 => 1,
    _ => return Err(jsonb_err("invalid JSONB container header")),
  };
  let table_bytes = jentry_cnt
    .checked_mul(4)
    .ok_or_else(|| jsonb_err("JSONB entry table overflow"))?;
  let payload_base = 4_usize
    .checked_add(table_bytes)
    .ok_or_else(|| jsonb_err("JSONB payload offset overflow"))?;
  if raw.len() < payload_base {
    return Err(jsonb_err("truncated JSONB entry table"));
  }
  Ok((kind, count, jentry_cnt, payload_base))
}

fn validate_container(raw: &[u8], depth: usize) -> PluginResult<()> {
  if depth >= MAX_JSONB_DEPTH {
    return Err(jsonb_err("JSONB maximum nesting depth exceeded"));
  }
  let (kind, count, jentry_cnt, payload_base) = container_table_bounds(raw, depth)?;
  if jentry_cnt == 0 {
    return if raw.len() == 4 {
      Ok(())
    } else {
      Err(jsonb_err("trailing bytes after empty JSONB container"))
    };
  }
  let payload = &raw[payload_base..];
  let mut prev_end = 0_usize;
  let mut prev_key: Option<&[u8]> = None;
  for idx in 0..jentry_cnt {
    let entry = read_u32(raw, 4 + idx * 4)?;
    let tag = entry >> TAG_SHIFT;
    let end = (entry & OFF_MASK) as usize;
    if kind == KIND_OBJECT && idx < count && tag != TAG_STRING {
      return Err(jsonb_err("JSONB object key entry must be string"));
    }
    if kind == KIND_SCALAR && tag == TAG_CONTAINER {
      return Err(jsonb_err("JSONB scalar wrapper cannot contain container"));
    }
    if end < prev_end {
      return Err(jsonb_err("non-monotonic JSONB entry offset"));
    }
    let data = payload
      .get(prev_end..end)
      .ok_or_else(|| jsonb_err("JSONB entry offset out of bounds"))?;
    match tag {
      TAG_NULL | TAG_FALSE | TAG_TRUE => {
        if !data.is_empty() {
          return Err(jsonb_err("JSONB boolean/null must have empty payload"));
        }
      }
      TAG_INT64 => {
        if data.len() != 8 {
          return Err(jsonb_err("JSONB int64 must be 8 bytes"));
        }
      }
      TAG_NUMBER => {
        let s = from_utf8(data).map_err(|_| jsonb_err("invalid UTF-8 in JSONB number"))?;
        if s.parse::<f64>().is_err() {
          return Err(jsonb_err("invalid JSONB number payload"));
        }
      }
      TAG_STRING => {
        let text = from_utf8(data).map_err(|_| jsonb_err("invalid UTF-8 in JSONB string"))?;
        if kind == KIND_OBJECT && idx < count {
          let key = text.as_bytes();
          if let Some(prev) = prev_key
            && cmp_key_bytes(prev, key) != Ordering::Less
          {
            return Err(jsonb_err("unsorted or duplicate JSONB object keys"));
          }
          prev_key = Some(key);
        }
      }
      TAG_CONTAINER => validate_container(data, depth + 1)?,
      _ => return Err(jsonb_err("unknown JSONB entry tag")),
    }
    prev_end = end;
  }
  if payload_base.checked_add(prev_end) != Some(raw.len()) {
    return Err(jsonb_err("JSONB container length mismatch"));
  }
  Ok(())
}

fn slice_payload(payload: &[u8], start: usize, end: usize) -> PluginResult<&[u8]> {
  if end < start {
    return Err(jsonb_err("non-monotonic JSONB entry offset"));
  }
  payload
    .get(start..end)
    .ok_or_else(|| jsonb_err("JSONB entry offset out of bounds"))
}

fn render_container(raw: &[u8], out: &mut String, depth: usize) -> PluginResult<()> {
  if depth >= MAX_JSONB_DEPTH {
    return Err(jsonb_err("JSONB maximum nesting depth exceeded"));
  }
  let (kind, count, jentry_cnt, payload_base) = container_table_bounds(raw, depth)?;
  if jentry_cnt == 0 {
    if raw.len() != 4 {
      return Err(jsonb_err("trailing bytes after empty JSONB container"));
    }
    out.push_str(if kind == KIND_ARRAY { "[]" } else { "{}" });
    return Ok(());
  }
  let payload = &raw[payload_base..];
  match kind {
    KIND_SCALAR => {
      let entry = read_u32(raw, 4)?;
      let tag = entry >> TAG_SHIFT;
      if tag == TAG_CONTAINER {
        return Err(jsonb_err("JSONB scalar wrapper cannot contain container"));
      }
      let end = (entry & OFF_MASK) as usize;
      let slice = slice_payload(payload, 0, end)?;
      if payload_base.checked_add(end) != Some(raw.len()) {
        return Err(jsonb_err("JSONB scalar length mismatch"));
      }
      render_entry(tag, slice, out, depth)
    }
    KIND_ARRAY => {
      out.push('[');
      let mut prev = 0_usize;
      for idx in 0..count {
        if idx > 0 {
          out.push(',');
        }
        let entry = read_u32(raw, 4 + idx * 4)?;
        let tag = entry >> TAG_SHIFT;
        let end = (entry & OFF_MASK) as usize;
        let slice = slice_payload(payload, prev, end)?;
        render_entry(tag, slice, out, depth + 1)?;
        prev = end;
      }
      if payload_base.checked_add(prev) != Some(raw.len()) {
        return Err(jsonb_err("JSONB array length mismatch"));
      }
      out.push(']');
      Ok(())
    }
    KIND_OBJECT => {
      out.push('{');
      let last_key_entry = read_u32(raw, 4 + (count - 1) * 4)?;
      if (last_key_entry >> TAG_SHIFT) != TAG_STRING {
        return Err(jsonb_err("JSONB object key entry must be string"));
      }
      let key_zone_end = (last_key_entry & OFF_MASK) as usize;
      let mut key_prev = 0_usize;
      let mut val_prev = key_zone_end;
      for idx in 0..count {
        if idx > 0 {
          out.push(',');
        }
        let key_entry = read_u32(raw, 4 + idx * 4)?;
        if (key_entry >> TAG_SHIFT) != TAG_STRING {
          return Err(jsonb_err("JSONB object key entry must be string"));
        }
        let key_end = (key_entry & OFF_MASK) as usize;
        if key_end > key_zone_end {
          return Err(jsonb_err("JSONB object key offset exceeds key zone"));
        }
        let key_bytes = slice_payload(payload, key_prev, key_end)?;
        let key = from_utf8(key_bytes).map_err(|_| jsonb_err("invalid UTF-8 in JSONB key"))?;
        write_json_escaped(key, out);
        out.push(':');
        key_prev = key_end;

        let val_entry = read_u32(raw, 4 + (count + idx) * 4)?;
        let tag = val_entry >> TAG_SHIFT;
        let val_end = (val_entry & OFF_MASK) as usize;
        let val_bytes = slice_payload(payload, val_prev, val_end)?;
        render_entry(tag, val_bytes, out, depth + 1)?;
        val_prev = val_end;
      }
      if payload_base.checked_add(val_prev) != Some(raw.len()) {
        return Err(jsonb_err("JSONB object length mismatch"));
      }
      out.push('}');
      Ok(())
    }
    _ => Err(jsonb_err("invalid JSONB container kind")),
  }
}

fn render_entry(tag: u32, payload: &[u8], out: &mut String, depth: usize) -> PluginResult<()> {
  match tag {
    TAG_NULL => {
      if !payload.is_empty() {
        return Err(jsonb_err("JSONB null must have empty payload"));
      }
      out.push_str("null");
    }
    TAG_FALSE => {
      if !payload.is_empty() {
        return Err(jsonb_err("JSONB false must have empty payload"));
      }
      out.push_str("false");
    }
    TAG_TRUE => {
      if !payload.is_empty() {
        return Err(jsonb_err("JSONB true must have empty payload"));
      }
      out.push_str("true");
    }
    TAG_INT64 => {
      let bytes: [u8; 8] = payload
        .try_into()
        .map_err(|_| jsonb_err("JSONB int64 must be 8 bytes"))?;
      let _ = write!(out, "{}", i64::from_le_bytes(bytes));
    }
    TAG_NUMBER => {
      let s = from_utf8(payload).map_err(|_| jsonb_err("invalid UTF-8 in JSONB number"))?;
      out.push_str(s);
    }
    TAG_STRING => {
      let s = from_utf8(payload).map_err(|_| jsonb_err("invalid UTF-8 in JSONB string"))?;
      write_json_escaped(s, out);
    }
    TAG_CONTAINER => render_container(payload, out, depth)?,
    _ => return Err(jsonb_err("unknown JSONB entry tag")),
  }
  Ok(())
}

fn read_u32(raw: &[u8], off: usize) -> PluginResult<u32> {
  let end = off
    .checked_add(4)
    .ok_or_else(|| jsonb_err("JSONB read offset overflow"))?;
  let bytes = raw
    .get(off..end)
    .ok_or_else(|| jsonb_err("truncated JSONB u32"))?;
  Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn skip_ws(bytes: &[u8], pos: &mut usize) {
  while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
    *pos += 1;
  }
}

fn parse_json_val(bytes: &[u8], pos: &mut usize, depth: usize) -> PluginResult<JsonVal> {
  if depth > MAX_JSONB_DEPTH {
    return Err(jsonb_err("JSONB maximum nesting depth exceeded"));
  }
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
    Some(b'{') => parse_json_obj(bytes, pos, depth),
    Some(b'[') => parse_json_arr(bytes, pos, depth),
    Some(b'-' | b'0'..=b'9') => parse_json_num(bytes, pos),
    _ => Err(jsonb_err("invalid JSON token")),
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
        .ok_or_else(|| jsonb_err("unterminated JSON escape"))?;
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
          let hex_end = pos
            .checked_add(4)
            .ok_or_else(|| jsonb_err("invalid JSON unicode escape"))?;
          let hex = bytes
            .get(*pos..hex_end)
            .and_then(|s| from_utf8(s).ok())
            .and_then(|s| u32::from_str_radix(s, 16).ok())
            .and_then(char::from_u32)
            .ok_or_else(|| jsonb_err("invalid JSON unicode escape"))?;
          *pos = hex_end;
          out.push(hex);
        }
        _ => return Err(jsonb_err("invalid JSON escape")),
      }
    } else {
      let start = *pos - 1;
      while *pos < bytes.len() && bytes[*pos] != b'"' && bytes[*pos] != b'\\' {
        *pos += 1;
      }
      let chunk =
        from_utf8(&bytes[start..*pos]).map_err(|_| jsonb_err("invalid UTF-8 in JSON string"))?;
      out.push_str(chunk);
    }
  }
  Err(jsonb_err("unterminated JSON string"))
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
  let raw = from_utf8(&bytes[start..*pos]).map_err(|_| jsonb_err("invalid JSON number"))?;
  if !raw.contains(['.', 'e', 'E'])
    && let Ok(i) = raw.parse::<i64>()
  {
    return Ok(JsonVal::Int64(i));
  }
  raw
    .parse::<f64>()
    .map_err(|_| jsonb_err("invalid JSON number"))?;
  Ok(JsonVal::Number(raw.to_owned()))
}

fn parse_json_arr(bytes: &[u8], pos: &mut usize, depth: usize) -> PluginResult<JsonVal> {
  if depth >= MAX_JSONB_DEPTH {
    return Err(jsonb_err("JSONB maximum nesting depth exceeded"));
  }
  *pos += 1;
  let mut items = Vec::new();
  skip_ws(bytes, pos);
  if bytes.get(*pos) == Some(&b']') {
    *pos += 1;
    return Ok(JsonVal::Array(items));
  }
  loop {
    items.push(parse_json_val(bytes, pos, depth + 1)?);
    skip_ws(bytes, pos);
    match bytes.get(*pos) {
      Some(b',') => *pos += 1,
      Some(b']') => {
        *pos += 1;
        return Ok(JsonVal::Array(items));
      }
      _ => return Err(jsonb_err("invalid JSON array")),
    }
  }
}

fn parse_json_obj(bytes: &[u8], pos: &mut usize, depth: usize) -> PluginResult<JsonVal> {
  if depth >= MAX_JSONB_DEPTH {
    return Err(jsonb_err("JSONB maximum nesting depth exceeded"));
  }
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
      return Err(jsonb_err("expected JSON object key"));
    }
    let key = parse_json_str(bytes, pos)?;
    skip_ws(bytes, pos);
    if bytes.get(*pos) != Some(&b':') {
      return Err(jsonb_err("expected ':' in JSON object"));
    }
    *pos += 1;
    let val = parse_json_val(bytes, pos, depth + 1)?;
    pairs.push((key, val));
    skip_ws(bytes, pos);
    match bytes.get(*pos) {
      Some(b',') => *pos += 1,
      Some(b'}') => {
        *pos += 1;
        return Ok(JsonVal::Object(pairs));
      }
      _ => return Err(jsonb_err("invalid JSON object")),
    }
  }
}
