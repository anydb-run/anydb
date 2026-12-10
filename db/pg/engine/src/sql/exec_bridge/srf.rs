//! Set-returning function evaluation.

use core::str::from_utf8;

use anydb_pg_proto::DecodeBuf;

use super::*;

/// One ordered `(key, literal)` member of a JSON object.
type JsonMember = (String, String);

pub(super) const SERIES_LIMIT: usize = 1_000_000;

pub(crate) fn generate_series(arg_li: &[OwnedDatum]) -> Result<Vec<OwnedDatum>, ExecError> {
  let start = arg_li.first().map_or(0, datum_i64);
  let stop = arg_li.get(1).map_or(0, datum_i64);
  let step = arg_li.get(2).map_or(1, datum_i64);
  if step == 0 {
    return Err(ExecError::Invalid("step size cannot equal zero"));
  }
  let mut out = Vec::new();
  let mut value = start;
  while ((step > 0 && value <= stop) || (step < 0 && value >= stop)) && out.len() < SERIES_LIMIT {
    out.push(OwnedDatum::Int8(value));
    value = value.saturating_add(step);
  }
  Ok(out)
}

pub(super) fn datum_i64(value: &OwnedDatum) -> i64 {
  match value {
    OwnedDatum::Int1(value) => i64::from(*value),
    OwnedDatum::Int2(value) => i64::from(*value),
    OwnedDatum::Int4(value) => i64::from(*value),
    OwnedDatum::Int8(value) => *value,
    OwnedDatum::Uint1(value) => i64::from(*value),
    OwnedDatum::Uint2(value) => i64::from(*value),
    OwnedDatum::Uint4(value) => i64::from(*value),
    OwnedDatum::Uint8(value) => i64::try_from(*value).unwrap_or(i64::MAX),
    _ => 0,
  }
}

pub(crate) fn datum_element_li(value: &OwnedDatum) -> Vec<OwnedDatum> {
  if let OwnedDatum::Array(arr) = value {
    let aref = arr.as_ref();
    return (0..aref.len())
      .map(|idx| aref.get_owned(idx).unwrap_or(OwnedDatum::Null))
      .collect();
  }
  let OwnedDatum::Text(text) = value else {
    return if value.is_null() {
      Vec::new()
    } else {
      vec![value.clone()]
    };
  };
  let raw = text.as_str();
  let Some(inner) = raw
    .strip_prefix('{')
    .and_then(|tail| tail.strip_suffix('}'))
  else {
    return vec![value.clone()];
  };
  super::util::split_top_level(inner, ',')
    .into_iter()
    .map(|part| {
      let trimmed = part.trim();
      if trimmed.eq_ignore_ascii_case("null") {
        OwnedDatum::Null
      } else {
        OwnedDatum::Text(LocalHipStr::from(super::util::unquote(trimmed)))
      }
    })
    .collect()
}

pub(super) fn jsonb_doc(value: Option<OwnedDatum>) -> Result<Option<JsonbDoc>, ExecError> {
  match value {
    None | Some(OwnedDatum::Null) => Ok(None),
    Some(OwnedDatum::Jsonb(raw)) => {
      if JsonbRef::from_bytes(raw.as_slice()).is_some() {
        return JsonbDoc::from_raw_bytes(raw)
          .map(Some)
          .ok_or(ExecError::Invalid("corrupt jsonb value"));
      }
      JsonbDoc::from_json_bytes(raw.as_slice())
        .map(Some)
        .map_err(|_| ExecError::Invalid("malformed jsonb value"))
    }
    Some(OwnedDatum::Text(text)) => JsonbDoc::from_json_str(text.as_str())
      .map(Some)
      .map_err(|_| ExecError::Invalid("malformed jsonb text value")),
    Some(_) => Err(ExecError::Invalid(
      "jsonb set-returning function expects a jsonb argument",
    )),
  }
}

pub(crate) fn jsonb_each_col_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
) -> Result<Vec<Vec<OwnedDatum>>, ExecError> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(vec![Vec::new(), Vec::new()]);
  };
  let reader = doc.as_ref();
  let count = reader
    .object_len()
    .ok_or(ExecError::Invalid("jsonb_each expects a jsonb object"))?;
  let mut key_li = Vec::with_capacity(count);
  let mut value_li = Vec::with_capacity(count);
  for index in 0..count {
    let (key, val) = reader
      .object_pair(index)
      .ok_or(ExecError::Invalid("corrupt jsonb object"))?;
    key_li.push(OwnedDatum::Text(key.into()));
    value_li.push(if func == TableFunc::JsonbEachText {
      jsonb_val_text(val)
    } else {
      jsonb_val_owned(val)
    });
  }
  Ok(vec![key_li, value_li])
}

pub(crate) fn jsonb_array_element_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
) -> Result<Vec<OwnedDatum>, ExecError> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader.array_len().ok_or(ExecError::Invalid(
    "jsonb_array_elements expects a jsonb array",
  ))?;
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    let val = reader
      .get_index_usize(index)
      .ok_or(ExecError::Invalid("corrupt jsonb array"))?;
    out.push(if func == TableFunc::JsonbArrayElementsText {
      jsonb_val_text(val)
    } else {
      jsonb_val_owned(val)
    });
  }
  Ok(out)
}

pub(crate) fn jsonb_object_key_li(value: Option<OwnedDatum>) -> Result<Vec<OwnedDatum>, ExecError> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader.object_len().ok_or(ExecError::Invalid(
    "jsonb_object_keys expects a jsonb object",
  ))?;
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    let (key, _) = reader
      .object_pair(index)
      .ok_or(ExecError::Invalid("corrupt jsonb object"))?;
    out.push(OwnedDatum::Text(key.into()));
  }
  Ok(out)
}

pub(super) fn jsonb_val_owned(value: JsonbValRef<'_>) -> OwnedDatum {
  let mut raw = Vec::new();
  value.write_root_bin(&mut raw);
  OwnedDatum::Jsonb(raw.into())
}

pub(super) fn jsonb_val_text(value: JsonbValRef<'_>) -> OwnedDatum {
  let mut raw = Vec::new();
  if value.write_text(&mut raw) {
    OwnedDatum::Text(String::from_utf8_lossy(&raw).into_owned().into())
  } else {
    OwnedDatum::Null
  }
}

/// Evaluates `json_each` over the original JSON text.
///
/// Unlike `jsonb_each`, this keeps the object key order and the literal text
/// of every value.
pub(crate) fn json_each_col_li(
  value: Option<OwnedDatum>,
) -> Result<Vec<Vec<OwnedDatum>>, ExecError> {
  let Some(OwnedDatum::Text(text)) = value else {
    return Ok(vec![Vec::new(), Vec::new()]);
  };
  let member_li = json_object_member_li(text.as_str())?;
  let mut key_li = Vec::with_capacity(member_li.len());
  let mut value_li = Vec::with_capacity(member_li.len());
  for (key, literal) in member_li {
    key_li.push(OwnedDatum::Text(key.into()));
    value_li.push(OwnedDatum::Text(literal.into()));
  }
  Ok(vec![key_li, value_li])
}

/// Evaluates `json[b]_to_record[set]` against a column definition list.
pub(crate) fn json_record_col_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
  col_def_li: &[(LocalHipStr<'static>, SqlType)],
) -> Result<Vec<Vec<OwnedDatum>>, ExecError> {
  let set = matches!(
    func,
    TableFunc::JsonToRecordset | TableFunc::JsonbToRecordset
  );
  let Some(doc) = jsonb_doc(value)? else {
    return if set {
      Ok(vec![Vec::new(); col_def_li.len()])
    } else {
      Ok(vec![vec![OwnedDatum::Null]; col_def_li.len()])
    };
  };
  let reader = doc.as_ref();
  if set {
    let count = reader
      .array_len()
      .ok_or(ExecError::Invalid("json_to_recordset expects a JSON array"))?;
    let mut col_li = vec![Vec::with_capacity(count); col_def_li.len()];
    for index in 0..count {
      let element = reader
        .get_index_usize(index)
        .ok_or(ExecError::Invalid("corrupt JSON array"))?;
      let container = element.as_container().ok_or(ExecError::Invalid(
        "json_to_recordset element is not an object",
      ))?;
      if container.object_len().is_none() {
        return Err(ExecError::Invalid(
          "json_to_recordset element is not an object",
        ));
      }
      for (slot, (name, sql_type)) in col_def_li.iter().enumerate() {
        col_li[slot].push(json_record_field(&container, name.as_str(), *sql_type)?);
      }
    }
    Ok(col_li)
  } else {
    if reader.object_len().is_none() {
      return Err(ExecError::Invalid("json_to_record expects a JSON object"));
    }
    let mut col_li = Vec::with_capacity(col_def_li.len());
    for (name, sql_type) in col_def_li {
      col_li.push(vec![json_record_field(&reader, name.as_str(), *sql_type)?]);
    }
    Ok(col_li)
  }
}

/// Extracts one record field and converts it to its declared column type.
fn json_record_field(
  object: &JsonbRef<'_>,
  name: &str,
  sql_type: SqlType,
) -> Result<OwnedDatum, ExecError> {
  let Some(value) = object.get_key(name) else {
    return Ok(OwnedDatum::Null);
  };
  let text = jsonb_val_text(value);
  match text {
    OwnedDatum::Null => Ok(OwnedDatum::Null),
    OwnedDatum::Text(text) => {
      let mut buf = DecodeBuf::new();
      buf
        .decode_text(sql_type, text.as_bytes())
        .map(OwnedDatum::from)
        .map_err(|_| ExecError::Invalid("cannot convert a JSON field to its column type"))
    }
    _ => Ok(OwnedDatum::Null),
  }
}

/// Parses one top-level JSON object into ordered `(key, literal)` pairs.
fn json_object_member_li(raw: &str) -> Result<Vec<JsonMember>, ExecError> {
  let bytes = raw.as_bytes();
  let mut pos = skip_json_ws(bytes, 0);
  if bytes.get(pos) != Some(&b'{') {
    return Err(ExecError::Invalid("json_each expects a JSON object"));
  }
  pos += 1;
  let mut out = Vec::new();
  loop {
    pos = skip_json_ws(bytes, pos);
    match bytes.get(pos) {
      Some(b'}') => {
        pos += 1;
        break;
      }
      Some(b',') => {
        pos += 1;
        continue;
      }
      Some(b'"') => {}
      _ => return Err(ExecError::Invalid("malformed JSON object")),
    }
    let (key, next) = parse_json_string(bytes, pos)?;
    pos = skip_json_ws(bytes, next);
    if bytes.get(pos) != Some(&b':') {
      return Err(ExecError::Invalid("malformed JSON object member"));
    }
    pos = skip_json_ws(bytes, pos + 1);
    let start = pos;
    pos = scan_json_value(bytes, pos)?;
    let literal = raw
      .get(start..pos)
      .ok_or(ExecError::Invalid("malformed JSON value"))?
      .trim();
    out.push((key, String::from(literal)));
  }
  if skip_json_ws(bytes, pos) != bytes.len() {
    return Err(ExecError::Invalid("trailing bytes after JSON object"));
  }
  Ok(out)
}

fn skip_json_ws(raw: &[u8], mut pos: usize) -> usize {
  while raw.get(pos).is_some_and(|byte| byte.is_ascii_whitespace()) {
    pos += 1;
  }
  pos
}

/// Scans one JSON string starting at `pos`, returning the unescaped text and
/// the byte offset just past the closing quote.
fn parse_json_string(raw: &[u8], pos: usize) -> Result<(String, usize), ExecError> {
  let mut out = String::new();
  let mut segment = pos + 1;
  let mut index = pos + 1;
  loop {
    match raw.get(index) {
      Some(b'"') => {
        push_json_segment(&mut out, raw, segment, index)?;
        return Ok((out, index + 1));
      }
      Some(b'\\') => {
        push_json_segment(&mut out, raw, segment, index)?;
        let escape = *raw
          .get(index + 1)
          .ok_or(ExecError::Invalid("unterminated JSON string"))?;
        match escape {
          b'"' => out.push('"'),
          b'\\' => out.push('\\'),
          b'/' => out.push('/'),
          b'b' => out.push('\u{0008}'),
          b'f' => out.push('\u{000c}'),
          b'n' => out.push('\n'),
          b'r' => out.push('\r'),
          b't' => out.push('\t'),
          b'u' => {
            let hex = raw
              .get(index + 2..index + 6)
              .ok_or(ExecError::Invalid("invalid JSON escape"))?;
            let code = u16::from_str_radix(
              from_utf8(hex).map_err(|_| ExecError::Invalid("invalid JSON escape"))?,
              16,
            )
            .map_err(|_| ExecError::Invalid("invalid JSON escape"))?;
            out.push(char::from_u32(u32::from(code)).unwrap_or('\u{fffd}'));
            index += 4;
          }
          _ => return Err(ExecError::Invalid("invalid JSON escape")),
        }
        index += 2;
        segment = index;
      }
      Some(byte) if *byte < 0x20 => {
        return Err(ExecError::Invalid("control byte in JSON string"));
      }
      Some(_) => index += 1,
      None => return Err(ExecError::Invalid("unterminated JSON string")),
    }
  }
}

/// Appends one unescaped UTF-8 slice of a JSON string.
fn push_json_segment(
  out: &mut String,
  raw: &[u8],
  start: usize,
  end: usize,
) -> Result<(), ExecError> {
  let slice = raw
    .get(start..end)
    .ok_or(ExecError::Invalid("malformed JSON string"))?;
  out.push_str(from_utf8(slice).map_err(|_| ExecError::Invalid("invalid JSON string"))?);
  Ok(())
}

/// Scans one JSON value and returns the byte offset just past it.
fn scan_json_value(raw: &[u8], pos: usize) -> Result<usize, ExecError> {
  match raw.get(pos) {
    Some(b'"') => parse_json_string(raw, pos).map(|(_, next)| next),
    Some(b'{') | Some(b'[') => scan_json_container(raw, pos),
    Some(b't') => expect_json_word(raw, pos, b"true"),
    Some(b'f') => expect_json_word(raw, pos, b"false"),
    Some(b'n') => expect_json_word(raw, pos, b"null"),
    Some(byte) if *byte == b'-' || byte.is_ascii_digit() => scan_json_number(raw, pos),
    _ => Err(ExecError::Invalid("malformed JSON value")),
  }
}

fn expect_json_word(raw: &[u8], pos: usize, word: &[u8]) -> Result<usize, ExecError> {
  let end = pos + word.len();
  if raw.get(pos..end) == Some(word) {
    Ok(end)
  } else {
    Err(ExecError::Invalid("malformed JSON literal"))
  }
}

fn scan_json_number(raw: &[u8], mut pos: usize) -> Result<usize, ExecError> {
  while raw
    .get(pos)
    .is_some_and(|byte| byte.is_ascii_digit() || matches!(byte, b'-' | b'+' | b'.' | b'e' | b'E'))
  {
    pos += 1;
  }
  Ok(pos)
}

/// Scans a balanced object or array, skipping over nested strings.
fn scan_json_container(raw: &[u8], pos: usize) -> Result<usize, ExecError> {
  let mut depth = 0_usize;
  let mut index = pos;
  while let Some(byte) = raw.get(index) {
    match byte {
      b'"' => {
        index = parse_json_string(raw, index)?.1;
        continue;
      }
      b'{' | b'[' => depth += 1,
      b'}' | b']' => {
        depth = depth
          .checked_sub(1)
          .ok_or(ExecError::Invalid("unbalanced JSON container"))?;
        if depth == 0 {
          return Ok(index + 1);
        }
      }
      _ => {}
    }
    index += 1;
  }
  Err(ExecError::Invalid("unterminated JSON container"))
}
