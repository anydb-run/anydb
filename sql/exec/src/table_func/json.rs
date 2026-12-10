//! JSON and JSONB set-returning helpers and the literal JSON text parser.

use core::str::from_utf8;

use anydb_base::{Datum, JsonbContainer, JsonbDoc, JsonbValRef, OwnedDatum, SqlType};
use anydb_expr::{EvalCtx, cast_datum_mod};
use anydb_plan::TableFunc;

use crate::error::{Error, Result};

/// One ordered `(key, literal)` member of a JSON object.
type JsonMember = (String, String);

/// Parses one JSON or JSONB value into a document.
pub fn jsonb_doc(value: Option<OwnedDatum>) -> Result<Option<JsonbDoc>> {
  match value {
    None | Some(OwnedDatum::Null) => Ok(None),
    Some(OwnedDatum::Jsonb(doc)) => Ok(Some(doc)),
    Some(OwnedDatum::Text(text)) => JsonbDoc::from_json_str(text.as_str())
      .map(Some)
      .map_err(|_| Error::Invalid("malformed jsonb text value")),
    Some(_) => Err(Error::Invalid(
      "jsonb set-returning function expects a jsonb argument",
    )),
  }
}

/// Evaluates `jsonb_each[_text]`.
pub fn jsonb_each_col_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
) -> Result<Vec<Vec<OwnedDatum>>> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(vec![Vec::new(), Vec::new()]);
  };
  let reader = doc.as_ref();
  let count = reader
    .object_len()
    .ok_or(Error::Invalid("jsonb_each expects a jsonb object"))?;
  let mut key_li = Vec::with_capacity(count);
  let mut value_li = Vec::with_capacity(count);
  for index in 0..count {
    let (key, val) = reader
      .object_pair(index)
      .ok_or(Error::Invalid("corrupt jsonb object"))?;
    key_li.push(OwnedDatum::Text(key.into()));
    value_li.push(if func == TableFunc::JsonbEachText {
      jsonb_val_text(val)
    } else {
      jsonb_val_owned(val)
    });
  }
  Ok(vec![key_li, value_li])
}

/// Evaluates `jsonb_array_elements[_text]`.
pub fn jsonb_array_element_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
) -> Result<Vec<OwnedDatum>> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader
    .array_len()
    .ok_or(Error::Invalid("jsonb_array_elements expects a jsonb array"))?;
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    let val = reader
      .get_index_usize(index)
      .ok_or(Error::Invalid("corrupt jsonb array"))?;
    out.push(if func == TableFunc::JsonbArrayElementsText {
      jsonb_val_text(val)
    } else {
      jsonb_val_owned(val)
    });
  }
  Ok(out)
}

/// Evaluates `jsonb_object_keys`.
pub fn jsonb_object_key_li(value: Option<OwnedDatum>) -> Result<Vec<OwnedDatum>> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader
    .object_len()
    .ok_or(Error::Invalid("jsonb_object_keys expects a jsonb object"))?;
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    let (key, _) = reader
      .object_pair(index)
      .ok_or(Error::Invalid("corrupt jsonb object"))?;
    out.push(OwnedDatum::Text(key.into()));
  }
  Ok(out)
}

/// Converts one JSONB value into its owned document form.
pub fn jsonb_val_owned(value: JsonbValRef<'_>) -> OwnedDatum {
  OwnedDatum::Jsonb(value.to_doc())
}

/// Converts one JSONB value into its text form.
pub fn jsonb_val_text(value: JsonbValRef<'_>) -> OwnedDatum {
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
pub fn json_each_col_li(value: Option<OwnedDatum>) -> Result<Vec<Vec<OwnedDatum>>> {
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
pub fn json_record_col_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
  col_def_li: &[(String, SqlType)],
) -> Result<Vec<Vec<OwnedDatum>>> {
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
      .ok_or(Error::Invalid("json_to_recordset expects a JSON array"))?;
    let mut col_li = vec![Vec::with_capacity(count); col_def_li.len()];
    for index in 0..count {
      let element = reader
        .get_index_usize(index)
        .ok_or(Error::Invalid("corrupt JSON array"))?;
      let container = element
        .as_container()
        .ok_or(Error::Invalid("json_to_recordset element is not an object"))?;
      if container.object_len().is_none() {
        return Err(Error::Invalid("json_to_recordset element is not an object"));
      }
      for (slot, (name, sql_type)) in col_def_li.iter().enumerate() {
        col_li[slot].push(json_record_field(&container, name, *sql_type)?);
      }
    }
    Ok(col_li)
  } else {
    if reader.object_len().is_none() {
      return Err(Error::Invalid("json_to_record expects a JSON object"));
    }
    let mut col_li = Vec::with_capacity(col_def_li.len());
    for (name, sql_type) in col_def_li {
      col_li.push(vec![json_record_field(
        &reader.container(),
        name,
        *sql_type,
      )?]);
    }
    Ok(col_li)
  }
}

/// Extracts one record field and converts it to its declared column type.
fn json_record_field(
  object: &JsonbContainer<'_>,
  name: &str,
  sql_type: SqlType,
) -> Result<OwnedDatum> {
  let Some(value) = object.get_key(name) else {
    return Ok(OwnedDatum::Null);
  };
  match jsonb_val_text(value) {
    OwnedDatum::Null => Ok(OwnedDatum::Null),
    OwnedDatum::Text(text) => {
      let ctx = EvalCtx::new(&[], &[]);
      cast_datum_mod(Datum::Text(text.as_str()), sql_type, -1, &ctx)
        .map(OwnedDatum::from)
        .map_err(|_| Error::Invalid("cannot convert a JSON field to its column type"))
    }
    _ => Ok(OwnedDatum::Null),
  }
}

/// Parses one top-level JSON object into ordered `(key, literal)` pairs.
fn json_object_member_li(raw: &str) -> Result<Vec<JsonMember>> {
  let bytes = raw.as_bytes();
  let mut pos = skip_json_ws(bytes, 0);
  if bytes.get(pos) != Some(&b'{') {
    return Err(Error::Invalid("json_each expects a JSON object"));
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
      _ => return Err(Error::Invalid("malformed JSON object")),
    }
    let (key, next) = parse_json_string(bytes, pos)?;
    pos = skip_json_ws(bytes, next);
    if bytes.get(pos) != Some(&b':') {
      return Err(Error::Invalid("malformed JSON object member"));
    }
    pos = skip_json_ws(bytes, pos + 1);
    let start = pos;
    pos = scan_json_value(bytes, pos)?;
    let literal = raw
      .get(start..pos)
      .ok_or(Error::Invalid("malformed JSON value"))?
      .trim();
    out.push((key, String::from(literal)));
  }
  if skip_json_ws(bytes, pos) != bytes.len() {
    return Err(Error::Invalid("trailing bytes after JSON object"));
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
fn parse_json_string(raw: &[u8], pos: usize) -> Result<(String, usize)> {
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
          .ok_or(Error::Invalid("unterminated JSON string"))?;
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
              .ok_or(Error::Invalid("invalid JSON escape"))?;
            let code = u16::from_str_radix(
              from_utf8(hex).map_err(|_| Error::Invalid("invalid JSON escape"))?,
              16,
            )
            .map_err(|_| Error::Invalid("invalid JSON escape"))?;
            out.push(char::from_u32(u32::from(code)).unwrap_or('\u{fffd}'));
            index += 4;
          }
          _ => return Err(Error::Invalid("invalid JSON escape")),
        }
        index += 2;
        segment = index;
      }
      Some(byte) if *byte < 0x20 => {
        return Err(Error::Invalid("control byte in JSON string"));
      }
      Some(_) => index += 1,
      None => return Err(Error::Invalid("unterminated JSON string")),
    }
  }
}

/// Appends one unescaped UTF-8 slice of a JSON string.
fn push_json_segment(out: &mut String, raw: &[u8], start: usize, end: usize) -> Result<()> {
  let slice = raw
    .get(start..end)
    .ok_or(Error::Invalid("malformed JSON string"))?;
  out.push_str(from_utf8(slice).map_err(|_| Error::Invalid("invalid JSON string"))?);
  Ok(())
}

/// Scans one JSON value and returns the byte offset just past it.
fn scan_json_value(raw: &[u8], pos: usize) -> Result<usize> {
  match raw.get(pos) {
    Some(b'"') => parse_json_string(raw, pos).map(|(_, next)| next),
    Some(b'{') | Some(b'[') => scan_json_container(raw, pos),
    Some(b't') => expect_json_word(raw, pos, b"true"),
    Some(b'f') => expect_json_word(raw, pos, b"false"),
    Some(b'n') => expect_json_word(raw, pos, b"null"),
    Some(byte) if *byte == b'-' || byte.is_ascii_digit() => scan_json_number(raw, pos),
    _ => Err(Error::Invalid("malformed JSON value")),
  }
}

fn expect_json_word(raw: &[u8], pos: usize, word: &[u8]) -> Result<usize> {
  let end = pos + word.len();
  if raw.get(pos..end) == Some(word) {
    Ok(end)
  } else {
    Err(Error::Invalid("malformed JSON literal"))
  }
}

fn scan_json_number(raw: &[u8], mut pos: usize) -> Result<usize> {
  while raw
    .get(pos)
    .is_some_and(|byte| byte.is_ascii_digit() || matches!(byte, b'-' | b'+' | b'.' | b'e' | b'E'))
  {
    pos += 1;
  }
  Ok(pos)
}

/// Scans a balanced object or array, skipping over nested strings.
fn scan_json_container(raw: &[u8], pos: usize) -> Result<usize> {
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
          .ok_or(Error::Invalid("unbalanced JSON container"))?;
        if depth == 0 {
          return Ok(index + 1);
        }
      }
      _ => {}
    }
    index += 1;
  }
  Err(Error::Invalid("unterminated JSON container"))
}

/// Removes one matching outer pair of single or double quotes when present.
pub(super) fn unquote(value: &str) -> &str {
  let raw = value.as_bytes();
  if raw.len() >= 2 {
    let first = raw[0];
    let last = raw[raw.len() - 1];
    if (first == b'\'' && last == b'\'') || (first == b'"' && last == b'"') {
      return &value[1..value.len() - 1];
    }
  }
  value
}

/// Splits `text` on `sep` outside single and double quotes and brackets.
pub(super) fn split_top_level(text: &str, sep: char) -> Vec<&str> {
  let byte_li = text.as_bytes();
  let mut out = Vec::new();
  let mut depth = 0_u32;
  let mut start = 0;
  let mut idx = 0;
  while idx < byte_li.len() {
    let b = byte_li[idx];
    if b == b'\'' || b == b'"' {
      idx += 1;
      while idx < byte_li.len() {
        if byte_li[idx] == b'\\' {
          idx += 2;
          continue;
        }
        if byte_li[idx] == b {
          idx += 1;
          break;
        }
        idx += 1;
      }
      continue;
    }
    if b == b'(' || b == b'[' || b == b'{' {
      depth = depth.saturating_add(1);
      idx += 1;
      continue;
    }
    if b == b')' || b == b']' || b == b'}' {
      depth = depth.saturating_sub(1);
      idx += 1;
      continue;
    }
    if b == sep as u8 && depth == 0 {
      out.push(&text[start..idx]);
      start = idx + 1;
    }
    idx += 1;
  }
  out.push(&text[start..]);
  out
}
