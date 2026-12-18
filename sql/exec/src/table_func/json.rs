//! JSON and JSONB set-returning helpers and the literal JSON text parser.

use core::str::from_utf8;

use anydb_base::{Datum, JsonbContainer, JsonbDoc, JsonbValRef, OwnedDatum, SqlType};
use anydb_expr::{EvalCtx, cast_datum_mod};
use anydb_plan::TableFunc;

use crate::{
  checkpoint::checkpoint_tick,
  error::{Error, Result},
};

/// One ordered `(key, literal)` member of a JSON object.
type JsonMember = (String, String);

/// Bounded tick driver shared by every materialization loop.
struct JsonTick<'a> {
  step: usize,
  tick: &'a mut dyn FnMut(usize) -> Result<()>,
}

impl<'a> JsonTick<'a> {
  fn new(tick: &'a mut impl FnMut(usize) -> Result<()>) -> Self {
    Self { step: 0, tick }
  }

  fn advance(&mut self) -> Result<()> {
    let step = self.step;
    self.step = self.step.wrapping_add(1);
    (self.tick)(step)
  }
}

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
  jsonb_each_col_li_tick(func, value, &mut |step| checkpoint_tick(step))
}

/// Evaluates `jsonb_each[_text]` while polling `tick` on bounded steps.
pub fn jsonb_each_col_li_tick(
  func: TableFunc,
  value: Option<OwnedDatum>,
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<Vec<OwnedDatum>>> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(vec![Vec::new(), Vec::new()]);
  };
  let reader = doc.as_ref();
  let count = reader
    .object_len()
    .ok_or(Error::Invalid("jsonb_each expects a jsonb object"))?;
  let mut ticker = JsonTick::new(tick);
  let mut key_li = Vec::with_capacity(count);
  let mut value_li = Vec::with_capacity(count);
  for index in 0..count {
    ticker.advance()?;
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
  jsonb_array_element_li_tick(func, value, &mut |step| checkpoint_tick(step))
}

/// Evaluates `jsonb_array_elements[_text]` while polling `tick` on bounded steps.
pub fn jsonb_array_element_li_tick(
  func: TableFunc,
  value: Option<OwnedDatum>,
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<OwnedDatum>> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader
    .array_len()
    .ok_or(Error::Invalid("jsonb_array_elements expects a jsonb array"))?;
  let mut ticker = JsonTick::new(tick);
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    ticker.advance()?;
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
  jsonb_object_key_li_tick(value, &mut |step| checkpoint_tick(step))
}

/// Evaluates `jsonb_object_keys` while polling `tick` on bounded steps.
pub fn jsonb_object_key_li_tick(
  value: Option<OwnedDatum>,
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<OwnedDatum>> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader
    .object_len()
    .ok_or(Error::Invalid("jsonb_object_keys expects a jsonb object"))?;
  let mut ticker = JsonTick::new(tick);
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    ticker.advance()?;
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
  json_each_col_li_tick(value, &mut |step| checkpoint_tick(step))
}

/// Evaluates `json_each` while polling `tick` on bounded steps.
pub fn json_each_col_li_tick(
  value: Option<OwnedDatum>,
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<Vec<OwnedDatum>>> {
  let Some(OwnedDatum::Text(text)) = value else {
    return Ok(vec![Vec::new(), Vec::new()]);
  };
  let mut ticker = JsonTick::new(tick);
  let member_li = json_object_member_li(text.as_str(), &mut ticker)?;
  let mut key_li = Vec::with_capacity(member_li.len());
  let mut value_li = Vec::with_capacity(member_li.len());
  for (key, literal) in member_li {
    ticker.advance()?;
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
  json_record_col_li_tick(func, value, col_def_li, &mut |step| checkpoint_tick(step))
}

/// Evaluates `json[b]_to_record[set]` while polling `tick` on bounded steps.
pub fn json_record_col_li_tick(
  func: TableFunc,
  value: Option<OwnedDatum>,
  col_def_li: &[(String, SqlType)],
  tick: &mut impl FnMut(usize) -> Result<()>,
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
  let mut ticker = JsonTick::new(tick);
  let reader = doc.as_ref();
  if set {
    let count = reader
      .array_len()
      .ok_or(Error::Invalid("json_to_recordset expects a JSON array"))?;
    let mut col_li = vec![Vec::with_capacity(count); col_def_li.len()];
    for index in 0..count {
      ticker.advance()?;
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
        ticker.advance()?;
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
      ticker.advance()?;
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
fn json_object_member_li(raw: &str, ticker: &mut JsonTick<'_>) -> Result<Vec<JsonMember>> {
  let bytes = raw.as_bytes();
  let mut pos = skip_json_ws(bytes, 0, ticker)?;
  if bytes.get(pos) != Some(&b'{') {
    return Err(Error::Invalid("json_each expects a JSON object"));
  }
  pos += 1;
  let mut out = Vec::new();
  loop {
    ticker.advance()?;
    pos = skip_json_ws(bytes, pos, ticker)?;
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
    let (key, next) = parse_json_string(bytes, pos, ticker)?;
    pos = skip_json_ws(bytes, next, ticker)?;
    if bytes.get(pos) != Some(&b':') {
      return Err(Error::Invalid("malformed JSON object member"));
    }
    pos = skip_json_ws(bytes, pos + 1, ticker)?;
    let start = pos;
    pos = scan_json_value(bytes, pos, ticker)?;
    let literal = raw
      .get(start..pos)
      .ok_or(Error::Invalid("malformed JSON value"))?
      .trim();
    out.push((key, String::from(literal)));
  }
  if skip_json_ws(bytes, pos, ticker)? != bytes.len() {
    return Err(Error::Invalid("trailing bytes after JSON object"));
  }
  Ok(out)
}

fn skip_json_ws(raw: &[u8], mut pos: usize, ticker: &mut JsonTick<'_>) -> Result<usize> {
  while raw.get(pos).is_some_and(|byte| byte.is_ascii_whitespace()) {
    ticker.advance()?;
    pos += 1;
  }
  Ok(pos)
}

/// Scans one JSON string starting at `pos`, returning the unescaped text and
/// the byte offset just past the closing quote.
fn parse_json_string(raw: &[u8], pos: usize, ticker: &mut JsonTick<'_>) -> Result<(String, usize)> {
  let mut out = String::new();
  let mut segment = pos + 1;
  let mut index = pos + 1;
  loop {
    ticker.advance()?;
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
            let code = parse_json_hex16(raw, index + 2)?;
            // A high surrogate must pair with the following low-surrogate
            // escape; combining them restores the astral character instead
            // of emitting one replacement mark per half.
            if (0xD800..0xDC00).contains(&code) {
              if raw.get(index + 6) != Some(&b'\\') || raw.get(index + 7) != Some(&b'u') {
                return Err(Error::Invalid("unpaired UTF-16 high surrogate"));
              }
              let low = parse_json_hex16(raw, index + 8)?;
              if !(0xDC00..0xE000).contains(&low) {
                return Err(Error::Invalid("invalid UTF-16 low surrogate"));
              }
              let combined =
                0x1_0000 + ((u32::from(code) - 0xD800) << 10) + (u32::from(low) - 0xDC00);
              let ch = char::from_u32(combined).ok_or(Error::Invalid("invalid surrogate pair"))?;
              out.push(ch);
              index += 10;
            } else {
              let ch = char::from_u32(u32::from(code)).unwrap_or(char::REPLACEMENT_CHARACTER);
              out.push(ch);
              index += 4;
            }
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

/// Reads one 4-hex-digit escape payload at `pos`.
fn parse_json_hex16(raw: &[u8], pos: usize) -> Result<u16> {
  let hex = raw
    .get(pos..pos + 4)
    .ok_or(Error::Invalid("invalid JSON escape"))?;
  u16::from_str_radix(
    from_utf8(hex).map_err(|_| Error::Invalid("invalid JSON escape"))?,
    16,
  )
  .map_err(|_| Error::Invalid("invalid JSON escape"))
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
fn scan_json_value(raw: &[u8], pos: usize, ticker: &mut JsonTick<'_>) -> Result<usize> {
  match raw.get(pos) {
    Some(b'"') => parse_json_string(raw, pos, ticker).map(|(_, next)| next),
    Some(b'{') | Some(b'[') => scan_json_container(raw, pos, ticker),
    Some(b't') => expect_json_word(raw, pos, b"true"),
    Some(b'f') => expect_json_word(raw, pos, b"false"),
    Some(b'n') => expect_json_word(raw, pos, b"null"),
    Some(byte) if *byte == b'-' || byte.is_ascii_digit() => scan_json_number(raw, pos, ticker),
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

fn scan_json_number(raw: &[u8], mut pos: usize, ticker: &mut JsonTick<'_>) -> Result<usize> {
  while raw
    .get(pos)
    .is_some_and(|byte| byte.is_ascii_digit() || matches!(byte, b'-' | b'+' | b'.' | b'e' | b'E'))
  {
    ticker.advance()?;
    pos += 1;
  }
  Ok(pos)
}

/// Scans a balanced object or array, skipping over nested strings.
fn scan_json_container(raw: &[u8], pos: usize, ticker: &mut JsonTick<'_>) -> Result<usize> {
  let mut depth = 0_usize;
  let mut index = pos;
  while let Some(byte) = raw.get(index) {
    ticker.advance()?;
    match byte {
      b'"' => {
        index = parse_json_string(raw, index, ticker)?.1;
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
