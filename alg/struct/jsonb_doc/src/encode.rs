//! Indexed binary JSONB encoding from `sonic_rs::Value` or raw JSON text.

use sonic_rs::{JsonContainerTrait, JsonType, JsonValueTrait, Value};

use crate::{
  JsonbError, KIND_SCALAR, KIND_SHIFT, TAG_CONTAINER, TAG_FALSE, TAG_INT64, TAG_NULL, TAG_NUMBER,
  TAG_STRING, TAG_TRUE,
  build::{
    pack_jentry, sort_dedup_pairs, write_array_block_with_depth,
    write_sorted_object_block_with_depth,
  },
  parse::{JsonParseError, JsonVisitor, parse_json_with_depth},
};

pub(crate) fn encode_value_with_depth(
  value: &Value,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
) -> Result<(), JsonbError> {
  if depth > max_depth {
    return Err(JsonbError::DepthExceeded);
  }
  match value.get_type() {
    JsonType::Object | JsonType::Array => encode_container(value, out, depth, max_depth),
    _ => write_root_scalar(out, |buf| write_scalar_payload(value, buf)),
  }
}

fn write_root_scalar(
  out: &mut Vec<u8>,
  write_payload: impl FnOnce(&mut Vec<u8>) -> Result<u32, JsonbError>,
) -> Result<(), JsonbError> {
  let header = (KIND_SCALAR << KIND_SHIFT) | 1;
  out.extend_from_slice(&header.to_le_bytes());
  let entry_pos = out.len();
  out.extend_from_slice(&0_u32.to_le_bytes());
  let payload_start = out.len();
  let tag = write_payload(out)?;
  let payload_len = out.len() - payload_start;
  let entry = pack_jentry(tag, payload_len)?;
  out[entry_pos..entry_pos + 4].copy_from_slice(&entry.to_le_bytes());
  Ok(())
}

fn encode_container(
  value: &Value,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
) -> Result<(), JsonbError> {
  if depth >= max_depth {
    return Err(JsonbError::DepthExceeded);
  }
  if let Some(arr) = value.as_array() {
    let count = arr.len();
    let mut iter = arr.into_iter();
    return write_array_block_with_depth(count, out, depth, max_depth, |_, buf, child_depth| {
      let item = iter
        .next()
        .ok_or(JsonbError::InvalidText("jsonb array element missing"))?;
      write_any_payload(item, buf, child_depth, max_depth)
    });
  }
  let Some(obj) = value.as_object() else {
    return Err(JsonbError::InvalidText("expected jsonb container"));
  };
  let mut pair_li: Vec<(&str, &Value)> = obj.iter().collect();
  sort_dedup_pairs(&mut pair_li);
  write_sorted_object_block_with_depth(pair_li, out, depth, max_depth, |val, buf, child_depth| {
    write_any_payload(val, buf, child_depth, max_depth)
  })
}

fn write_any_payload(
  value: &Value,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
) -> Result<u32, JsonbError> {
  if depth > max_depth {
    return Err(JsonbError::DepthExceeded);
  }
  match value.get_type() {
    JsonType::Object | JsonType::Array => {
      encode_container(value, out, depth, max_depth)?;
      Ok(TAG_CONTAINER)
    }
    _ => write_scalar_payload(value, out),
  }
}

fn write_scalar_payload(value: &Value, out: &mut Vec<u8>) -> Result<u32, JsonbError> {
  match value.get_type() {
    JsonType::Null => Ok(TAG_NULL),
    JsonType::Boolean => {
      if value.as_bool() == Some(true) {
        Ok(TAG_TRUE)
      } else {
        Ok(TAG_FALSE)
      }
    }
    JsonType::Number => {
      if let Some(int_val) = value.as_i64() {
        out.extend_from_slice(&int_val.to_le_bytes());
        Ok(TAG_INT64)
      } else {
        let rendered = sonic_rs::to_string(value)
          .map_err(|_| JsonbError::InvalidText("jsonb number encode failed"))?;
        out.extend_from_slice(rendered.as_bytes());
        Ok(TAG_NUMBER)
      }
    }
    JsonType::String => {
      let text = value
        .as_str()
        .ok_or(JsonbError::InvalidText("jsonb string missing"))?;
      out.extend_from_slice(text.as_bytes());
      Ok(TAG_STRING)
    }
    _ => Err(JsonbError::InvalidText("expected jsonb scalar")),
  }
}

enum ParsedJson {
  Null,
  Bool(bool),
  Int64(i64),
  Number(String),
  String(String),
  Array(Vec<ParsedJson>),
  Object(Vec<(String, ParsedJson)>),
}

enum ParsedFrame {
  Array(Vec<ParsedJson>),
  Object {
    key: Option<String>,
    pairs: Vec<(String, ParsedJson)>,
  },
}

struct ParsedBuilder {
  stack: Vec<ParsedFrame>,
  root: Option<ParsedJson>,
}

impl ParsedBuilder {
  fn new() -> Self {
    Self {
      stack: Vec::new(),
      root: None,
    }
  }

  fn push_value(&mut self, value: ParsedJson) -> Result<(), JsonbError> {
    if let Some(frame) = self.stack.last_mut() {
      match frame {
        ParsedFrame::Array(items) => items.push(value),
        ParsedFrame::Object { key, pairs } => {
          let key = key
            .take()
            .ok_or(JsonbError::InvalidText("expected jsonb object key"))?;
          pairs.push((key, value));
        }
      }
      return Ok(());
    }
    if self.root.is_some() {
      return Err(JsonbError::InvalidText("invalid jsonb text document"));
    }
    self.root = Some(value);
    Ok(())
  }
}

impl JsonVisitor for ParsedBuilder {
  type Error = JsonbError;

  fn null(&mut self) -> Result<(), JsonbError> {
    self.push_value(ParsedJson::Null)
  }

  fn bool(&mut self, value: bool) -> Result<(), JsonbError> {
    self.push_value(ParsedJson::Bool(value))
  }

  fn number(&mut self, raw: &str) -> Result<(), JsonbError> {
    let value = if !raw.contains(['.', 'e', 'E'])
      && let Ok(num) = raw.parse::<i64>()
    {
      ParsedJson::Int64(num)
    } else {
      ParsedJson::Number(raw.to_owned())
    };
    self.push_value(value)
  }

  fn string(&mut self, text: &str) -> Result<(), JsonbError> {
    self.push_value(ParsedJson::String(text.to_owned()))
  }

  fn key(&mut self, key: &str) -> Result<(), JsonbError> {
    let Some(ParsedFrame::Object { key: slot, .. }) = self.stack.last_mut() else {
      return Err(JsonbError::InvalidText("expected jsonb object key"));
    };
    *slot = Some(key.to_owned());
    Ok(())
  }

  fn array_start(&mut self) -> Result<(), JsonbError> {
    self.stack.push(ParsedFrame::Array(Vec::new()));
    Ok(())
  }

  fn array_end(&mut self) -> Result<(), JsonbError> {
    let Some(ParsedFrame::Array(items)) = self.stack.pop() else {
      return Err(JsonbError::InvalidText("invalid jsonb array"));
    };
    self.push_value(ParsedJson::Array(items))
  }

  fn object_start(&mut self) -> Result<(), JsonbError> {
    self.stack.push(ParsedFrame::Object {
      key: None,
      pairs: Vec::new(),
    });
    Ok(())
  }

  fn object_end(&mut self) -> Result<(), JsonbError> {
    let Some(ParsedFrame::Object { pairs, .. }) = self.stack.pop() else {
      return Err(JsonbError::InvalidText("invalid jsonb object"));
    };
    self.push_value(ParsedJson::Object(pairs))
  }
}

/// Parses and encodes UTF-8 JSON text directly when nesting exceeds `sonic_rs`'s
/// built-in recursion ceiling (`254`).
pub(crate) fn encode_json_bytes_direct(
  raw: &[u8],
  out: &mut Vec<u8>,
  max_depth: usize,
) -> Result<(), JsonbError> {
  let mut builder = ParsedBuilder::new();
  parse_json_with_depth(raw, max_depth, &mut builder).map_err(|err| match err {
    JsonParseError::Json(err) | JsonParseError::Visitor(err) => err,
  })?;
  let parsed = builder
    .root
    .ok_or(JsonbError::InvalidText("invalid jsonb text document"))?;
  encode_parsed(&parsed, out, 0, max_depth)
}

fn encode_parsed(
  val: &ParsedJson,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
) -> Result<(), JsonbError> {
  if depth > max_depth {
    return Err(JsonbError::DepthExceeded);
  }
  match val {
    ParsedJson::Array(_) | ParsedJson::Object(_) => {
      encode_parsed_container(val, out, depth, max_depth)
    }
    _ => write_root_scalar(out, |buf| write_parsed_scalar(val, buf)),
  }
}

fn encode_parsed_container(
  val: &ParsedJson,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
) -> Result<(), JsonbError> {
  if depth >= max_depth {
    return Err(JsonbError::DepthExceeded);
  }
  match val {
    ParsedJson::Array(items) => write_array_block_with_depth(
      items.len(),
      out,
      depth,
      max_depth,
      |idx, buf, child_depth| {
        let item = items
          .get(idx)
          .ok_or(JsonbError::InvalidText("jsonb array element missing"))?;
        write_parsed_any(item, buf, child_depth, max_depth)
      },
    ),
    ParsedJson::Object(pairs) => {
      let mut pair_li: Vec<(&str, &ParsedJson)> =
        pairs.iter().map(|(k, v)| (k.as_str(), v)).collect();
      sort_dedup_pairs(&mut pair_li);
      write_sorted_object_block_with_depth(
        pair_li,
        out,
        depth,
        max_depth,
        |item, buf, child_depth| write_parsed_any(item, buf, child_depth, max_depth),
      )
    }
    _ => Err(JsonbError::InvalidText("expected jsonb container")),
  }
}

fn write_parsed_any(
  val: &ParsedJson,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
) -> Result<u32, JsonbError> {
  if depth > max_depth {
    return Err(JsonbError::DepthExceeded);
  }
  match val {
    ParsedJson::Array(_) | ParsedJson::Object(_) => {
      encode_parsed_container(val, out, depth, max_depth)?;
      Ok(TAG_CONTAINER)
    }
    _ => write_parsed_scalar(val, out),
  }
}

fn write_parsed_scalar(val: &ParsedJson, out: &mut Vec<u8>) -> Result<u32, JsonbError> {
  match val {
    ParsedJson::Null => Ok(TAG_NULL),
    ParsedJson::Bool(true) => Ok(TAG_TRUE),
    ParsedJson::Bool(false) => Ok(TAG_FALSE),
    ParsedJson::Int64(num) => {
      out.extend_from_slice(&num.to_le_bytes());
      Ok(TAG_INT64)
    }
    ParsedJson::Number(raw) => {
      out.extend_from_slice(raw.as_bytes());
      Ok(TAG_NUMBER)
    }
    ParsedJson::String(text) => {
      out.extend_from_slice(text.as_bytes());
      Ok(TAG_STRING)
    }
    ParsedJson::Array(_) | ParsedJson::Object(_) => {
      Err(JsonbError::InvalidText("expected jsonb scalar"))
    }
  }
}
