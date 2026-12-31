//! Strict bounded JSON parsing backed by the shared `jsonb_doc` parser.

use ihash::{HashSet, HashSetExt};
use jsonb_doc::{JsonParseError, JsonVisitor, JsonbError, parse_json_with_depth};

use crate::error::PolicyErr;

/// Resource limits enforced while parsing a policy JSON document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PolicyLimits {
  /// Maximum allowed policy document length in bytes.
  pub max_bytes: usize,
  /// Maximum allowed JSON object or array nesting depth.
  pub max_depth: usize,
}

impl Default for PolicyLimits {
  fn default() -> Self {
    Self {
      max_bytes: 20 * 1024,
      max_depth: 32,
    }
  }
}

/// Parsed JSON value tree produced by the strict bounded JSON parser.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonVal {
  /// JSON `null` literal.
  Null,
  /// JSON boolean literal.
  Bool(bool),
  /// Unparsed JSON number lexeme.
  Num(String),
  /// Decoded UTF-8 JSON string value.
  Str(String),
  /// Ordered JSON array elements.
  Arr(Vec<JsonVal>),
  /// Ordered JSON object key-value pairs with duplicate keys rejected.
  Obj(Vec<(String, JsonVal)>),
}

enum Frame {
  Array(Vec<JsonVal>),
  Object {
    fields: Vec<(String, JsonVal)>,
    seen: HashSet<String>,
    key: Option<String>,
  },
}

struct JsonBuilder {
  stack: Vec<Frame>,
  root: Option<JsonVal>,
}

impl JsonBuilder {
  fn new() -> Self {
    Self {
      stack: Vec::new(),
      root: None,
    }
  }

  fn push_value(&mut self, value: JsonVal) -> Result<(), PolicyErr> {
    if let Some(frame) = self.stack.last_mut() {
      match frame {
        Frame::Array(items) => items.push(value),
        Frame::Object { fields, key, .. } => {
          let key = key
            .take()
            .ok_or(PolicyErr::JsonSyntax("expected object key"))?;
          fields.push((key, value));
        }
      }
      return Ok(());
    }
    if self.root.is_some() {
      return Err(PolicyErr::JsonSyntax("trailing data after policy JSON"));
    }
    self.root = Some(value);
    Ok(())
  }

  fn map_parse_error(err: JsonParseError<PolicyErr>, max_depth: usize) -> PolicyErr {
    match err {
      JsonParseError::Json(JsonbError::DepthExceeded) => PolicyErr::DepthExceeded { max_depth },
      JsonParseError::Json(JsonbError::InvalidText(msg)) => PolicyErr::JsonSyntax(msg),
      JsonParseError::Json(_) => PolicyErr::JsonSyntax("malformed policy JSON"),
      JsonParseError::Visitor(err) => err,
    }
  }
}

impl JsonVisitor for JsonBuilder {
  type Error = PolicyErr;

  fn null(&mut self) -> Result<(), PolicyErr> {
    self.push_value(JsonVal::Null)
  }

  fn bool(&mut self, value: bool) -> Result<(), PolicyErr> {
    self.push_value(JsonVal::Bool(value))
  }

  fn number(&mut self, raw: &str) -> Result<(), PolicyErr> {
    self.push_value(JsonVal::Num(raw.to_owned()))
  }

  fn string(&mut self, text: &str) -> Result<(), PolicyErr> {
    self.push_value(JsonVal::Str(text.to_owned()))
  }

  fn key(&mut self, key: &str) -> Result<(), PolicyErr> {
    let Some(Frame::Object {
      seen, key: slot, ..
    }) = self.stack.last_mut()
    else {
      return Err(PolicyErr::JsonSyntax("unexpected object key"));
    };
    let owned = key.to_owned();
    if !seen.insert(owned.clone()) {
      return Err(PolicyErr::DuplicateKey(owned));
    }
    *slot = Some(owned);
    Ok(())
  }

  fn array_start(&mut self) -> Result<(), PolicyErr> {
    self.stack.push(Frame::Array(Vec::new()));
    Ok(())
  }

  fn array_end(&mut self) -> Result<(), PolicyErr> {
    let Some(Frame::Array(items)) = self.stack.pop() else {
      return Err(PolicyErr::JsonSyntax("invalid JSON array"));
    };
    self.push_value(JsonVal::Arr(items))
  }

  fn object_start(&mut self) -> Result<(), PolicyErr> {
    self.stack.push(Frame::Object {
      fields: Vec::new(),
      seen: HashSet::new(),
      key: None,
    });
    Ok(())
  }

  fn object_end(&mut self) -> Result<(), PolicyErr> {
    let Some(Frame::Object { fields, .. }) = self.stack.pop() else {
      return Err(PolicyErr::JsonSyntax("invalid JSON object"));
    };
    self.push_value(JsonVal::Obj(fields))
  }
}

/// Parses a JSON string within `limits`, rejecting duplicate keys, control characters, unpaired surrogates, and trailing data.
pub fn parse_json(text: &str, limits: PolicyLimits) -> Result<JsonVal, PolicyErr> {
  if text.len() > limits.max_bytes {
    return Err(PolicyErr::TooLarge {
      len: text.len(),
      max_bytes: limits.max_bytes,
    });
  }
  let mut builder = JsonBuilder::new();
  parse_json_with_depth(text.as_bytes(), limits.max_depth, &mut builder)
    .map_err(|err| JsonBuilder::map_parse_error(err, limits.max_depth))?;
  builder
    .root
    .ok_or(PolicyErr::JsonSyntax("unexpected end of policy JSON"))
}

pub(crate) use self::parse_json as parse_policy_json;
