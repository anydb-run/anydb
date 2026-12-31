//! Bounded strict JSON text parsing shared by JSONB and SQL consumers.

use core::str::from_utf8;
use std::borrow::Cow;

use byte_hex::{combine_utf16_surrogate, decode_hex4};

use crate::{JsonbError, MAX_JSON_DEPTH, validate::is_json_number};

/// Visitor receiving the events of one strict bounded JSON document.
pub trait JsonVisitor {
  /// Error returned by the visitor.
  type Error;
  /// A JSON `null` literal.
  fn null(&mut self) -> Result<(), Self::Error>;
  /// A JSON boolean literal.
  fn bool(&mut self, value: bool) -> Result<(), Self::Error>;
  /// A validated JSON number token in its original spelling.
  fn number(&mut self, raw: &str) -> Result<(), Self::Error>;
  /// A decoded JSON string value.
  fn string(&mut self, text: &str) -> Result<(), Self::Error>;
  /// An object member key, followed by the member value event.
  fn key(&mut self, key: &str) -> Result<(), Self::Error>;
  /// Start of a JSON array.
  fn array_start(&mut self) -> Result<(), Self::Error>;
  /// End of a JSON array.
  fn array_end(&mut self) -> Result<(), Self::Error>;
  /// Start of a JSON object.
  fn object_start(&mut self) -> Result<(), Self::Error>;
  /// End of a JSON object.
  fn object_end(&mut self) -> Result<(), Self::Error>;
}

/// Error returned by [`parse_json_with_depth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonParseError<E> {
  /// The input is not strict bounded JSON.
  Json(JsonbError),
  /// The visitor rejected an event.
  Visitor(E),
}

impl<E> From<JsonbError> for JsonParseError<E> {
  fn from(err: JsonbError) -> Self {
    Self::Json(err)
  }
}

/// Parses one complete UTF-8 JSON document up to `max_depth` nested containers.
pub fn parse_json_with_depth<V: JsonVisitor>(
  raw: &[u8],
  max_depth: usize,
  visitor: &mut V,
) -> Result<(), JsonParseError<V::Error>> {
  let mut parser = Parser::new(raw, max_depth);
  parser.parse_value(0, visitor)?;
  parser.skip_ws();
  if parser.pos != raw.len() {
    return Err(JsonbError::InvalidText("invalid jsonb text document").into());
  }
  Ok(())
}

/// Scans the top-level members of a JSON object in source order.
///
/// Each returned value is the exact JSON text of one member value, and the
/// input is validated with the same strict number, string, and depth rules as
/// JSONB text encoding.
pub fn json_object_member_li(raw: &str) -> Result<Vec<(String, &str)>, JsonbError> {
  json_object_member_li_with_depth(raw, MAX_JSON_DEPTH)
}

/// Scans the top-level members of a JSON object while enforcing `max_depth`.
pub fn json_object_member_li_with_depth(
  raw: &str,
  max_depth: usize,
) -> Result<Vec<(String, &str)>, JsonbError> {
  Parser::new(raw.as_bytes(), max_depth).parse_object_member()
}

struct Parser<'a> {
  bytes: &'a [u8],
  pos: usize,
  max_depth: usize,
}

impl<'a> Parser<'a> {
  const fn new(bytes: &'a [u8], max_depth: usize) -> Self {
    Self {
      bytes,
      pos: 0,
      max_depth,
    }
  }

  fn skip_ws(&mut self) {
    while self
      .bytes
      .get(self.pos)
      .is_some_and(|byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))
    {
      self.pos += 1;
    }
  }

  fn expect_word(&mut self, word: &[u8]) -> Result<(), JsonbError> {
    if self
      .bytes
      .get(self.pos..)
      .is_some_and(|rest| rest.starts_with(word))
    {
      self.pos += word.len();
      Ok(())
    } else {
      Err(JsonbError::InvalidText("invalid jsonb text document"))
    }
  }

  fn parse_value<V: JsonVisitor>(
    &mut self,
    depth: usize,
    visitor: &mut V,
  ) -> Result<(), JsonParseError<V::Error>> {
    self.skip_ws();
    match self.bytes.get(self.pos).copied() {
      Some(b'n') => {
        self.expect_word(b"null")?;
        visitor.null().map_err(JsonParseError::Visitor)
      }
      Some(b't') => {
        self.expect_word(b"true")?;
        visitor.bool(true).map_err(JsonParseError::Visitor)
      }
      Some(b'f') => {
        self.expect_word(b"false")?;
        visitor.bool(false).map_err(JsonParseError::Visitor)
      }
      Some(b'"') => {
        let text = self.parse_string()?;
        visitor.string(&text).map_err(JsonParseError::Visitor)
      }
      Some(b'[') => self.parse_array(depth, visitor),
      Some(b'{') => self.parse_object(depth, visitor),
      Some(b'-' | b'0'..=b'9') => {
        let raw = self.parse_number()?;
        visitor.number(raw).map_err(JsonParseError::Visitor)
      }
      _ => Err(JsonbError::InvalidText("invalid jsonb text document").into()),
    }
  }

  fn parse_array<V: JsonVisitor>(
    &mut self,
    depth: usize,
    visitor: &mut V,
  ) -> Result<(), JsonParseError<V::Error>> {
    if depth >= self.max_depth {
      return Err(JsonbError::DepthExceeded.into());
    }
    visitor.array_start().map_err(JsonParseError::Visitor)?;
    self.pos += 1;
    self.skip_ws();
    if self.bytes.get(self.pos) == Some(&b']') {
      self.pos += 1;
      visitor.array_end().map_err(JsonParseError::Visitor)?;
      return Ok(());
    }
    loop {
      self.parse_value(depth + 1, visitor)?;
      self.skip_ws();
      match self.bytes.get(self.pos).copied() {
        Some(b',') => self.pos += 1,
        Some(b']') => {
          self.pos += 1;
          visitor.array_end().map_err(JsonParseError::Visitor)?;
          return Ok(());
        }
        _ => return Err(JsonbError::InvalidText("invalid jsonb array").into()),
      }
    }
  }

  fn parse_object<V: JsonVisitor>(
    &mut self,
    depth: usize,
    visitor: &mut V,
  ) -> Result<(), JsonParseError<V::Error>> {
    if depth >= self.max_depth {
      return Err(JsonbError::DepthExceeded.into());
    }
    visitor.object_start().map_err(JsonParseError::Visitor)?;
    self.pos += 1;
    self.skip_ws();
    if self.bytes.get(self.pos) == Some(&b'}') {
      self.pos += 1;
      visitor.object_end().map_err(JsonParseError::Visitor)?;
      return Ok(());
    }
    loop {
      self.skip_ws();
      if self.bytes.get(self.pos) != Some(&b'"') {
        return Err(JsonbError::InvalidText("expected jsonb object key").into());
      }
      let key = self.parse_string()?;
      visitor.key(&key).map_err(JsonParseError::Visitor)?;
      self.skip_ws();
      if self.bytes.get(self.pos) != Some(&b':') {
        return Err(JsonbError::InvalidText("expected ':' in jsonb object").into());
      }
      self.pos += 1;
      self.parse_value(depth + 1, visitor)?;
      self.skip_ws();
      match self.bytes.get(self.pos).copied() {
        Some(b',') => self.pos += 1,
        Some(b'}') => {
          self.pos += 1;
          visitor.object_end().map_err(JsonParseError::Visitor)?;
          return Ok(());
        }
        _ => return Err(JsonbError::InvalidText("invalid jsonb object").into()),
      }
    }
  }

  fn parse_string(&mut self) -> Result<Cow<'a, str>, JsonbError> {
    if self.bytes.get(self.pos) != Some(&b'"') {
      return Err(JsonbError::InvalidText("expected jsonb string"));
    }
    let bytes = self.bytes;
    self.pos += 1;
    let content_start = self.pos;
    let mut out: Option<String> = None;
    let mut chunk_start = content_start;
    loop {
      let byte = *self
        .bytes
        .get(self.pos)
        .ok_or(JsonbError::InvalidText("unterminated jsonb string"))?;
      if byte < 0x20 {
        return Err(JsonbError::InvalidText("unescaped control character"));
      }
      if byte == b'"' {
        let end = self.pos;
        self.pos += 1;
        if let Some(mut out) = out {
          self.push_text(&mut out, chunk_start, end)?;
          return Ok(Cow::Owned(out));
        }
        let slice = bytes
          .get(content_start..end)
          .ok_or(JsonbError::InvalidText("unterminated jsonb string"))?;
        let text =
          from_utf8(slice).map_err(|_| JsonbError::InvalidText("invalid utf-8 in jsonb string"))?;
        return Ok(Cow::Borrowed(text));
      }
      if byte == b'\\' {
        let out = out.get_or_insert_with(String::new);
        self.push_text(out, chunk_start, self.pos)?;
        self.pos += 1;
        let esc = *self
          .bytes
          .get(self.pos)
          .ok_or(JsonbError::InvalidText("unterminated jsonb escape"))?;
        self.pos += 1;
        match esc {
          b'"' => out.push('"'),
          b'\\' => out.push('\\'),
          b'/' => out.push('/'),
          b'b' => out.push('\u{0008}'),
          b'f' => out.push('\u{000c}'),
          b'n' => out.push('\n'),
          b'r' => out.push('\r'),
          b't' => out.push('\t'),
          b'u' => self.push_unicode_escape(out)?,
          _ => return Err(JsonbError::InvalidText("invalid jsonb escape")),
        }
        chunk_start = self.pos;
        continue;
      }
      self.pos += 1;
    }
  }

  fn push_text(&self, out: &mut String, start: usize, end: usize) -> Result<(), JsonbError> {
    if start == end {
      return Ok(());
    }
    let text = self
      .bytes
      .get(start..end)
      .and_then(|slice| from_utf8(slice).ok())
      .ok_or(JsonbError::InvalidText("invalid utf-8 in jsonb string"))?;
    out.push_str(text);
    Ok(())
  }

  fn push_unicode_escape(&mut self, out: &mut String) -> Result<(), JsonbError> {
    let first = self.read_hex4()?;
    let ch = if (0xd800..=0xdbff).contains(&first) {
      let Some(prefix_end) = self.pos.checked_add(2) else {
        return Err(JsonbError::InvalidText("unpaired jsonb utf-16 surrogate"));
      };
      if self.bytes.get(self.pos..prefix_end) != Some(b"\\u") {
        return Err(JsonbError::InvalidText("unpaired jsonb utf-16 surrogate"));
      }
      self.pos = prefix_end;
      let second = self.read_hex4()?;
      if !(0xdc00..=0xdfff).contains(&second) {
        return Err(JsonbError::InvalidText("invalid jsonb utf-16 surrogate"));
      }
      combine_utf16_surrogate(first, second)
        .ok_or(JsonbError::InvalidText("invalid jsonb unicode codepoint"))?
    } else if (0xdc00..=0xdfff).contains(&first) {
      return Err(JsonbError::InvalidText("unpaired jsonb utf-16 surrogate"));
    } else {
      char::from_u32(u32::from(first))
        .ok_or(JsonbError::InvalidText("unpaired jsonb utf-16 surrogate"))?
    };
    out.push(ch);
    Ok(())
  }

  fn read_hex4(&mut self) -> Result<u16, JsonbError> {
    let raw = self.bytes;
    let mut pos = self.pos;
    let code =
      decode_hex4(raw, &mut pos).ok_or(JsonbError::InvalidText("invalid jsonb unicode escape"))?;
    self.pos = pos;
    Ok(code)
  }

  fn parse_number(&mut self) -> Result<&'a str, JsonbError> {
    let bytes = self.bytes;
    let start = self.pos;
    while self
      .bytes
      .get(self.pos)
      .is_some_and(|&byte| matches!(byte, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'))
    {
      self.pos += 1;
    }
    let raw = bytes
      .get(start..self.pos)
      .ok_or(JsonbError::InvalidText("invalid jsonb number"))?;
    if !is_json_number(raw) {
      return Err(JsonbError::InvalidText("invalid jsonb number"));
    }
    from_utf8(raw).map_err(|_| JsonbError::InvalidText("invalid jsonb number"))
  }

  fn text(&self, start: usize, end: usize) -> Result<&'a str, JsonbError> {
    let bytes = self.bytes;
    bytes
      .get(start..end)
      .and_then(|slice| from_utf8(slice).ok())
      .ok_or(JsonbError::InvalidText("invalid jsonb text document"))
  }

  fn parse_object_member(&mut self) -> Result<Vec<(String, &'a str)>, JsonbError> {
    self.skip_ws();
    if self.bytes.get(self.pos) != Some(&b'{') {
      return Err(JsonbError::InvalidText("expected json object"));
    }
    if self.max_depth == 0 {
      return Err(JsonbError::DepthExceeded);
    }
    self.pos += 1;
    let mut out = Vec::new();
    self.skip_ws();
    if self.bytes.get(self.pos) == Some(&b'}') {
      self.pos += 1;
    } else {
      loop {
        self.skip_ws();
        if self.bytes.get(self.pos) != Some(&b'"') {
          return Err(JsonbError::InvalidText("expected jsonb object key"));
        }
        let key = self.parse_string()?.into_owned();
        self.skip_ws();
        if self.bytes.get(self.pos) != Some(&b':') {
          return Err(JsonbError::InvalidText("expected ':' in jsonb object"));
        }
        self.pos += 1;
        self.skip_ws();
        let start = self.pos;
        self
          .parse_value(1, &mut SkipVisitor)
          .map_err(|err| match err {
            JsonParseError::Json(err) | JsonParseError::Visitor(err) => err,
          })?;
        let literal = self.text(start, self.pos)?;
        out.push((key, literal));
        self.skip_ws();
        match self.bytes.get(self.pos).copied() {
          Some(b',') => self.pos += 1,
          Some(b'}') => {
            self.pos += 1;
            break;
          }
          _ => return Err(JsonbError::InvalidText("invalid jsonb object")),
        }
      }
    }
    self.skip_ws();
    if self.pos != self.bytes.len() {
      return Err(JsonbError::InvalidText("invalid jsonb text document"));
    }
    Ok(out)
  }
}

/// Validates one nested value without retaining it.
struct SkipVisitor;

impl JsonVisitor for SkipVisitor {
  type Error = JsonbError;

  fn null(&mut self) -> Result<(), JsonbError> {
    Ok(())
  }

  fn bool(&mut self, _value: bool) -> Result<(), JsonbError> {
    Ok(())
  }

  fn number(&mut self, _raw: &str) -> Result<(), JsonbError> {
    Ok(())
  }

  fn string(&mut self, _text: &str) -> Result<(), JsonbError> {
    Ok(())
  }

  fn key(&mut self, _key: &str) -> Result<(), JsonbError> {
    Ok(())
  }

  fn array_start(&mut self) -> Result<(), JsonbError> {
    Ok(())
  }

  fn array_end(&mut self) -> Result<(), JsonbError> {
    Ok(())
  }

  fn object_start(&mut self) -> Result<(), JsonbError> {
    Ok(())
  }

  fn object_end(&mut self) -> Result<(), JsonbError> {
    Ok(())
  }
}
