//! Canonical JSON text rendering and canonical equality key serialization.

use core::str::from_utf8;

use hipstr::LocalHipByt;
use itoa::Buffer;

use crate::{
  JSONB_BIN_MAGIC, JsonbDoc, JsonbError, KIND_ARRAY, KIND_OBJECT, KIND_SCALAR, KIND_SHIFT,
  MAX_JSON_DEPTH, MAX_TRAVERSAL_DEPTH, TAG_CONTAINER, TAG_FALSE, TAG_INT64, TAG_NULL, TAG_NUMBER,
  TAG_STRING, TAG_TRUE,
  build::encode_jentry,
  escape::{JsonSink, write_escaped_json_sink},
  num_cmp::write_canonical_decimal_text,
  reader::{JsonbContainer, JsonbRef, JsonbValRef},
};

/// Validates untrusted binary JSONB bytes and renders canonical JSON text.
///
/// Enforces magic byte, structural integrity, UTF-8 validity, and
/// [`MAX_JSON_DEPTH`] without truncating or swallowing errors.
pub fn render_raw_to_string(raw: &[u8]) -> Result<String, JsonbError> {
  render_raw_to_string_with_depth(raw, MAX_JSON_DEPTH)
}

/// Validates untrusted binary JSONB bytes and renders canonical JSON text up to `max_depth`.
pub fn render_raw_to_string_with_depth(raw: &[u8], max_depth: usize) -> Result<String, JsonbError> {
  let view = JsonbRef::try_from_bytes_with_depth(raw, max_depth)?;
  view.try_to_json_string_with_depth(max_depth)
}

impl JsonbRef<'_> {
  /// Formats the document as canonical UTF-8 JSON text into a byte buffer.
  ///
  /// Rolls back `out` to its prior length if rendering fails.
  #[inline]
  pub fn write_json(&self, out: &mut Vec<u8>) -> Result<(), JsonbError> {
    self.container().write_json(out)
  }

  /// Formats the document as canonical UTF-8 JSON text into a `String`.
  ///
  /// Rolls back `out` to its prior length if rendering fails.
  #[inline]
  pub fn write_json_string(&self, out: &mut String) -> Result<(), JsonbError> {
    self.container().write_json_string(out)
  }

  /// Formats the document into a byte buffer while enforcing [`MAX_JSON_DEPTH`]
  /// and container integrity.
  #[inline]
  pub fn try_write_json(&self, out: &mut Vec<u8>) -> Result<(), JsonbError> {
    self.try_write_json_with_depth(out, MAX_JSON_DEPTH)
  }

  /// Formats the document into a byte buffer while enforcing `max_depth`
  /// and container integrity.
  #[inline]
  pub fn try_write_json_with_depth(
    &self,
    out: &mut Vec<u8>,
    max_depth: usize,
  ) -> Result<(), JsonbError> {
    self.container().try_write_json_with_depth(out, max_depth)
  }

  /// Formats the document into a `String` while enforcing [`MAX_JSON_DEPTH`]
  /// and container integrity.
  #[inline]
  pub fn try_write_json_string(&self, out: &mut String) -> Result<(), JsonbError> {
    self.try_write_json_string_with_depth(out, MAX_JSON_DEPTH)
  }

  /// Formats the document into a `String` while enforcing `max_depth`
  /// and container integrity.
  #[inline]
  pub fn try_write_json_string_with_depth(
    &self,
    out: &mut String,
    max_depth: usize,
  ) -> Result<(), JsonbError> {
    self
      .container()
      .try_write_json_string_with_depth(out, max_depth)
  }

  /// Formats the document into a new canonical JSON `String`, propagating errors.
  pub fn try_to_json_string(&self) -> Result<String, JsonbError> {
    self.try_to_json_string_with_depth(MAX_JSON_DEPTH)
  }

  /// Formats the document into a new canonical JSON `String` while enforcing `max_depth`.
  pub fn try_to_json_string_with_depth(&self, max_depth: usize) -> Result<String, JsonbError> {
    let mut out = String::with_capacity(self.as_bytes().len());
    self.try_write_json_string_with_depth(&mut out, max_depth)?;
    Ok(out)
  }

  /// Writes the canonical equality key form of this document.
  ///
  /// Byte equality of this form matches [`Ord`] on JSONB values: every number
  /// is normalized to canonical decimal text (so `1` and `1.0` share one key)
  /// and object keys are already stored in canonical order. The form is not
  /// order-preserving and must never back range or sort pushdown.
  #[inline]
  pub fn write_canonical_key(&self, out: &mut Vec<u8>) -> Result<(), JsonbError> {
    let saved = out.len();
    let res = self.container().write_canonical_json(out, 0);
    if res.is_err() {
      out.truncate(saved);
    }
    res
  }
}

impl JsonbContainer<'_> {
  /// Formats the container as canonical UTF-8 JSON text into a byte buffer.
  #[inline]
  pub fn write_json(&self, out: &mut Vec<u8>) -> Result<(), JsonbError> {
    self.try_write_json(out)
  }

  /// Formats the container as canonical UTF-8 JSON text into a `String`.
  #[inline]
  pub fn write_json_string(&self, out: &mut String) -> Result<(), JsonbError> {
    self.try_write_json_string(out)
  }

  /// Formats the container into a byte buffer while enforcing [`MAX_JSON_DEPTH`].
  #[inline]
  pub fn try_write_json(&self, out: &mut Vec<u8>) -> Result<(), JsonbError> {
    self.try_write_json_with_depth(out, MAX_JSON_DEPTH)
  }

  /// Formats the container into a byte buffer while enforcing `max_depth`.
  #[inline]
  pub fn try_write_json_with_depth(
    &self,
    out: &mut Vec<u8>,
    max_depth: usize,
  ) -> Result<(), JsonbError> {
    let saved = out.len();
    let res = self.try_write_json_sink(out, 0, max_depth);
    if res.is_err() {
      out.truncate(saved);
    }
    res
  }

  /// Formats the container into a `String` while enforcing [`MAX_JSON_DEPTH`].
  #[inline]
  pub fn try_write_json_string(&self, out: &mut String) -> Result<(), JsonbError> {
    self.try_write_json_string_with_depth(out, MAX_JSON_DEPTH)
  }

  /// Formats the container into a `String` while enforcing `max_depth`.
  #[inline]
  pub fn try_write_json_string_with_depth(
    &self,
    out: &mut String,
    max_depth: usize,
  ) -> Result<(), JsonbError> {
    let saved = out.len();
    let res = self.try_write_json_sink(out, 0, max_depth);
    if res.is_err() {
      out.truncate(saved);
    }
    res
  }

  pub(crate) fn try_write_json_sink(
    &self,
    out: &mut impl JsonSink,
    depth: usize,
    max_depth: usize,
  ) -> Result<(), JsonbError> {
    if depth >= max_depth {
      return Err(JsonbError::DepthExceeded);
    }
    let (kind_tag, count) = self.header();
    match kind_tag {
      KIND_SCALAR => {
        let val = self
          .scalar_val()
          .ok_or(JsonbError::InvalidBinary("missing scalar entry"))?;
        val.try_write_json_sink(out, depth, max_depth)
      }
      KIND_ARRAY => {
        out.push_ascii(b'[');
        for idx in 0..count {
          if idx != 0 {
            out.push_ascii(b',');
          }
          let item = self
            .entry(idx)
            .ok_or(JsonbError::InvalidBinary("truncated array entry"))?;
          item.try_write_json_sink(out, depth + 1, max_depth)?;
        }
        out.push_ascii(b']');
        Ok(())
      }
      KIND_OBJECT => {
        out.push_ascii(b'{');
        for idx in 0..count {
          if idx != 0 {
            out.push_ascii(b',');
          }
          let (key, val) = self.object_pair(idx).ok_or(JsonbError::InvalidBinary(
            "truncated or invalid object pair",
          ))?;
          write_escaped_json_sink(key, out);
          out.push_ascii(b':');
          val.try_write_json_sink(out, depth + 1, max_depth)?;
        }
        out.push_ascii(b'}');
        Ok(())
      }
      _ => Err(JsonbError::InvalidBinary("unknown container kind")),
    }
  }

  /// Writes a canonical byte form whose equality matches [`Ord`].
  pub(crate) fn write_canonical_json(
    &self,
    out: &mut Vec<u8>,
    depth: usize,
  ) -> Result<(), JsonbError> {
    if depth >= MAX_TRAVERSAL_DEPTH {
      return Err(JsonbError::DepthExceeded);
    }
    let (kind_tag, count) = self.header();
    match kind_tag {
      KIND_SCALAR => {
        let val = self
          .scalar_val()
          .ok_or(JsonbError::InvalidBinary("missing scalar entry"))?;
        val.write_canonical_json(out, depth)
      }
      KIND_ARRAY => {
        out.push(b'[');
        for idx in 0..count {
          if idx != 0 {
            out.push(b',');
          }
          let item = self
            .entry(idx)
            .ok_or(JsonbError::InvalidBinary("truncated array entry"))?;
          item.write_canonical_json(out, depth + 1)?;
        }
        out.push(b']');
        Ok(())
      }
      KIND_OBJECT => {
        out.push(b'{');
        for idx in 0..count {
          if idx != 0 {
            out.push(b',');
          }
          let (key, val) = self.object_pair(idx).ok_or(JsonbError::InvalidBinary(
            "truncated or invalid object pair",
          ))?;
          write_escaped_json_sink(key, out);
          out.push(b':');
          val.write_canonical_json(out, depth + 1)?;
        }
        out.push(b'}');
        Ok(())
      }
      _ => Err(JsonbError::InvalidBinary("unknown container kind")),
    }
  }
}

impl JsonbValRef<'_> {
  /// Appends `->>` / `#>>` text form to `out`.
  ///
  /// Returns `Ok(false)` when the value is JSON `null`. Rolls back `out` on error.
  pub fn write_text(&self, out: &mut Vec<u8>) -> Result<bool, JsonbError> {
    match self.tag {
      TAG_NULL => return Ok(false),
      TAG_STRING => out.extend_from_slice(self.data),
      _ => self.write_json(out)?,
    }
    Ok(true)
  }

  /// Builds a standalone owned document for `->` / `#>`.
  ///
  /// The bytes are produced by the validated reader, so they need no second
  /// structural validation.
  pub fn to_doc(&self) -> Result<JsonbDoc, JsonbError> {
    let mut out = Vec::with_capacity(self.data.len().saturating_add(9));
    self.write_root_bin(&mut out)?;
    Ok(JsonbDoc::from_validated(LocalHipByt::from(out)))
  }

  /// Appends a standalone root binary document into `out` and borrows only the
  /// newly written slice back.
  ///
  /// Any pre-existing prefix bytes in `out` remain untouched and outside the
  /// returned [`JsonbRef`].
  pub fn write_root_bin_ref<'a>(&self, out: &'a mut Vec<u8>) -> Result<JsonbRef<'a>, JsonbError> {
    let start = out.len();
    self.write_root_bin(out)?;
    Ok(JsonbRef::from_doc_validated(&out[start..]))
  }

  /// Appends a standalone root binary `[JSONB_BIN_MAGIC, ...]` document for `->` / `#>`.
  pub fn write_root_bin(&self, out: &mut Vec<u8>) -> Result<(), JsonbError> {
    if self.tag == TAG_CONTAINER {
      out.push(JSONB_BIN_MAGIC);
      out.extend_from_slice(self.data);
      return Ok(());
    }
    let header = (KIND_SCALAR << KIND_SHIFT) | 1;
    let entry = encode_jentry(self.entry_tag(), self.data.len())?;
    out.push(JSONB_BIN_MAGIC);
    out.extend_from_slice(&header.to_le_bytes());
    out.extend_from_slice(&entry.to_le_bytes());
    out.extend_from_slice(self.data);
    Ok(())
  }

  /// Formats this value as canonical JSON UTF-8 text into a byte buffer.
  #[inline]
  pub fn write_json(&self, out: &mut Vec<u8>) -> Result<(), JsonbError> {
    self.try_write_json(out)
  }

  /// Formats this value as canonical JSON UTF-8 text into a `String`.
  #[inline]
  pub fn write_json_string(&self, out: &mut String) -> Result<(), JsonbError> {
    self.try_write_json_string(out)
  }

  /// Formats this value into a byte buffer while enforcing [`MAX_JSON_DEPTH`].
  #[inline]
  pub fn try_write_json(&self, out: &mut Vec<u8>) -> Result<(), JsonbError> {
    self.try_write_json_with_depth(out, MAX_JSON_DEPTH)
  }

  /// Formats this value into a byte buffer while enforcing `max_depth`.
  #[inline]
  pub fn try_write_json_with_depth(
    &self,
    out: &mut Vec<u8>,
    max_depth: usize,
  ) -> Result<(), JsonbError> {
    let saved = out.len();
    let res = self.try_write_json_sink(out, 0, max_depth);
    if res.is_err() {
      out.truncate(saved);
    }
    res
  }

  /// Formats this value into a `String` while enforcing [`MAX_JSON_DEPTH`].
  #[inline]
  pub fn try_write_json_string(&self, out: &mut String) -> Result<(), JsonbError> {
    self.try_write_json_string_with_depth(out, MAX_JSON_DEPTH)
  }

  /// Formats this value into a `String` while enforcing `max_depth`.
  #[inline]
  pub fn try_write_json_string_with_depth(
    &self,
    out: &mut String,
    max_depth: usize,
  ) -> Result<(), JsonbError> {
    let saved = out.len();
    let res = self.try_write_json_sink(out, 0, max_depth);
    if res.is_err() {
      out.truncate(saved);
    }
    res
  }

  pub(crate) fn try_write_json_sink(
    &self,
    out: &mut impl JsonSink,
    depth: usize,
    max_depth: usize,
  ) -> Result<(), JsonbError> {
    if depth > max_depth {
      return Err(JsonbError::DepthExceeded);
    }
    match self.tag {
      TAG_NULL => out.push_str_slice("null"),
      TAG_FALSE => out.push_str_slice("false"),
      TAG_TRUE => out.push_str_slice("true"),
      TAG_INT64 => {
        let val = self
          .as_i64()
          .ok_or(JsonbError::InvalidBinary("int64 entry must be 8 bytes"))?;
        out.push_str_slice(Buffer::new().format(val));
      }
      TAG_NUMBER => out.push_ascii_bytes(self.data),
      TAG_STRING => {
        let text = from_utf8(self.data)
          .map_err(|_| JsonbError::InvalidBinary("invalid utf-8 in string entry"))?;
        write_escaped_json_sink(text, out);
      }
      TAG_CONTAINER => {
        JsonbContainer::from_validated(self.data).try_write_json_sink(out, depth, max_depth)?
      }
      _ => return Err(JsonbError::InvalidBinary("unknown jentry tag")),
    }
    Ok(())
  }

  /// Writes the canonical equality key form of this value.
  pub(crate) fn write_canonical_json(
    &self,
    out: &mut Vec<u8>,
    depth: usize,
  ) -> Result<(), JsonbError> {
    if depth > MAX_TRAVERSAL_DEPTH {
      return Err(JsonbError::DepthExceeded);
    }
    match self.tag {
      TAG_NULL => out.extend_from_slice(b"null"),
      TAG_FALSE => out.extend_from_slice(b"false"),
      TAG_TRUE => out.extend_from_slice(b"true"),
      TAG_INT64 => {
        let val = self
          .as_i64()
          .ok_or(JsonbError::InvalidBinary("int64 entry must be 8 bytes"))?;
        write_canonical_decimal_text(Buffer::new().format(val).as_bytes(), out);
      }
      TAG_NUMBER => write_canonical_decimal_text(self.data, out),
      TAG_STRING => {
        let text = from_utf8(self.data)
          .map_err(|_| JsonbError::InvalidBinary("invalid utf-8 in string entry"))?;
        write_escaped_json_sink(text, out);
      }
      TAG_CONTAINER => {
        JsonbContainer::from_validated(self.data).write_canonical_json(out, depth)?;
      }
      _ => return Err(JsonbError::InvalidBinary("unknown jentry tag")),
    }
    Ok(())
  }
}
