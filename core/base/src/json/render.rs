//! Canonical JSON text rendering shared by documents, containers and values.

use core::str::from_utf8;

use hipstr::LocalHipByt;
use itoa::Buffer;

use super::{
  JSONB_BIN_MAGIC, JsonbDoc, KIND_ARRAY, KIND_OBJECT, KIND_SCALAR, KIND_SHIFT, OFF_MASK,
  TAG_CONTAINER, TAG_FALSE, TAG_INT64, TAG_NULL, TAG_NUMBER, TAG_SHIFT, TAG_STRING, TAG_TRUE,
  escape::{JsonSink, write_escaped_json_str},
  num_cmp::write_canonical_decimal_text,
  order::val_to_numeric,
  reader::{JsonbContainer, JsonbRef, JsonbValRef},
};

impl JsonbRef<'_> {
  /// Formats the document as canonical UTF-8 JSON text into a byte buffer.
  #[inline]
  pub fn write_json(&self, out: &mut Vec<u8>) {
    self.container().write_json(out);
  }

  /// Formats the document as canonical UTF-8 JSON text into a `String`.
  #[inline]
  pub fn write_json_string(&self, out: &mut String) {
    self.container().write_json_string(out);
  }

  /// Writes the canonical equality key form of this document.
  ///
  /// Byte equality of this form matches [`Ord`] on JSONB values: every number
  /// is normalized through `SqlDecimal` (so `1` and `1.0` share one key) and
  /// object keys are already stored in canonical order. The form is not
  /// order-preserving and must never back range or sort pushdown.
  #[inline]
  pub(crate) fn write_canonical_json(&self, out: &mut Vec<u8>) {
    self.container().write_canonical_json(out);
  }

  /// Writes the canonical equality key form of this document.
  ///
  /// The bytes are injective for comparison-equal documents and never
  /// order-preserving, so index equality probes and uniqueness checks may use
  /// them but range and sort paths must keep the ordered encoding.
  #[inline]
  pub fn write_canonical_key(&self, out: &mut Vec<u8>) {
    self.write_canonical_json(out);
  }
}

impl JsonbContainer<'_> {
  /// Formats the container as canonical UTF-8 JSON text into a byte buffer.
  #[inline]
  pub fn write_json(&self, out: &mut Vec<u8>) {
    self.write_json_sink(out);
  }

  /// Formats the container as canonical UTF-8 JSON text into a `String`.
  #[inline]
  pub fn write_json_string(&self, out: &mut String) {
    self.write_json_sink(out);
  }

  pub(super) fn write_json_sink(&self, out: &mut impl JsonSink) {
    let (kind_tag, count) = self.header();
    match kind_tag {
      KIND_SCALAR => {
        if let Some(val) = self.scalar_val() {
          val.write_json_sink(out);
        }
      }
      KIND_ARRAY => {
        out.push_ascii(b'[');
        for idx in 0..count {
          if idx != 0 {
            out.push_ascii(b',');
          }
          if let Some(item) = self.entry(idx) {
            item.write_json_sink(out);
          }
        }
        out.push_ascii(b']');
      }
      KIND_OBJECT => {
        out.push_ascii(b'{');
        for idx in 0..count {
          if idx != 0 {
            out.push_ascii(b',');
          }
          if let Some((key, val)) = self.object_pair(idx) {
            write_escaped_json_str(key, out);
            out.push_ascii(b':');
            val.write_json_sink(out);
          }
        }
        out.push_ascii(b'}');
      }
      _ => {}
    }
  }

  /// Writes a canonical byte form whose equality matches [`Ord`].
  ///
  /// Numbers are normalized through `SqlDecimal`, so `1` and `1.0` share one
  /// key. Used by array containment hash sets.
  pub(crate) fn write_canonical_json(&self, out: &mut Vec<u8>) {
    let (kind_tag, count) = self.header();
    match kind_tag {
      KIND_SCALAR => {
        if let Some(val) = self.scalar_val() {
          val.write_canonical_json(out);
        }
      }
      KIND_ARRAY => {
        out.push(b'[');
        for idx in 0..count {
          if idx != 0 {
            out.push(b',');
          }
          if let Some(item) = self.entry(idx) {
            item.write_canonical_json(out);
          }
        }
        out.push(b']');
      }
      KIND_OBJECT => {
        out.push(b'{');
        for idx in 0..count {
          if idx != 0 {
            out.push(b',');
          }
          if let Some((key, val)) = self.object_pair(idx) {
            write_escaped_json_str(key, out);
            out.push(b':');
            val.write_canonical_json(out);
          }
        }
        out.push(b'}');
      }
      _ => {}
    }
  }
}

impl JsonbValRef<'_> {
  /// Appends PostgreSQL `->>` / `#>>` text form to `out`.
  ///
  /// Returns `false` when the value is JSON `null` (which maps to SQL `NULL`).
  pub fn write_text(&self, out: &mut Vec<u8>) -> bool {
    match self.tag {
      TAG_NULL => return false,
      TAG_STRING => out.extend_from_slice(self.data),
      _ => self.write_json(out),
    }
    true
  }

  /// Builds a standalone owned document for `->` / `#>`.
  ///
  /// The bytes are produced by the validated reader, so they need no second
  /// structural validation.
  pub fn to_doc(&self) -> JsonbDoc {
    let mut out = Vec::with_capacity(self.data.len().saturating_add(9));
    self.write_root_bin(&mut out);
    JsonbDoc::from_validated(LocalHipByt::from(out))
  }

  /// Writes a standalone root binary document into `out` and borrows it back.
  ///
  /// This is the controlled constructor for a [`JsonbRef`] over caller-owned
  /// storage: the bytes come from this already validated value, so the view
  /// needs no second structural validation.
  pub fn write_root_bin_ref<'a>(&self, out: &'a mut Vec<u8>) -> JsonbRef<'a> {
    self.write_root_bin(out);
    JsonbRef::from_doc_validated(out.as_slice())
  }

  /// Writes a standalone root binary `[JSONB_BIN_MAGIC, ...]` document for `->` / `#>`.
  pub fn write_root_bin(&self, out: &mut Vec<u8>) {
    out.push(JSONB_BIN_MAGIC);
    if self.tag == TAG_CONTAINER {
      out.extend_from_slice(self.data);
      return;
    }
    let header = (KIND_SCALAR << KIND_SHIFT) | 1;
    let entry = (self.tag << TAG_SHIFT) | (self.data.len() as u32 & OFF_MASK);
    out.extend_from_slice(&header.to_le_bytes());
    out.extend_from_slice(&entry.to_le_bytes());
    out.extend_from_slice(self.data);
  }

  /// Formats this value as canonical JSON UTF-8 text into a byte buffer.
  #[inline]
  pub fn write_json(&self, out: &mut Vec<u8>) {
    self.write_json_sink(out);
  }

  /// Formats this value as canonical JSON UTF-8 text into a `String`.
  #[inline]
  pub fn write_json_string(&self, out: &mut String) {
    self.write_json_sink(out);
  }

  pub(super) fn write_json_sink(&self, out: &mut impl JsonSink) {
    match self.tag {
      TAG_NULL => out.push_str_slice("null"),
      TAG_FALSE => out.push_str_slice("false"),
      TAG_TRUE => out.push_str_slice("true"),
      TAG_INT64 => {
        if let Some(val) = self.as_i64() {
          out.push_str_slice(Buffer::new().format(val));
        }
      }
      TAG_NUMBER => out.push_ascii_bytes(self.data),
      TAG_STRING => {
        if let Ok(text) = from_utf8(self.data) {
          write_escaped_json_str(text, out);
        }
      }
      TAG_CONTAINER => JsonbContainer::from_validated(self.data).write_json_sink(out),
      _ => {}
    }
  }

  /// Writes the canonical equality key form of this value.
  pub(crate) fn write_canonical_json(&self, out: &mut Vec<u8>) {
    match self.tag {
      TAG_NULL => out.extend_from_slice(b"null"),
      TAG_FALSE => out.extend_from_slice(b"false"),
      TAG_TRUE => out.extend_from_slice(b"true"),
      TAG_INT64 | TAG_NUMBER => {
        if let Some(value) = val_to_numeric(*self) {
          value.write_canonical_bytes(out);
        } else {
          write_canonical_decimal_text(self.data, out);
        }
      }
      TAG_STRING => {
        if let Ok(text) = from_utf8(self.data) {
          write_escaped_json_str(text, out);
        }
      }
      TAG_CONTAINER => JsonbContainer::from_validated(self.data).write_canonical_json(out),
      _ => {}
    }
  }
}
