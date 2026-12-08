//! Indexed binary JSONB container with `O(log K)` key lookup and `O(1)` array indexing.
//!
//! Documents start with `JSONB_BIN_MAGIC` (`0x01`) followed by a recursive container
//! block compatible with zero-copy slicing:
//! - Header (`u32_le`): top 2 bits = kind (`1` Array, `2` Object, `3` Scalar), low 30 bits = entry count.
//! - `JEntry` table (`u32_le` per entry): top 3 bits = tag (`Null=0`, `False=1`, `True=2`,
//!   `Int64=3`, `Number=4`, `String=5`, `Container=6`), low 29 bits = cumulative payload end offset.
//! - Payload: contiguous bytes (object keys sorted by `(len, bytes)`, then object values, then payload).

mod build;
mod encode;
mod escape;
mod mutate;
mod num_cmp;
mod reader;
mod validate;

use core::cmp::Ordering;

pub use build::{jsonb_build_array, jsonb_build_object, jsonb_from_datum, write_datum_json};
use hipstr::LocalHipByt;
pub use mutate::{jsonb_insert, jsonb_set, jsonb_strip_nulls};
pub use reader::{JsonbRef, JsonbValRef};
use sonic_rs::{Value, from_slice};

use crate::error::Error;

/// Leading magic byte distinguishing indexed binary JSONB from raw UTF-8 JSON text.
///
/// Valid UTF-8 JSON documents cannot start with `0x01`.
pub(crate) const JSONB_BIN_MAGIC: u8 = 0x01;

pub(crate) const KIND_SHIFT: u32 = 30;
pub(crate) const COUNT_MASK: u32 = (1 << 30) - 1;
pub(crate) const KIND_ARRAY: u32 = 1;
pub(crate) const KIND_OBJECT: u32 = 2;
pub(crate) const KIND_SCALAR: u32 = 3;

pub(crate) const TAG_SHIFT: u32 = 29;
pub(crate) const OFF_MASK: u32 = (1 << 29) - 1;
pub(crate) const TAG_NULL: u32 = 0;
pub(crate) const TAG_FALSE: u32 = 1;
pub(crate) const TAG_TRUE: u32 = 2;
pub(crate) const TAG_INT64: u32 = 3;
pub(crate) const TAG_NUMBER: u32 = 4;
pub(crate) const TAG_STRING: u32 = 5;
pub(crate) const TAG_CONTAINER: u32 = 6;

/// JSON value classification matching PostgreSQL `jsonb_typeof`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonbKind {
  /// JSON object `{ ... }`.
  Object,
  /// JSON array `[ ... ]`.
  Array,
  /// JSON string `"..."`.
  String,
  /// JSON number.
  Number,
  /// JSON boolean `true` or `false`.
  Bool,
  /// JSON `null`.
  Null,
}

impl JsonbKind {
  /// Engine-neutral JSON type name, matching `jsonb_typeof` in SQL engines.
  #[inline]
  pub const fn type_name(self) -> &'static str {
    match self {
      Self::Object => "object",
      Self::Array => "array",
      Self::String => "string",
      Self::Number => "number",
      Self::Bool => "boolean",
      Self::Null => "null",
    }
  }
}

/// Owned indexed binary JSONB document stored in one contiguous byte buffer.
#[derive(Debug, Clone)]
pub struct JsonbDoc(LocalHipByt<'static>);

impl PartialEq for JsonbDoc {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.as_ref() == other.as_ref()
  }
}

impl Eq for JsonbDoc {}

impl PartialOrd for JsonbDoc {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for JsonbDoc {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    self.as_ref().cmp(&other.as_ref())
  }
}

impl JsonbDoc {
  /// Parses untrusted UTF-8 JSON text and encodes it into indexed binary JSONB.
  ///
  /// A leading `JSONB_BIN_MAGIC` is not accepted here: client text must never
  /// be treated as an internal binary container. Use [`Self::from_raw_bytes`]
  /// for already validated binary payloads.
  pub fn from_json_bytes(raw: &[u8]) -> Result<Self, Error> {
    let parsed: Value =
      from_slice(raw).map_err(|_| Error::InvalidText("invalid jsonb text document"))?;
    let mut out = Vec::with_capacity(raw.len().saturating_add(16));
    out.push(JSONB_BIN_MAGIC);
    encode::encode_value(&parsed, &mut out, 0)?;
    Ok(Self(LocalHipByt::from(out)))
  }

  /// Parses a JSON string into an indexed binary JSONB document.
  #[inline]
  pub fn from_json_str(raw: &str) -> Result<Self, Error> {
    Self::from_json_bytes(raw.as_bytes())
  }

  /// Wraps an already encoded binary JSONB buffer after validating it.
  #[inline]
  pub fn from_raw_bytes(raw: LocalHipByt<'static>) -> Option<Self> {
    JsonbRef::from_bytes(raw.as_slice())?;
    Some(Self(raw))
  }

  /// Wraps an owned byte buffer after validating it.
  #[inline]
  pub fn from_vec(raw: Vec<u8>) -> Option<Self> {
    Self::from_raw_bytes(LocalHipByt::from(raw))
  }

  /// Borrows a zero-copy reader over this document.
  #[inline]
  pub fn as_ref(&self) -> JsonbRef<'_> {
    JsonbRef::from_validated(&self.0.as_slice()[1..])
  }

  /// Borrows the complete binary representation including `JSONB_BIN_MAGIC`.
  #[inline]
  pub fn as_bytes(&self) -> &[u8] {
    self.0.as_slice()
  }

  /// Consumes this document into its backing byte buffer.
  #[inline]
  pub fn into_bytes(self) -> LocalHipByt<'static> {
    self.0
  }

  /// Formats the document as canonical UTF-8 JSON text.
  pub fn to_json_string(&self) -> String {
    let mut out = Vec::with_capacity(self.0.len());
    self.as_ref().write_json(&mut out);
    String::from_utf8(out).unwrap_or_default()
  }

  /// Encodes an already parsed JSON value into the indexed binary representation.
  pub fn from_value(value: &Value) -> Result<Self, Error> {
    let mut out = Vec::with_capacity(64);
    out.push(JSONB_BIN_MAGIC);
    encode::encode_value(value, &mut out, 0)?;
    Ok(Self(LocalHipByt::from(out)))
  }

  /// Wraps a payload that the caller already validated.
  #[inline]
  pub(crate) fn from_validated(raw: LocalHipByt<'static>) -> Self {
    Self(raw)
  }

  /// Parses either an indexed binary document or UTF-8 JSON text.
  pub(crate) fn parse_either(raw: &[u8]) -> Result<Value, Error> {
    if let Some(reader) = JsonbRef::from_bytes(raw) {
      let mut text = Vec::with_capacity(raw.len().saturating_add(16));
      reader.write_json(&mut text);
      return from_slice(&text).map_err(|_| Error::InvalidText("invalid jsonb document"));
    }
    from_slice(raw).map_err(|_| Error::InvalidText("invalid jsonb document"))
  }
}

impl JsonbValRef<'_> {
  /// Whether this number is stored as an exact 64-bit integer.
  #[inline]
  #[must_use]
  pub const fn is_integer(&self) -> bool {
    self.tag == TAG_INT64
  }
}

/// Reads the `idx`-th raw `JEntry`.
#[inline]
pub(crate) fn read_jentry(container: &[u8], idx: usize) -> Option<u32> {
  let pos = 4_usize.checked_add(idx.checked_mul(4)?)?;
  Some(u32::from_le_bytes(
    container.get(pos..pos + 4)?.try_into().ok()?,
  ))
}

/// Compares object keys by `(length, bytes)`, the canonical JSONB key order.
#[inline]
pub(crate) fn cmp_key_bytes(a: &[u8], b: &[u8]) -> Ordering {
  a.len().cmp(&b.len()).then_with(|| a.cmp(b))
}
