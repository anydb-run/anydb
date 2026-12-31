//! Zero-copy indexed binary JSONB container with `O(log K)` key lookup and `O(1)` array indexing.
//!
//! Documents start with [`JSONB_BIN_MAGIC`] (`0x01`) followed by a recursive container
//! block supporting zero-copy slicing:
//! - Header (`u32_le`): top 2 bits = kind (`1` Array, `2` Object, `3` Scalar), low 30 bits = entry count.
//! - `JEntry` table (`u32_le` per entry): top 3 bits = tag (`Null=0`, `False=1`, `True=2`,
//!   `Int64=3`, `Number=4`, `String=5`, `Container=6`), low 29 bits = cumulative payload end offset.
//! - Payload: contiguous bytes (object keys sorted by `(len, bytes)`, then object values).

#![forbid(unsafe_code)]

mod build;
mod contains;
mod encode;
mod error;
mod escape;
mod mutate;
mod num_cmp;
mod order;
mod parse;
mod reader;
mod render;
mod validate;

use core::cmp::Ordering;

pub use build::{
  build_array_with, build_array_with_depth, build_object_with, build_object_with_depth,
  build_scalar_with, encode_jentry, write_array_with, write_array_with_depth, write_embedded_jsonb,
  write_embedded_jsonb_with_depth, write_object_with, write_object_with_depth,
};
pub use error::JsonbError;
pub use escape::{write_escaped_json_bytes, write_escaped_json_str};
use hipstr::LocalHipByt;
pub use mutate::{
  jsonb_insert, jsonb_insert_with_depth, jsonb_set, jsonb_set_with_depth, jsonb_strip_nulls,
  jsonb_strip_nulls_with_depth,
};
pub use num_cmp::{cmp_decimal_text, write_canonical_decimal_text};
pub use parse::{
  JsonParseError, JsonVisitor, json_object_member_li, json_object_member_li_with_depth,
  parse_json_with_depth,
};
pub use reader::{JsonbContainer, JsonbRef, JsonbValRef};
pub use render::{render_raw_to_string, render_raw_to_string_with_depth};
use sonic_rs::{Value, from_slice};
pub use validate::is_json_number;

/// Leading magic byte distinguishing indexed binary JSONB from raw UTF-8 JSON text.
///
/// Valid UTF-8 JSON documents cannot start with `0x01`.
pub const JSONB_BIN_MAGIC: u8 = 0x01;

/// Maximum JSONB container nesting depth (`0..MAX_JSON_DEPTH`).
///
/// Containers occupy depths `0..MAX_JSON_DEPTH` and leaf scalars sit at depth
/// `MAX_JSON_DEPTH` or less.
pub const MAX_JSON_DEPTH: usize = 64;

/// Maximum recursion depth for `sonic_rs` DOM parsing before switching to direct bounded parsing.
const SONIC_MAX_DEPTH: usize = 254;

/// Safety recursion bound for already-validated traversals such as `Ord` and canonical key emission.
pub(crate) const MAX_TRAVERSAL_DEPTH: usize = 1024;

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

/// Maximum entry count representable in the 30-bit container header.
pub const MAX_CONTAINER_COUNT: usize = COUNT_MASK as usize;

/// Maximum cumulative payload byte offset representable in a 29-bit `JEntry`.
pub const MAX_CONTAINER_PAYLOAD: usize = OFF_MASK as usize;

/// JSON value classification matching standard `jsonb_typeof`.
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
  /// Engine-neutral JSON type name matching `jsonb_typeof`.
  #[inline]
  #[must_use]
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

/// Entry payload tag stored in the top 3 bits of each `JEntry`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum JsonbTag {
  /// JSON `null` (0-byte payload).
  Null = TAG_NULL,
  /// JSON `false` (0-byte payload).
  False = TAG_FALSE,
  /// JSON `true` (0-byte payload).
  True = TAG_TRUE,
  /// Little-endian 64-bit signed integer (8-byte payload).
  Int64 = TAG_INT64,
  /// Validated RFC 8259 ASCII number token.
  Number = TAG_NUMBER,
  /// Unescaped UTF-8 string bytes.
  String = TAG_STRING,
  /// Nested array or object container block.
  Container = TAG_CONTAINER,
}

impl JsonbTag {
  #[inline]
  pub(crate) const fn as_u32(self) -> u32 {
    match self {
      Self::Null => TAG_NULL,
      Self::False => TAG_FALSE,
      Self::True => TAG_TRUE,
      Self::Int64 => TAG_INT64,
      Self::Number => TAG_NUMBER,
      Self::String => TAG_STRING,
      Self::Container => TAG_CONTAINER,
    }
  }
}

/// Owned indexed binary JSONB document stored in one contiguous byte buffer.
#[derive(Debug, Clone)]
pub struct JsonbDoc {
  raw: LocalHipByt<'static>,
}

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
  /// A leading `JSONB_BIN_MAGIC` is rejected here: client text must never be
  /// treated as an internal binary container. Use [`Self::from_raw_bytes`] for
  /// already encoded binary payloads.
  pub fn from_json_bytes(raw: &[u8]) -> Result<Self, JsonbError> {
    Self::from_json_bytes_with_depth(raw, MAX_JSON_DEPTH)
  }

  /// Parses untrusted UTF-8 JSON text and encodes it while enforcing `max_depth`.
  pub fn from_json_bytes_with_depth(raw: &[u8], max_depth: usize) -> Result<Self, JsonbError> {
    let observed = check_json_depth(raw, max_depth)?;
    let mut out = Vec::with_capacity(raw.len().saturating_add(16));
    out.push(JSONB_BIN_MAGIC);
    if observed <= SONIC_MAX_DEPTH {
      let parsed: Value =
        from_slice(raw).map_err(|_| JsonbError::InvalidText("invalid jsonb text document"))?;
      encode::encode_value_with_depth(&parsed, &mut out, 0, max_depth)?;
    } else {
      encode::encode_json_bytes_direct(raw, &mut out, max_depth)?;
    }
    Ok(Self::from_validated(LocalHipByt::from(out)))
  }

  /// Parses a JSON string into an indexed binary JSONB document.
  #[inline]
  pub fn from_json_str(raw: &str) -> Result<Self, JsonbError> {
    Self::from_json_bytes(raw.as_bytes())
  }

  /// Parses a JSON string into an indexed binary JSONB document while enforcing `max_depth`.
  #[inline]
  pub fn from_json_str_with_depth(raw: &str, max_depth: usize) -> Result<Self, JsonbError> {
    Self::from_json_bytes_with_depth(raw.as_bytes(), max_depth)
  }

  /// Wraps an already encoded binary JSONB buffer after validating it.
  #[inline]
  pub fn from_raw_bytes(raw: LocalHipByt<'static>) -> Result<Self, JsonbError> {
    Self::from_raw_bytes_with_depth(raw, MAX_JSON_DEPTH)
  }

  /// Wraps an already encoded binary JSONB buffer after validating it up to `max_depth`.
  #[inline]
  pub fn from_raw_bytes_with_depth(
    raw: LocalHipByt<'static>,
    max_depth: usize,
  ) -> Result<Self, JsonbError> {
    JsonbRef::try_from_bytes_with_depth(raw.as_slice(), max_depth)?;
    Ok(Self { raw })
  }

  /// Wraps an owned byte buffer after validating it.
  #[inline]
  pub fn from_vec(raw: Vec<u8>) -> Result<Self, JsonbError> {
    Self::from_raw_bytes(LocalHipByt::from(raw))
  }

  /// Wraps an owned byte buffer after validating it up to `max_depth`.
  #[inline]
  pub fn from_vec_with_depth(raw: Vec<u8>, max_depth: usize) -> Result<Self, JsonbError> {
    Self::from_raw_bytes_with_depth(LocalHipByt::from(raw), max_depth)
  }

  /// Copies a validated borrowed document into its owning form.
  #[inline]
  #[must_use]
  pub fn from_ref(view: &JsonbRef<'_>) -> Self {
    Self {
      raw: LocalHipByt::from(view.as_bytes()),
    }
  }

  /// Borrows a zero-copy reader over this document.
  #[inline]
  #[must_use]
  pub fn as_ref(&self) -> JsonbRef<'_> {
    JsonbRef::from_doc_validated(self.raw.as_slice())
  }

  /// Borrows the complete binary representation including [`JSONB_BIN_MAGIC`].
  #[inline]
  #[must_use]
  pub fn as_bytes(&self) -> &[u8] {
    self.raw.as_slice()
  }

  /// Consumes this document into its backing byte buffer.
  #[inline]
  #[must_use]
  pub fn into_bytes(self) -> LocalHipByt<'static> {
    self.raw
  }

  /// Formats the document as canonical UTF-8 JSON text.
  #[must_use]
  pub fn to_json_string(&self) -> String {
    let mut out = String::with_capacity(self.raw.len());
    if self.as_ref().try_write_json_string(&mut out).is_err() {
      out.clear();
    }
    out
  }

  /// Formats the document as canonical UTF-8 JSON text, propagating errors.
  #[inline]
  pub fn try_to_json_string(&self) -> Result<String, JsonbError> {
    self.as_ref().try_to_json_string()
  }

  /// Formats the document as canonical UTF-8 JSON text while enforcing `max_depth`.
  #[inline]
  pub fn try_to_json_string_with_depth(&self, max_depth: usize) -> Result<String, JsonbError> {
    self.as_ref().try_to_json_string_with_depth(max_depth)
  }

  /// Encodes an already parsed JSON value into the indexed binary representation.
  pub fn from_value(value: &Value) -> Result<Self, JsonbError> {
    Self::from_value_with_depth(value, MAX_JSON_DEPTH)
  }

  /// Encodes an already parsed JSON value while enforcing `max_depth`.
  pub fn from_value_with_depth(value: &Value, max_depth: usize) -> Result<Self, JsonbError> {
    let mut out = Vec::with_capacity(64);
    out.push(JSONB_BIN_MAGIC);
    encode::encode_value_with_depth(value, &mut out, 0, max_depth)?;
    Ok(Self::from_validated(LocalHipByt::from(out)))
  }

  /// Wraps a payload that the caller already encoded into a valid container.
  #[inline]
  pub(crate) fn from_validated(raw: LocalHipByt<'static>) -> Self {
    Self { raw }
  }
}

/// Iterative pre-scan rejecting JSON text nested deeper than `max_depth`
/// before invoking DOM parsing, returning the maximum observed container depth.
pub(crate) fn check_json_depth(raw: &[u8], max_depth: usize) -> Result<usize, JsonbError> {
  let mut depth = 0_usize;
  let mut max_observed = 0_usize;
  let mut in_string = false;
  let mut escaped = false;
  for &byte in raw {
    if in_string {
      if escaped {
        escaped = false;
      } else if byte == b'\\' {
        escaped = true;
      } else if byte == b'"' {
        in_string = false;
      }
      continue;
    }
    match byte {
      b'"' => in_string = true,
      b'[' | b'{' => {
        depth += 1;
        if depth > max_depth {
          return Err(JsonbError::DepthExceeded);
        }
        max_observed = max_observed.max(depth);
      }
      b']' | b'}' => {
        depth = depth.saturating_sub(1);
      }
      _ => {}
    }
  }
  Ok(max_observed)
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
