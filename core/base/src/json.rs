//! Indexed binary JSONB container with `O(log K)` key lookup and `O(1)` array indexing.
//!
//! Documents start with [`JSONB_BIN_MAGIC`] (`0x01`) followed by a recursive container
//! block compatible with zero-copy slicing:
//! - Header (`u32_le`): top 2 bits = kind (`1` Array, `2` Object, `3` Scalar), low 30 bits = entry count.
//! - `JEntry` table (`u32_le` per entry): top 3 bits = tag (`Null=0`, `False=1`, `True=2`,
//!   `Int64=3`, `Number=4`, `String=5`, `Container=6`), low 29 bits = cumulative payload end offset.
//! - Payload: contiguous bytes (object keys sorted by `(len, bytes)`, then object values, then payload).

use core::{cmp::Ordering, str::from_utf8};

use hipstr::LocalHipByt;
use serde::de::IgnoredAny;
use sonic_rs::{
  JsonContainerTrait, JsonType, JsonValueMutTrait, JsonValueTrait, Value, from_slice,
};

use crate::{
  OwnedDatum,
  datum::{Datum, civil_from_day},
  error::Error,
  numeric::PgNumeric,
};

/// Leading magic byte distinguishing indexed binary JSONB from raw UTF-8 JSON text.
///
/// Valid UTF-8 JSON documents cannot start with `0x01`.
pub const JSONB_BIN_MAGIC: u8 = 0x01;

const KIND_SHIFT: u32 = 30;
const COUNT_MASK: u32 = (1 << 30) - 1;
const KIND_ARRAY: u32 = 1;
const KIND_OBJECT: u32 = 2;
const KIND_SCALAR: u32 = 3;

const TAG_SHIFT: u32 = 29;
const OFF_MASK: u32 = (1 << 29) - 1;
const TAG_NULL: u32 = 0;
const TAG_FALSE: u32 = 1;
const TAG_TRUE: u32 = 2;
const TAG_INT64: u32 = 3;
const TAG_NUMBER: u32 = 4;
const TAG_STRING: u32 = 5;
const TAG_CONTAINER: u32 = 6;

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
  /// PostgreSQL `jsonb_typeof` name.
  #[inline]
  pub const fn pg_typeof(self) -> &'static str {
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

/// Whether `raw` is either an indexed binary JSONB container or well-formed JSON text.
#[inline]
pub fn is_valid(raw: &[u8]) -> bool {
  if JsonbRef::from_bytes(raw).is_some() {
    return true;
  }
  from_slice::<IgnoredAny>(raw).is_ok()
}

/// Owned indexed binary JSONB document stored in one contiguous byte buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonbDoc(LocalHipByt<'static>);

impl JsonbDoc {
  /// Parses raw UTF-8 JSON bytes and encodes them into an indexed binary JSONB buffer.
  pub fn from_json_bytes(raw: &[u8]) -> Result<Self, Error> {
    if let Some(existing) = JsonbRef::from_bytes(raw) {
      let _ = existing;
      return Ok(Self(LocalHipByt::from(raw)));
    }
    let parsed: Value =
      from_slice(raw).map_err(|_| Error::Protocol("invalid jsonb text document"))?;
    let mut out = Vec::with_capacity(raw.len().saturating_add(16));
    out.push(JSONB_BIN_MAGIC);
    encode_value(&parsed, &mut out)?;
    Ok(Self(LocalHipByt::from(out)))
  }

  /// Parses a JSON string into an indexed binary JSONB document.
  #[inline]
  pub fn from_json_str(raw: &str) -> Result<Self, Error> {
    Self::from_json_bytes(raw.as_bytes())
  }

  /// Wraps an already encoded binary JSONB buffer after validating its root header.
  #[inline]
  pub fn from_raw_bytes(raw: LocalHipByt<'static>) -> Option<Self> {
    JsonbRef::from_bytes(raw.as_slice())?;
    Some(Self(raw))
  }

  /// Borrows a zero-copy reader over this document.
  #[inline]
  pub fn as_ref(&self) -> JsonbRef<'_> {
    // Constructor validated the header; strip leading magic.
    JsonbRef {
      container: &self.0.as_slice()[1..],
    }
  }

  /// Borrows the complete binary representation including [`JSONB_BIN_MAGIC`].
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
    encode_value(value, &mut out)?;
    Ok(Self(LocalHipByt::from(out)))
  }
}

/// Zero-copy reader over an indexed binary JSONB container.
#[derive(Debug, Clone, Copy)]
pub struct JsonbRef<'a> {
  container: &'a [u8],
}

impl<'a> JsonbRef<'a> {
  /// Validates the magic byte and container header in `O(1)` time.
  #[inline]
  pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
    if raw.first().copied() != Some(JSONB_BIN_MAGIC) {
      return None;
    }
    Self::from_container(&raw[1..])
  }

  /// Validates a container block without a leading [`JSONB_BIN_MAGIC`] in `O(1)` time.
  #[inline]
  pub fn from_container(container: &'a [u8]) -> Option<Self> {
    let header_raw: [u8; 4] = container.get(..4)?.try_into().ok()?;
    let header = u32::from_le_bytes(header_raw);
    let kind_bits = header >> KIND_SHIFT;
    let count = (header & COUNT_MASK) as usize;
    let jentry_cnt = match kind_bits {
      KIND_ARRAY => count,
      KIND_OBJECT => count.checked_mul(2)?,
      KIND_SCALAR if count == 1 => 1,
      _ => return None,
    };
    let table_end = 4_usize.checked_add(jentry_cnt.checked_mul(4)?)?;
    if container.len() < table_end {
      return None;
    }
    Some(Self { container })
  }

  /// Writes the standalone root binary encoding (`[JSONB_BIN_MAGIC, container...]`) to `out`.
  #[inline]
  pub fn write_root_bytes(&self, out: &mut Vec<u8>) {
    out.push(JSONB_BIN_MAGIC);
    out.extend_from_slice(self.container);
  }

  #[inline]
  fn header(&self) -> (u32, usize) {
    let raw = u32::from_le_bytes([
      self.container[0],
      self.container[1],
      self.container[2],
      self.container[3],
    ]);
    (raw >> KIND_SHIFT, (raw & COUNT_MASK) as usize)
  }

  #[inline]
  fn jentry_cnt(&self) -> usize {
    let (kind_bits, count) = self.header();
    match kind_bits {
      KIND_ARRAY => count,
      KIND_OBJECT => count * 2,
      KIND_SCALAR => 1,
      _ => 0,
    }
  }

  #[inline]
  fn payload_base(&self) -> usize {
    4 + self.jentry_cnt() * 4
  }

  #[inline]
  fn raw_jentry(&self, idx: usize) -> Option<u32> {
    let off = 4_usize.checked_add(idx.checked_mul(4)?)?;
    let bytes: [u8; 4] = self.container.get(off..off + 4)?.try_into().ok()?;
    Some(u32::from_le_bytes(bytes))
  }

  #[inline]
  fn entry(&self, idx: usize) -> Option<JsonbValRef<'a>> {
    let entry = self.raw_jentry(idx)?;
    let tag = entry >> TAG_SHIFT;
    let end = (entry & OFF_MASK) as usize;
    let start = if idx == 0 {
      0
    } else {
      (self.raw_jentry(idx - 1)? & OFF_MASK) as usize
    };
    if end < start {
      return None;
    }
    let payload = self.container.get(self.payload_base()..)?;
    let slice = payload.get(start..end)?;
    Some(JsonbValRef { tag, data: slice })
  }

  #[inline]
  fn scalar_val(&self) -> Option<JsonbValRef<'a>> {
    let (kind_bits, _) = self.header();
    if kind_bits == KIND_SCALAR {
      self.entry(0)
    } else {
      None
    }
  }

  /// PostgreSQL `jsonb_typeof` classification in `O(1)` time.
  #[inline]
  pub fn kind(&self) -> JsonbKind {
    let (kind_bits, _) = self.header();
    match kind_bits {
      KIND_OBJECT => JsonbKind::Object,
      KIND_ARRAY => JsonbKind::Array,
      KIND_SCALAR => self.scalar_val().map_or(JsonbKind::Null, |v| v.kind()),
      _ => JsonbKind::Null,
    }
  }

  /// Length if this container is an array (`O(1)`).
  #[inline]
  pub fn array_len(&self) -> Option<usize> {
    let (kind_bits, count) = self.header();
    (kind_bits == KIND_ARRAY).then_some(count)
  }

  /// Pair count if this container is an object (`O(1)`).
  #[inline]
  pub fn object_len(&self) -> Option<usize> {
    let (kind_bits, count) = self.header();
    (kind_bits == KIND_OBJECT).then_some(count)
  }

  /// Returns array element at `idx` (`O(1)`), or `None` if not an array or out of bounds.
  #[inline]
  pub fn get_index_usize(&self, idx: usize) -> Option<JsonbValRef<'a>> {
    let len = self.array_len()?;
    if idx >= len {
      return None;
    }
    self.entry(idx)
  }

  /// Returns array element at signed PostgreSQL index `idx` (supports negative indexing, `O(1)`).
  #[inline]
  pub fn get_index(&self, idx: i64) -> Option<JsonbValRef<'a>> {
    let len = self.array_len()?;
    let resolved = if idx < 0 {
      i64::try_from(len).ok()?.checked_add(idx)?
    } else {
      idx
    };
    let usize_idx = usize::try_from(resolved).ok()?;
    self.get_index_usize(usize_idx)
  }

  /// Returns object entry value for `key` via `O(log K)` binary search, with zero allocations.
  #[inline]
  pub fn get_key(&self, key: &str) -> Option<JsonbValRef<'a>> {
    let count = self.object_len()?;
    let idx = self.find_key_index(count, key.as_bytes())?;
    self.entry(count + idx)
  }

  /// Returns `(key, val)` pair `idx` of an object in `O(1)` time.
  #[inline]
  pub fn object_pair(&self, idx: usize) -> Option<(&'a str, JsonbValRef<'a>)> {
    let count = self.object_len()?;
    if idx >= count {
      return None;
    }
    let key_entry = self.entry(idx)?;
    let key = from_utf8(key_entry.data).ok()?;
    let val = self.entry(count + idx)?;
    Some((key, val))
  }

  /// Navigates one object key or signed array index, matching PostgreSQL `->`.
  pub fn navigate(&self, key: &str) -> Option<JsonbValRef<'a>> {
    let (kind_bits, _) = self.header();
    match kind_bits {
      KIND_OBJECT => self.get_key(key),
      KIND_ARRAY => {
        let idx = key.trim().parse::<i64>().ok()?;
        self.get_index(idx)
      }
      _ => None,
    }
  }

  /// Navigates a multi-segment path (`#>` / `#>>`).
  pub fn navigate_path(&self, path_li: &[&str]) -> Option<JsonbValRef<'a>> {
    if path_li.is_empty() {
      return self.scalar_val().or(Some(JsonbValRef {
        tag: TAG_CONTAINER,
        data: self.container,
      }));
    }
    let mut cur = *self;
    for (pos, seg) in path_li.iter().enumerate() {
      let val = cur.navigate(seg)?;
      if pos + 1 == path_li.len() {
        return Some(val);
      }
      cur = val.as_container()?;
    }
    None
  }

  /// Whether object key or top-level array string element exists (`?`).
  pub fn exists_key(&self, key: &str) -> bool {
    let (kind_bits, count) = self.header();
    match kind_bits {
      KIND_OBJECT => self.find_key_index(count, key.as_bytes()).is_some(),
      KIND_ARRAY => {
        for idx in 0..count {
          if let Some(item) = self.entry(idx)
            && item.tag == TAG_STRING
            && item.data == key.as_bytes()
          {
            return true;
          }
        }
        false
      }
      KIND_SCALAR => self
        .scalar_val()
        .is_some_and(|val| val.tag == TAG_STRING && val.data == key.as_bytes()),
      _ => false,
    }
  }

  /// PostgreSQL `@>` containment test (`self @> needle`).
  pub fn contains(&self, needle: JsonbRef<'_>) -> bool {
    let (l_kind, l_cnt) = self.header();
    let (r_kind, r_cnt) = needle.header();
    match (l_kind, r_kind) {
      (KIND_OBJECT, KIND_OBJECT) => {
        for r_idx in 0..r_cnt {
          let Some((key, r_val)) = needle.object_pair(r_idx) else {
            return false;
          };
          let Some(l_val) = self.get_key(key) else {
            return false;
          };
          if !val_contains(l_val, r_val) {
            return false;
          }
        }
        true
      }
      (KIND_ARRAY, KIND_ARRAY) => {
        for r_idx in 0..r_cnt {
          let Some(r_item) = needle.entry(r_idx) else {
            return false;
          };
          let mut found = false;
          for l_idx in 0..l_cnt {
            if let Some(l_item) = self.entry(l_idx)
              && val_contains(l_item, r_item)
            {
              found = true;
              break;
            }
          }
          if !found {
            return false;
          }
        }
        true
      }
      (KIND_ARRAY, KIND_SCALAR) => {
        let Some(r_val) = needle.scalar_val() else {
          return false;
        };
        for l_idx in 0..l_cnt {
          if let Some(l_item) = self.entry(l_idx)
            && val_contains(l_item, r_val)
          {
            return true;
          }
        }
        false
      }
      (KIND_SCALAR, KIND_SCALAR) => match (self.scalar_val(), needle.scalar_val()) {
        (Some(l), Some(r)) => val_contains(l, r),
        _ => false,
      },
      _ => false,
    }
  }

  /// Formats the container as canonical UTF-8 JSON text into `out`.
  pub fn write_json(&self, out: &mut Vec<u8>) {
    let (kind_bits, count) = self.header();
    match kind_bits {
      KIND_SCALAR => {
        if let Some(val) = self.scalar_val() {
          val.write_json(out);
        }
      }
      KIND_ARRAY => {
        out.push(b'[');
        for idx in 0..count {
          if idx != 0 {
            out.push(b',');
          }
          if let Some(item) = self.entry(idx) {
            item.write_json(out);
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
            val.write_json(out);
          }
        }
        out.push(b'}');
      }
      _ => {}
    }
  }

  #[inline]
  fn find_key_index(&self, count: usize, key: &[u8]) -> Option<usize> {
    let mut lo = 0_usize;
    let mut hi = count;
    while lo < hi {
      let mid = lo + (hi - lo) / 2;
      let candidate = self.entry(mid)?;
      match cmp_key_bytes(candidate.data, key) {
        Ordering::Less => lo = mid + 1,
        Ordering::Greater => hi = mid,
        Ordering::Equal => return Some(mid),
      }
    }
    None
  }

  /// Exposes any root container as a uniform [`JsonbValRef`] for structural comparison.
  #[inline]
  fn as_val(&self) -> JsonbValRef<'a> {
    let (kind_bits, _) = self.header();
    if kind_bits == KIND_SCALAR {
      self.scalar_val().unwrap_or(JsonbValRef {
        tag: TAG_NULL,
        data: &[],
      })
    } else {
      JsonbValRef {
        tag: TAG_CONTAINER,
        data: self.container,
      }
    }
  }
}

impl PartialEq for JsonbRef<'_> {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for JsonbRef<'_> {}

impl PartialOrd for JsonbRef<'_> {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for JsonbRef<'_> {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_val(self.as_val(), other.as_val())
  }
}

/// Borrowed element or scalar extracted from a [`JsonbRef`].
#[derive(Debug, Clone, Copy)]
pub struct JsonbValRef<'a> {
  tag: u32,
  data: &'a [u8],
}

impl<'a> JsonbValRef<'a> {
  /// PostgreSQL `jsonb_typeof` classification.
  #[inline]
  pub fn kind(&self) -> JsonbKind {
    match self.tag {
      TAG_NULL => JsonbKind::Null,
      TAG_FALSE | TAG_TRUE => JsonbKind::Bool,
      TAG_INT64 | TAG_NUMBER => JsonbKind::Number,
      TAG_STRING => JsonbKind::String,
      TAG_CONTAINER => JsonbRef::from_container(self.data).map_or(JsonbKind::Null, |c| c.kind()),
      _ => JsonbKind::Null,
    }
  }

  /// Unescaped UTF-8 string if this value is a JSON string.
  #[inline]
  pub fn as_str(&self) -> Option<&'a str> {
    (self.tag == TAG_STRING)
      .then(|| from_utf8(self.data).ok())
      .flatten()
  }

  /// `i64` integer value if stored inline as `TAG_INT64`.
  #[inline]
  pub fn as_i64(&self) -> Option<i64> {
    if self.tag != TAG_INT64 {
      return None;
    }
    let raw: [u8; 8] = self.data.try_into().ok()?;
    Some(i64::from_le_bytes(raw))
  }

  /// Boolean value if this is a JSON boolean.
  #[inline]
  pub const fn as_bool(&self) -> Option<bool> {
    match self.tag {
      TAG_FALSE => Some(false),
      TAG_TRUE => Some(true),
      _ => None,
    }
  }

  /// Whether this is JSON `null`.
  #[inline]
  pub const fn is_null(&self) -> bool {
    self.tag == TAG_NULL
  }

  /// Nested object or array reader, if this value is a container.
  #[inline]
  pub fn as_container(&self) -> Option<JsonbRef<'a>> {
    if self.tag == TAG_CONTAINER {
      JsonbRef::from_container(self.data)
    } else {
      None
    }
  }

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

  /// Formats this value as canonical JSON UTF-8 text into `out`.
  pub fn write_json(&self, out: &mut Vec<u8>) {
    match self.tag {
      TAG_NULL => out.extend_from_slice(b"null"),
      TAG_FALSE => out.extend_from_slice(b"false"),
      TAG_TRUE => out.extend_from_slice(b"true"),
      TAG_INT64 => {
        if let Some(val) = self.as_i64() {
          write_i64_ascii(val, out);
        }
      }
      TAG_NUMBER => out.extend_from_slice(self.data),
      TAG_STRING => {
        if let Ok(text) = from_utf8(self.data) {
          write_escaped_json_str(text, out);
        }
      }
      TAG_CONTAINER => {
        if let Some(container) = JsonbRef::from_container(self.data) {
          container.write_json(out);
        }
      }
      _ => {}
    }
  }
}

#[inline]
fn cmp_key_bytes(a: &[u8], b: &[u8]) -> Ordering {
  a.len().cmp(&b.len()).then_with(|| a.cmp(b))
}

#[inline]
fn val_type_rank(val: JsonbValRef<'_>) -> u8 {
  match val.kind() {
    JsonbKind::Null => 0,
    JsonbKind::String => 1,
    JsonbKind::Number => 2,
    JsonbKind::Bool => 3,
    JsonbKind::Array => 4,
    JsonbKind::Object => 5,
  }
}

fn cmp_val(lhs: JsonbValRef<'_>, rhs: JsonbValRef<'_>) -> Ordering {
  let rank_ord = val_type_rank(lhs).cmp(&val_type_rank(rhs));
  if rank_ord != Ordering::Equal {
    return rank_ord;
  }
  match (lhs.kind(), rhs.kind()) {
    (JsonbKind::Null, JsonbKind::Null) => Ordering::Equal,
    (JsonbKind::String, JsonbKind::String) => lhs.data.cmp(rhs.data),
    (JsonbKind::Number, JsonbKind::Number) => {
      if lhs.tag == TAG_INT64 && rhs.tag == TAG_INT64 {
        lhs.as_i64().cmp(&rhs.as_i64())
      } else {
        val_to_numeric(lhs).cmp(&val_to_numeric(rhs))
      }
    }
    (JsonbKind::Bool, JsonbKind::Bool) => lhs.as_bool().cmp(&rhs.as_bool()),
    (JsonbKind::Array, JsonbKind::Array) => {
      let (Some(la), Some(ra)) = (lhs.as_container(), rhs.as_container()) else {
        return Ordering::Equal;
      };
      let (_, l_cnt) = la.header();
      let (_, r_cnt) = ra.header();
      let len_ord = l_cnt.cmp(&r_cnt);
      if len_ord != Ordering::Equal {
        return len_ord;
      }
      for idx in 0..l_cnt {
        let ord = cmp_val(
          la.entry(idx).unwrap_or(JsonbValRef {
            tag: TAG_NULL,
            data: &[],
          }),
          ra.entry(idx).unwrap_or(JsonbValRef {
            tag: TAG_NULL,
            data: &[],
          }),
        );
        if ord != Ordering::Equal {
          return ord;
        }
      }
      Ordering::Equal
    }
    (JsonbKind::Object, JsonbKind::Object) => {
      let (Some(lo), Some(ro)) = (lhs.as_container(), rhs.as_container()) else {
        return Ordering::Equal;
      };
      let (_, l_cnt) = lo.header();
      let (_, r_cnt) = ro.header();
      let len_ord = l_cnt.cmp(&r_cnt);
      if len_ord != Ordering::Equal {
        return len_ord;
      }
      for idx in 0..l_cnt {
        let (Some((lk, lv)), Some((rk, rv))) = (lo.object_pair(idx), ro.object_pair(idx)) else {
          return Ordering::Equal;
        };
        let key_ord = cmp_key_bytes(lk.as_bytes(), rk.as_bytes());
        if key_ord != Ordering::Equal {
          return key_ord;
        }
        let val_ord = cmp_val(lv, rv);
        if val_ord != Ordering::Equal {
          return val_ord;
        }
      }
      Ordering::Equal
    }
    _ => Ordering::Equal,
  }
}

fn val_contains(outer: JsonbValRef<'_>, inner: JsonbValRef<'_>) -> bool {
  if outer.tag == TAG_CONTAINER && inner.tag == TAG_CONTAINER {
    if let (Some(lc), Some(rc)) = (outer.as_container(), inner.as_container()) {
      return lc.contains(rc);
    }
    return false;
  }
  match (outer.tag, inner.tag) {
    (TAG_NULL, TAG_NULL) | (TAG_FALSE, TAG_FALSE) | (TAG_TRUE, TAG_TRUE) => true,
    (TAG_STRING, TAG_STRING) => outer.data == inner.data,
    (TAG_INT64, TAG_INT64) => outer.data == inner.data,
    (TAG_INT64 | TAG_NUMBER, TAG_INT64 | TAG_NUMBER) => {
      val_to_numeric(outer).is_some_and(|l| val_to_numeric(inner).is_some_and(|r| l == r))
    }
    _ => false,
  }
}

fn val_to_numeric(val: JsonbValRef<'_>) -> Option<PgNumeric> {
  match val.tag {
    TAG_INT64 => val.as_i64().map(PgNumeric::from),
    TAG_NUMBER => from_utf8(val.data).ok()?.parse::<PgNumeric>().ok(),
    _ => None,
  }
}

/// Builds a JSONB array from SQL values.
pub fn jsonb_build_array(value_li: &[Datum<'_>]) -> Result<JsonbDoc, Error> {
  let mut text = String::from("[");
  for (index, value) in value_li.iter().enumerate() {
    if index != 0 {
      text.push(',');
    }
    write_datum_json(*value, &mut text)?;
  }
  text.push(']');
  parse_jsonb_text(&text)
}

/// Builds a JSONB object from SQL key/value pairs.
pub fn jsonb_build_object(pair_li: &[(&str, Datum<'_>)]) -> Result<JsonbDoc, Error> {
  let mut text = String::from("{");
  for (index, (key, value)) in pair_li.iter().enumerate() {
    if index != 0 {
      text.push(',');
    }
    push_escaped_json_str(key, &mut text);
    text.push(':');
    write_datum_json(*value, &mut text)?;
  }
  text.push('}');
  parse_jsonb_text(&text)
}

/// Converts one SQL value into a JSONB document.
pub fn jsonb_from_datum(datum: Datum<'_>) -> Result<JsonbDoc, Error> {
  let mut text = String::new();
  write_datum_json(datum, &mut text)?;
  parse_jsonb_text(&text)
}

/// Removes object members whose value is JSON `null`, recursively.
pub fn jsonb_strip_nulls(value: &[u8]) -> Result<JsonbDoc, Error> {
  let mut parsed = parse_jsonb_value(value)?;
  strip_object_nulls(&mut parsed);
  JsonbDoc::from_value(&parsed)
}

/// Replaces the value addressed by `path_li`, creating missing object members.
pub fn jsonb_set(
  target: &[u8],
  path_li: &[&str],
  value: &[u8],
  create_missing: bool,
) -> Result<JsonbDoc, Error> {
  let mut root = parse_jsonb_value(target)?;
  let patch = parse_jsonb_value(value)?;
  if path_li.is_empty() {
    return JsonbDoc::from_value(&patch);
  }
  if !set_path_value(&mut root, path_li, patch, create_missing) {
    return JsonbDoc::from_value(&root);
  }
  JsonbDoc::from_value(&root)
}

/// Inserts `value` at `path_li` before or after an array element.
pub fn jsonb_insert(
  target: &[u8],
  path_li: &[&str],
  value: &[u8],
  insert_after: bool,
) -> Result<JsonbDoc, Error> {
  let mut root = parse_jsonb_value(target)?;
  let patch = parse_jsonb_value(value)?;
  if path_li.is_empty() {
    return JsonbDoc::from_value(&patch);
  }
  if !insert_path_value(&mut root, path_li, patch, insert_after) {
    return JsonbDoc::from_value(&root);
  }
  JsonbDoc::from_value(&root)
}

fn parse_jsonb_text(text: &str) -> Result<JsonbDoc, Error> {
  let value: Value =
    sonic_rs::from_str(text).map_err(|_| Error::Protocol("invalid jsonb value"))?;
  JsonbDoc::from_value(&value)
}

fn parse_jsonb_value(raw: &[u8]) -> Result<Value, Error> {
  if let Some(reader) = JsonbRef::from_bytes(raw) {
    let mut text = Vec::with_capacity(raw.len().saturating_add(16));
    reader.write_json(&mut text);
    return sonic_rs::from_slice(&text).map_err(|_| Error::Protocol("invalid jsonb document"));
  }
  sonic_rs::from_slice(raw).map_err(|_| Error::Protocol("invalid jsonb document"))
}

/// Writes one SQL value as JSON text.
pub fn write_datum_json(datum: Datum<'_>, out: &mut String) -> Result<(), Error> {
  match datum {
    Datum::Null => out.push_str("null"),
    Datum::Bool(value) => out.push_str(if value { "true" } else { "false" }),
    Datum::Int1(value) => out.push_str(&value.to_string()),
    Datum::Uint1(value) => out.push_str(&value.to_string()),
    Datum::Int2(value) => out.push_str(&value.to_string()),
    Datum::Uint2(value) => out.push_str(&value.to_string()),
    Datum::Int4(value) => out.push_str(&value.to_string()),
    Datum::Uint4(value) => out.push_str(&value.to_string()),
    Datum::Int8(value) => out.push_str(&value.to_string()),
    Datum::Uint8(value) => out.push_str(&value.to_string()),
    Datum::Int128(value) => out.push_str(&value.to_string()),
    Datum::Uint128(value) => out.push_str(&value.to_string()),
    Datum::Float4(value) => out.push_str(&value.to_string()),
    Datum::Float8(value) => out.push_str(&value.to_string()),
    Datum::Text(value) => push_escaped_json_str(value, out),
    Datum::Bytea(raw) => {
      const HEX: &[u8; 16] = b"0123456789abcdef";
      let mut text = String::with_capacity(2 + raw.len().saturating_mul(2));
      text.push_str("\\\\x");
      for byte in raw {
        text.push(char::from(HEX[usize::from(byte >> 4)]));
        text.push(char::from(HEX[usize::from(byte & 0x0f)]));
      }
      push_escaped_json_str(&text, out);
    }
    Datum::Uuid(value) => push_escaped_json_str(&value.to_string(), out),
    Datum::Timestamp(value) => push_escaped_json_str(&value.to_string(), out),
    Datum::Date(days) => {
      let (year, month, day) = civil_from_day(days);
      push_escaped_json_str(&format!("{year:04}-{month:02}-{day:02}"), out);
    }
    Datum::Time(micro) => push_escaped_json_str(&time_text(micro), out),
    Datum::TimeTz(micro, offset) => {
      let text = format!("{}{}", time_text(micro), zone_text(offset));
      push_escaped_json_str(&text, out);
    }
    Datum::Interval(value) => push_escaped_json_str(&value.to_string(), out),
    Datum::Vector(value_li) => {
      out.push('[');
      for (index, value) in value_li.iter().enumerate() {
        if index != 0 {
          out.push(',');
        }
        out.push_str(&value.to_string());
      }
      out.push(']');
    }
    Datum::Oid(value) => out.push_str(&value.to_string()),
    Datum::Jsonb(raw) => {
      if let Some(reader) = JsonbRef::from_bytes(raw) {
        let mut text = Vec::with_capacity(raw.len());
        reader.write_json(&mut text);
        out.push_str(&String::from_utf8_lossy(&text));
      } else {
        out.push_str(&String::from_utf8_lossy(raw));
      }
    }
    Datum::Inet(value) => push_escaped_json_str(&value.to_string(), out),
    Datum::Numeric(value) => out.push_str(&value.to_string()),
    Datum::Array(array) => {
      out.push('[');
      for index in 0..array.len() {
        if index != 0 {
          out.push(',');
        }
        let value = array.get_owned(index).unwrap_or(OwnedDatum::Null);
        write_datum_json(value.as_datum(), out)?;
      }
      out.push(']');
    }
  }
  Ok(())
}

fn time_text(micro: i64) -> String {
  let micro = micro.rem_euclid(86_400_000_000);
  let second = micro / 1_000_000;
  let fraction = micro % 1_000_000;
  let mut out = format!(
    "{:02}:{:02}:{:02}",
    second / 3_600,
    (second / 60) % 60,
    second % 60
  );
  if fraction != 0 {
    out.push_str(&format!(".{fraction:06}"));
  }
  out
}

fn zone_text(offset: i32) -> String {
  let sign = if offset < 0 { '-' } else { '+' };
  let offset = offset.abs();
  format!("{sign}{:02}:{:02}", offset / 3_600, (offset / 60) % 60)
}

fn strip_object_nulls(value: &mut Value) {
  if value.get_type() == JsonType::Object {
    let Some(object) = value.as_object_mut() else {
      return;
    };
    let key_li: Vec<String> = object
      .iter()
      .filter(|(_, item)| item.get_type() == JsonType::Null)
      .map(|(key, _)| key.to_owned())
      .collect();
    for key in key_li {
      object.remove(&key);
    }
    for (_, item) in object.iter_mut() {
      strip_object_nulls(item);
    }
  } else if value.get_type() == JsonType::Array {
    let Some(array) = value.as_array_mut() else {
      return;
    };
    for item in array.iter_mut() {
      strip_object_nulls(item);
    }
  }
}

fn set_path_value(
  current: &mut Value,
  path_li: &[&str],
  value: Value,
  create_missing: bool,
) -> bool {
  let Some((segment, rest)) = path_li.split_first() else {
    return false;
  };
  if rest.is_empty() {
    return set_member(current, segment, value, create_missing);
  }
  let child = if current.get_type() == JsonType::Object {
    let Some(object) = current.as_object_mut() else {
      return false;
    };
    if !object.contains_key(segment) {
      if !create_missing {
        return false;
      }
      object.insert(*segment, empty_container(rest[0]));
    }
    let Some(child) = object.get_mut(segment) else {
      return false;
    };
    child
  } else if current.get_type() == JsonType::Array {
    let Some(array) = current.as_array_mut() else {
      return false;
    };
    let Some(index) = resolve_index(segment, array.len()) else {
      return false;
    };
    let Some(child) = array.get_mut(index) else {
      return false;
    };
    child
  } else {
    return false;
  };
  set_path_value(child, rest, value, create_missing)
}

fn set_member(current: &mut Value, segment: &str, value: Value, create_missing: bool) -> bool {
  if current.get_type() == JsonType::Object {
    let Some(object) = current.as_object_mut() else {
      return false;
    };
    if !object.contains_key(&segment) && !create_missing {
      return false;
    }
    object.insert(segment, value);
    return true;
  }
  if current.get_type() == JsonType::Array {
    let Some(array) = current.as_array_mut() else {
      return false;
    };
    let Some(index) = resolve_index(segment, array.len()) else {
      return false;
    };
    let Some(slot) = array.get_mut(index) else {
      return false;
    };
    *slot = value;
    return true;
  }
  false
}

fn insert_path_value(
  current: &mut Value,
  path_li: &[&str],
  value: Value,
  insert_after: bool,
) -> bool {
  let Some((segment, rest)) = path_li.split_first() else {
    return false;
  };
  if rest.is_empty() {
    if current.get_type() == JsonType::Object {
      let Some(object) = current.as_object_mut() else {
        return false;
      };
      if object.contains_key(segment) {
        return false;
      }
      object.insert(*segment, value);
      return true;
    }
    if current.get_type() == JsonType::Array {
      let Some(array) = current.as_array_mut() else {
        return false;
      };
      let Ok(raw) = segment.parse::<isize>() else {
        return false;
      };
      let len = array.len();
      let index = if raw < 0 {
        let resolved = len as isize + raw;
        if resolved < 0 {
          return false;
        }
        usize::try_from(resolved).ok()
      } else {
        usize::try_from(raw).ok()
      };
      let Some(index) = index else {
        return false;
      };
      if index > len {
        return false;
      }
      let at = if insert_after { index + 1 } else { index };
      if at > len {
        return false;
      }
      array.insert(at, value);
      return true;
    }
    return false;
  }
  let child = if current.get_type() == JsonType::Object {
    let Some(object) = current.as_object_mut() else {
      return false;
    };
    let Some(child) = object.get_mut(segment) else {
      return false;
    };
    child
  } else if current.get_type() == JsonType::Array {
    let Some(array) = current.as_array_mut() else {
      return false;
    };
    let Some(index) = resolve_index(segment, array.len()) else {
      return false;
    };
    let Some(child) = array.get_mut(index) else {
      return false;
    };
    child
  } else {
    return false;
  };
  insert_path_value(child, rest, value, insert_after)
}

fn empty_container(next: &str) -> Value {
  if next.parse::<isize>().is_ok() {
    Value::new_array_with(0)
  } else {
    Value::new_object()
  }
}

fn resolve_index(segment: &str, len: usize) -> Option<usize> {
  let raw = segment.parse::<isize>().ok()?;
  let resolved = if raw < 0 {
    isize::try_from(len).ok()?.checked_add(raw)?
  } else {
    raw
  };
  usize::try_from(resolved).ok().filter(|index| *index < len)
}

fn encode_value(value: &Value, out: &mut Vec<u8>) -> Result<(), Error> {
  match value.get_type() {
    JsonType::Object | JsonType::Array => encode_container(value, out),
    _ => {
      let header = (KIND_SCALAR << KIND_SHIFT) | 1;
      out.extend_from_slice(&header.to_le_bytes());
      let entry_pos = out.len();
      out.extend_from_slice(&0_u32.to_le_bytes());
      let payload_start = out.len();
      let tag = write_scalar_payload(value, out)?;
      let payload_len = out.len() - payload_start;
      if payload_len > OFF_MASK as usize {
        return Err(Error::LimitExceeded("jsonb scalar exceeds 512 MiB"));
      }
      let entry = (tag << TAG_SHIFT) | (payload_len as u32);
      out[entry_pos..entry_pos + 4].copy_from_slice(&entry.to_le_bytes());
      Ok(())
    }
  }
}

fn encode_container(value: &Value, out: &mut Vec<u8>) -> Result<(), Error> {
  if let Some(arr) = value.as_array() {
    let count = arr.len();
    if count > COUNT_MASK as usize {
      return Err(Error::LimitExceeded("jsonb array element count overflow"));
    }
    let header = (KIND_ARRAY << KIND_SHIFT) | (count as u32);
    out.extend_from_slice(&header.to_le_bytes());
    let table_start = out.len();
    out.resize(table_start + count * 4, 0);
    let payload_start = out.len();
    for (idx, item) in arr.into_iter().enumerate() {
      let tag = write_any_payload(item, out)?;
      let cum_end = out.len() - payload_start;
      if cum_end > OFF_MASK as usize {
        return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
      }
      let entry = (tag << TAG_SHIFT) | (cum_end as u32);
      let pos = table_start + idx * 4;
      out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
    }
    return Ok(());
  }
  let Some(obj) = value.as_object() else {
    return Err(Error::Protocol("expected jsonb container"));
  };
  let mut pair_li: Vec<(&str, &Value)> = obj.iter().collect();
  pair_li.sort_by(|a, b| cmp_key_bytes(a.0.as_bytes(), b.0.as_bytes()));
  // Keep the last value when duplicate keys appear, matching PostgreSQL jsonb.
  let mut uniq_li: Vec<(&str, &Value)> = Vec::with_capacity(pair_li.len());
  for (key, val) in pair_li {
    if let Some(last) = uniq_li.last_mut()
      && last.0 == key
    {
      last.1 = val;
    } else {
      uniq_li.push((key, val));
    }
  }
  let count = uniq_li.len();
  if count > COUNT_MASK as usize {
    return Err(Error::LimitExceeded("jsonb object key count overflow"));
  }
  let header = (KIND_OBJECT << KIND_SHIFT) | (count as u32);
  out.extend_from_slice(&header.to_le_bytes());
  let table_start = out.len();
  out.resize(table_start + count * 8, 0);
  let payload_start = out.len();

  for (idx, (key, _)) in uniq_li.iter().enumerate() {
    out.extend_from_slice(key.as_bytes());
    let cum_end = out.len() - payload_start;
    if cum_end > OFF_MASK as usize {
      return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
    }
    let entry = (TAG_STRING << TAG_SHIFT) | (cum_end as u32);
    let pos = table_start + idx * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  for (idx, (_, val)) in uniq_li.iter().enumerate() {
    let tag = write_any_payload(val, out)?;
    let cum_end = out.len() - payload_start;
    if cum_end > OFF_MASK as usize {
      return Err(Error::LimitExceeded("jsonb container exceeds 512 MiB"));
    }
    let entry = (tag << TAG_SHIFT) | (cum_end as u32);
    let pos = table_start + (count + idx) * 4;
    out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
  }
  Ok(())
}

fn write_any_payload(value: &Value, out: &mut Vec<u8>) -> Result<u32, Error> {
  match value.get_type() {
    JsonType::Object | JsonType::Array => {
      encode_container(value, out)?;
      Ok(TAG_CONTAINER)
    }
    _ => write_scalar_payload(value, out),
  }
}

fn write_scalar_payload(value: &Value, out: &mut Vec<u8>) -> Result<u32, Error> {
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
        let rendered =
          sonic_rs::to_string(value).map_err(|_| Error::Protocol("jsonb number encode failed"))?;
        out.extend_from_slice(rendered.as_bytes());
        Ok(TAG_NUMBER)
      }
    }
    JsonType::String => {
      let text = value
        .as_str()
        .ok_or(Error::Protocol("jsonb string missing"))?;
      out.extend_from_slice(text.as_bytes());
      Ok(TAG_STRING)
    }
    _ => Err(Error::Protocol("expected jsonb scalar")),
  }
}

fn write_i64_ascii(value: i64, out: &mut Vec<u8>) {
  if value < 0 {
    out.push(b'-');
  }
  let mut abs_val = value.unsigned_abs();
  let mut rev_buf = [0_u8; 20];
  let mut len = 0_usize;
  if abs_val == 0 {
    out.push(b'0');
    return;
  }
  while abs_val > 0 {
    rev_buf[len] = b'0' + (abs_val % 10) as u8;
    abs_val /= 10;
    len += 1;
  }
  for idx in (0..len).rev() {
    out.push(rev_buf[idx]);
  }
}

fn write_escaped_json_str(text: &str, out: &mut Vec<u8>) {
  out.push(b'"');
  for byte in text.as_bytes() {
    match *byte {
      b'"' => out.extend_from_slice(b"\\\""),
      b'\\' => out.extend_from_slice(b"\\\\"),
      b'\x08' => out.extend_from_slice(b"\\b"),
      b'\x0c' => out.extend_from_slice(b"\\f"),
      b'\n' => out.extend_from_slice(b"\\n"),
      b'\r' => out.extend_from_slice(b"\\r"),
      b'\t' => out.extend_from_slice(b"\\t"),
      ch if ch < 0x20 => {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        out.extend_from_slice(b"\\u00");
        out.push(HEX[(ch >> 4) as usize]);
        out.push(HEX[(ch & 0x0f) as usize]);
      }
      ch => out.push(ch),
    }
  }
  out.push(b'"');
}

fn push_escaped_json_str(text: &str, out: &mut String) {
  out.push('"');
  for byte in text.as_bytes() {
    match *byte {
      b'"' => out.push_str("\\\""),
      b'\\' => out.push_str("\\\\"),
      b'\x08' => out.push_str("\\b"),
      b'\x0c' => out.push_str("\\f"),
      b'\n' => out.push_str("\\n"),
      b'\r' => out.push_str("\\r"),
      b'\t' => out.push_str("\\t"),
      ch if ch < 0x20 => {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        out.push_str("\\u00");
        out.push(char::from(HEX[(ch >> 4) as usize]));
        out.push(char::from(HEX[(ch & 0x0f) as usize]));
      }
      ch => out.push(char::from(ch)),
    }
  }
  out.push('"');
}
