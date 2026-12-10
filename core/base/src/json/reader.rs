//! Zero-copy JSONB document and container readers.

use core::{cmp::Ordering, str::from_utf8};

use super::{
  COUNT_MASK, JSONB_BIN_MAGIC, JsonbKind, KIND_ARRAY, KIND_OBJECT, KIND_SCALAR, KIND_SHIFT,
  OFF_MASK, TAG_CONTAINER, TAG_FALSE, TAG_INT64, TAG_NULL, TAG_NUMBER, TAG_SHIFT, TAG_STRING,
  TAG_TRUE, cmp_key_bytes, read_jentry,
  validate::{container_depth, validate_container},
};

/// Zero-copy reader over one complete indexed binary JSONB document.
///
/// The borrowed slice keeps the leading `JSONB_BIN_MAGIC`, so persistence and
/// wire encoders copy the exact bytes that were validated once at the parse
/// boundary. Nested containers are exposed as [`JsonbContainer`].
#[derive(Debug, Clone, Copy)]
pub struct JsonbRef<'a> {
  raw: &'a [u8],
}

impl<'a> JsonbRef<'a> {
  /// Validates a complete document, including `JSONB_BIN_MAGIC`.
  #[inline]
  pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
    if raw.first().copied() != Some(JSONB_BIN_MAGIC) {
      return None;
    }
    validate_container(&raw[1..], 0)?;
    Some(Self { raw })
  }

  /// Wraps a document whose bytes already passed [`Self::from_bytes`].
  ///
  /// Contract: `raw` must be a complete `JSONB_BIN_MAGIC` document produced by
  /// [`Self::from_bytes`] or by the validated encoder/reader, and it must stay
  /// at a stable address for `'a`. The result arena (`core/expr`) uses this
  /// only for bytes it copied from an already validated [`JsonbDoc`], and the
  /// array reader uses it only after entry validation proved every element
  /// valid. Prefer [`Self::from_bytes`] everywhere else.
  #[inline]
  pub fn from_doc_validated(raw: &'a [u8]) -> Self {
    debug_assert_eq!(raw.first().copied(), Some(JSONB_BIN_MAGIC));
    Self { raw }
  }

  /// Complete document bytes, including `JSONB_BIN_MAGIC`.
  #[inline]
  pub fn as_bytes(&self) -> &'a [u8] {
    self.raw
  }

  /// Nested container block without the leading magic byte.
  #[inline]
  pub fn container(&self) -> JsonbContainer<'a> {
    JsonbContainer::from_validated(&self.raw[1..])
  }

  /// Raw container bytes without the leading magic byte.
  #[inline]
  pub(crate) fn container_bytes(&self) -> &'a [u8] {
    &self.raw[1..]
  }

  /// Nesting depth measured by a trusted walk over the validated bytes.
  #[inline]
  pub(crate) fn depth(&self) -> usize {
    container_depth(&self.raw[1..])
  }

  /// PostgreSQL `jsonb_typeof` classification in `O(1)` time.
  #[inline]
  pub fn kind(&self) -> JsonbKind {
    self.container().kind()
  }

  /// Length if this document is an array (`O(1)`).
  #[inline]
  pub fn array_len(&self) -> Option<usize> {
    self.container().array_len()
  }

  /// Pair count if this document is an object (`O(1)`).
  #[inline]
  pub fn object_len(&self) -> Option<usize> {
    self.container().object_len()
  }

  /// Returns array element at `idx` (`O(1)`), or `None` if not an array or out of bounds.
  #[inline]
  pub fn get_index_usize(&self, idx: usize) -> Option<JsonbValRef<'a>> {
    self.container().get_index_usize(idx)
  }

  /// Returns array element at signed PostgreSQL index `idx` (negative indexing supported).
  #[inline]
  pub fn get_index(&self, idx: i64) -> Option<JsonbValRef<'a>> {
    self.container().get_index(idx)
  }

  /// Returns object entry value for `key` via `O(log K)` binary search.
  #[inline]
  pub fn get_key(&self, key: &str) -> Option<JsonbValRef<'a>> {
    self.container().get_key(key)
  }

  /// Returns `(key, val)` pair `idx` of an object in `O(1)` time.
  #[inline]
  pub fn object_pair(&self, idx: usize) -> Option<(&'a str, JsonbValRef<'a>)> {
    self.container().object_pair(idx)
  }

  /// Navigates one object key or signed array index, matching PostgreSQL `->`.
  #[inline]
  pub fn navigate(&self, key: &str) -> Option<JsonbValRef<'a>> {
    self.container().navigate(key)
  }

  /// Navigates a multi-segment path (`#>` / `#>>`).
  #[inline]
  pub fn navigate_path(&self, path_li: &[&str]) -> Option<JsonbValRef<'a>> {
    self.container().navigate_path(path_li)
  }

  /// Whether object key or top-level array string element exists (`?`).
  #[inline]
  pub fn exists_key(&self, key: &str) -> bool {
    self.container().exists_key(key)
  }

  /// PostgreSQL `@>` containment test (`self @> needle`).
  #[inline]
  pub fn contains(&self, needle: JsonbRef<'_>) -> bool {
    self.container().contains_at(needle.container(), 0)
  }

  /// Exposes the document as a uniform value for path traversal and comparison.
  #[inline]
  pub fn as_value(&self) -> JsonbValRef<'a> {
    self.container().as_value()
  }
}

/// Zero-copy view over one validated container block.
///
/// Every view is produced by a parent that already validated the whole
/// document, so traversal never re-validates nested bytes.
#[derive(Debug, Clone, Copy)]
pub struct JsonbContainer<'a> {
  raw: &'a [u8],
}

impl<'a> JsonbContainer<'a> {
  /// Wraps a nested container whose parent was fully validated.
  #[inline]
  pub(super) fn from_validated(raw: &'a [u8]) -> Self {
    debug_assert!(raw.len() >= 4);
    Self { raw }
  }

  #[inline]
  pub(super) fn header(&self) -> (u32, usize) {
    let raw = u32::from_le_bytes([self.raw[0], self.raw[1], self.raw[2], self.raw[3]]);
    (raw >> KIND_SHIFT, (raw & COUNT_MASK) as usize)
  }

  #[inline]
  fn jentry_cnt(&self) -> usize {
    let (kind_tag, count) = self.header();
    match kind_tag {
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
  pub(super) fn raw_jentry(&self, idx: usize) -> Option<u32> {
    read_jentry(self.raw, idx)
  }

  #[inline]
  pub(super) fn entry(&self, idx: usize) -> Option<JsonbValRef<'a>> {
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
    let payload = self.raw.get(self.payload_base()..)?;
    let slice = payload.get(start..end)?;
    Some(JsonbValRef { tag, data: slice })
  }

  #[inline]
  pub(super) fn scalar_val(&self) -> Option<JsonbValRef<'a>> {
    let (kind_tag, _) = self.header();
    if kind_tag == KIND_SCALAR {
      self.entry(0)
    } else {
      None
    }
  }

  /// PostgreSQL `jsonb_typeof` classification in `O(1)` time.
  #[inline]
  pub fn kind(&self) -> JsonbKind {
    let (kind_tag, _) = self.header();
    match kind_tag {
      KIND_OBJECT => JsonbKind::Object,
      KIND_ARRAY => JsonbKind::Array,
      KIND_SCALAR => self.scalar_val().map_or(JsonbKind::Null, |v| v.kind()),
      _ => JsonbKind::Null,
    }
  }

  /// Length if this container is an array (`O(1)`).
  #[inline]
  pub fn array_len(&self) -> Option<usize> {
    let (kind_tag, count) = self.header();
    (kind_tag == KIND_ARRAY).then_some(count)
  }

  /// Pair count if this container is an object (`O(1)`).
  #[inline]
  pub fn object_len(&self) -> Option<usize> {
    let (kind_tag, count) = self.header();
    (kind_tag == KIND_OBJECT).then_some(count)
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

  /// Returns array element at signed PostgreSQL index `idx` (negative indexing supported).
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
    let (kind_tag, _) = self.header();
    match kind_tag {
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
        data: self.raw,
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
    let (kind_tag, count) = self.header();
    match kind_tag {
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

  /// Exposes the container as a uniform value for path traversal and comparison.
  #[inline]
  pub(super) fn as_value(&self) -> JsonbValRef<'a> {
    let (kind_tag, _) = self.header();
    if kind_tag == KIND_SCALAR {
      self.scalar_val().unwrap_or(JsonbValRef {
        tag: TAG_NULL,
        data: &[],
      })
    } else {
      JsonbValRef {
        tag: TAG_CONTAINER,
        data: self.raw,
      }
    }
  }
}

/// Borrowed element or scalar extracted from a [`JsonbRef`].
#[derive(Debug, Clone, Copy)]
pub struct JsonbValRef<'a> {
  pub(crate) tag: u32,
  pub(super) data: &'a [u8],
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
      TAG_CONTAINER => JsonbContainer::from_validated(self.data).kind(),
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
  pub fn as_container(&self) -> Option<JsonbContainer<'a>> {
    (self.tag == TAG_CONTAINER).then(|| JsonbContainer::from_validated(self.data))
  }
}
