//! Zero-copy JSONB reader, containment and ordering semantics.

use core::{cmp::Ordering, str::from_utf8};

use ihash::{HashSet, HashSetExt};
use itoa::Buffer;

use super::{
  COUNT_MASK, JSONB_BIN_MAGIC, JsonbKind, KIND_ARRAY, KIND_OBJECT, KIND_SCALAR, KIND_SHIFT,
  OFF_MASK, TAG_CONTAINER, TAG_FALSE, TAG_INT64, TAG_NULL, TAG_NUMBER, TAG_SHIFT, TAG_STRING,
  TAG_TRUE, cmp_key_bytes,
  num_cmp::{cmp_decimal_text, write_canonical_decimal_text},
  read_jentry,
  validate::{MAX_JSON_DEPTH, validate_container},
};
use crate::numeric::SqlDecimal;

/// Zero-copy reader over an indexed binary JSONB container.
#[derive(Debug, Clone, Copy)]
pub struct JsonbRef<'a> {
  pub(super) container: &'a [u8],
}

impl<'a> JsonbRef<'a> {
  /// Validates the magic byte and container header.
  #[inline]
  pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
    if raw.first().copied() != Some(JSONB_BIN_MAGIC) {
      return None;
    }
    Self::from_container(&raw[1..])
  }

  /// Validates a container block without a leading `JSONB_BIN_MAGIC`.
  ///
  /// Rejects a truncated payload, trailing bytes, non-monotonic offsets,
  /// unknown tags and nesting deeper than [`MAX_JSON_DEPTH`]. A client-supplied
  /// buffer therefore cannot pass validation and reach TiKV while decoding to
  /// an empty or `null` document later.
  pub(crate) fn from_container(container: &'a [u8]) -> Option<Self> {
    validate_container(container, 0)?;
    Some(Self { container })
  }

  /// Wraps a nested container whose parent was fully validated.
  ///
  /// Validation is transitive, so re-validating every nested view would make
  /// depth-first traversal quadratic in the document size.
  #[inline]
  pub(crate) fn from_validated(container: &'a [u8]) -> Self {
    debug_assert!(container.len() >= 4);
    Self { container }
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
  fn raw_jentry(&self, idx: usize) -> Option<u32> {
    read_jentry(self.container, idx)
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

  /// PostgreSQL `@>` containment test (`self @> needle`).
  pub fn contains(&self, needle: JsonbRef<'_>) -> bool {
    self.contains_at(needle, 0)
  }

  fn contains_at(&self, needle: JsonbRef<'_>, depth: usize) -> bool {
    if depth > MAX_JSON_DEPTH {
      return false;
    }
    let (l_kind, l_cnt) = self.header();
    let (r_kind, r_cnt) = needle.header();
    match (l_kind, r_kind) {
      (KIND_OBJECT, KIND_OBJECT) => {
        // Both sides are key-sorted, so one merge pass replaces `R` binary
        // searches.
        let mut l_idx = 0_usize;
        for r_idx in 0..r_cnt {
          let Some((r_key, r_val)) = needle.object_pair(r_idx) else {
            return false;
          };
          let mut found = false;
          while l_idx < l_cnt {
            let Some((l_key, l_val)) = self.object_pair(l_idx) else {
              return false;
            };
            match cmp_key_bytes(l_key.as_bytes(), r_key.as_bytes()) {
              Ordering::Less => l_idx += 1,
              Ordering::Equal => {
                if !val_contains(l_val, r_val, depth) {
                  return false;
                }
                l_idx += 1;
                found = true;
                break;
              }
              Ordering::Greater => break,
            }
          }
          if !found {
            return false;
          }
        }
        true
      }
      (KIND_ARRAY, KIND_ARRAY) => {
        if l_cnt.saturating_mul(r_cnt) > 256 {
          return self.array_contains_indexed(l_cnt, &needle, r_cnt, depth);
        }
        for r_idx in 0..r_cnt {
          let Some(r_item) = needle.entry(r_idx) else {
            return false;
          };
          let mut found = false;
          for l_idx in 0..l_cnt {
            if let Some(l_item) = self.entry(l_idx)
              && val_contains(l_item, r_item, depth)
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
            && val_contains(l_item, r_val, depth)
          {
            return true;
          }
        }
        false
      }
      (KIND_SCALAR, KIND_SCALAR) => match (self.scalar_val(), needle.scalar_val()) {
        (Some(l), Some(r)) => val_contains(l, r, depth),
        _ => false,
      },
      _ => false,
    }
  }

  /// Indexes left scalars by canonical key so large array `@>` stays `O(N + M)`.
  fn array_contains_indexed(
    &self,
    l_cnt: usize,
    needle: &Self,
    r_cnt: usize,
    depth: usize,
  ) -> bool {
    let mut scalar_set: HashSet<Vec<u8>> = HashSet::with_capacity(l_cnt);
    let (mut container_li, mut probe) = (Vec::new(), Vec::new());
    for l_item in (0..l_cnt).filter_map(|l_idx| self.entry(l_idx)) {
      if l_item.tag == TAG_CONTAINER {
        container_li.push(l_item);
        continue;
      }
      probe.clear();
      l_item.write_canonical_json(&mut probe);
      scalar_set.insert(probe.clone());
    }
    (0..r_cnt).all(|r_idx| {
      let Some(r_item) = needle.entry(r_idx) else {
        return false;
      };
      if r_item.tag == TAG_CONTAINER {
        let hit = |&l_item| val_contains(l_item, r_item, depth);
        return container_li.iter().any(hit);
      }
      probe.clear();
      r_item.write_canonical_json(&mut probe);
      scalar_set.contains(&probe)
    })
  }

  /// Formats the container as canonical UTF-8 JSON text into `out`.
  pub fn write_json(&self, out: &mut Vec<u8>) {
    let (kind_tag, count) = self.header();
    match kind_tag {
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
            super::escape::write_escaped_json_str(key, out);
            out.push(b':');
            val.write_json(out);
          }
        }
        out.push(b'}');
      }
      _ => {}
    }
  }

  /// Writes a canonical byte form whose equality matches [`Ord`].
  ///
  /// Numbers are normalized through [`SqlDecimal`], so `1` and `1.0` share one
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
            super::escape::write_escaped_json_str(key, out);
            out.push(b':');
            val.write_canonical_json(out);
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

  /// Exposes any root container as a uniform [`JsonbValRef`] for path traversal.
  #[inline]
  pub fn as_value(&self) -> JsonbValRef<'a> {
    self.as_val()
  }

  /// Exposes any root container as a uniform [`JsonbValRef`] for structural comparison.
  #[inline]
  fn as_val(&self) -> JsonbValRef<'a> {
    let (kind_tag, _) = self.header();
    if kind_tag == KIND_SCALAR {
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
    cmp_val(self.as_val(), other.as_val(), 0)
  }
}

/// Borrowed element or scalar extracted from a [`JsonbRef`].
#[derive(Debug, Clone, Copy)]
pub struct JsonbValRef<'a> {
  pub(crate) tag: u32,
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
      TAG_CONTAINER => JsonbRef::from_validated(self.data).kind(),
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
      Some(JsonbRef::from_validated(self.data))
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
          out.extend_from_slice(Buffer::new().format(val).as_bytes());
        }
      }
      TAG_NUMBER => out.extend_from_slice(self.data),
      TAG_STRING => {
        if let Ok(text) = from_utf8(self.data) {
          super::escape::write_escaped_json_str(text, out);
        }
      }
      TAG_CONTAINER => {
        JsonbRef::from_validated(self.data).write_json(out);
      }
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
          super::escape::write_escaped_json_str(text, out);
        }
      }
      TAG_CONTAINER => JsonbRef::from_validated(self.data).write_canonical_json(out),
      _ => {}
    }
  }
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

fn cmp_val(lhs: JsonbValRef<'_>, rhs: JsonbValRef<'_>, depth: usize) -> Ordering {
  if depth > MAX_JSON_DEPTH {
    return Ordering::Equal;
  }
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
        match (val_to_numeric(lhs), val_to_numeric(rhs)) {
          (Some(l), Some(r)) => l.cmp(&r),
          (Some(l), None) => {
            let mut key = Vec::with_capacity(24);
            l.write_canonical_bytes(&mut key);
            cmp_decimal_text(&key, rhs.data)
          }
          (None, Some(r)) => {
            let mut key = Vec::with_capacity(24);
            r.write_canonical_bytes(&mut key);
            cmp_decimal_text(lhs.data, &key)
          }
          (None, None) => cmp_decimal_text(lhs.data, rhs.data),
        }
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
          depth + 1,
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
        let val_ord = cmp_val(lv, rv, depth + 1);
        if val_ord != Ordering::Equal {
          return val_ord;
        }
      }
      Ordering::Equal
    }
    _ => Ordering::Equal,
  }
}

fn val_contains(outer: JsonbValRef<'_>, inner: JsonbValRef<'_>, depth: usize) -> bool {
  if depth > MAX_JSON_DEPTH {
    return false;
  }
  if outer.tag == TAG_CONTAINER && inner.tag == TAG_CONTAINER {
    if let (Some(lc), Some(rc)) = (outer.as_container(), inner.as_container()) {
      return lc.contains_at(rc, depth + 1);
    }
    return false;
  }
  match (outer.tag, inner.tag) {
    (TAG_NULL, TAG_NULL) | (TAG_FALSE, TAG_FALSE) | (TAG_TRUE, TAG_TRUE) => true,
    (TAG_STRING, TAG_STRING) => outer.data == inner.data,
    (TAG_INT64, TAG_INT64) => outer.data == inner.data,
    (TAG_INT64 | TAG_NUMBER, TAG_INT64 | TAG_NUMBER) => {
      match (val_to_numeric(outer), val_to_numeric(inner)) {
        (Some(l), Some(r)) => l == r,
        // A number outside the `SqlDecimal` range still has an exact decimal
        // token, so compare the rendered forms instead of reporting a miss.
        _ => {
          let (mut l_buf, mut r_buf) = (Buffer::new(), Buffer::new());
          let (Some(l), Some(r)) = (
            numeric_token(outer, &mut l_buf),
            numeric_token(inner, &mut r_buf),
          ) else {
            return false;
          };
          cmp_decimal_text(l, r) == Ordering::Equal
        }
      }
    }
    _ => false,
  }
}

/// Renders a JSON number value as its decimal token bytes.
fn numeric_token<'a>(val: JsonbValRef<'a>, buf: &'a mut Buffer) -> Option<&'a [u8]> {
  match val.tag {
    TAG_INT64 => Some(buf.format(val.as_i64()?).as_bytes()),
    TAG_NUMBER => Some(val.data),
    _ => None,
  }
}

fn val_to_numeric(val: JsonbValRef<'_>) -> Option<SqlDecimal> {
  match val.tag {
    TAG_INT64 => val.as_i64().map(SqlDecimal::from),
    TAG_NUMBER => from_utf8(val.data).ok()?.parse::<SqlDecimal>().ok(),
    _ => None,
  }
}
