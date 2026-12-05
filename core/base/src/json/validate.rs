//! Binary JSONB container validation.

use core::{cmp::Ordering, str::from_utf8};

use super::{
  COUNT_MASK, KIND_ARRAY, KIND_OBJECT, KIND_SCALAR, KIND_SHIFT, OFF_MASK, TAG_CONTAINER, TAG_INT64,
  TAG_NULL, TAG_STRING, cmp_key_bytes, read_jentry,
};

/// Maximum JSONB nesting: containers occupy depths `0..MAX_JSON_DEPTH` and
/// every leaf scalar sits at depth `MAX_JSON_DEPTH` or less.
pub(super) const MAX_JSON_DEPTH: usize = 64;

/// Validates one container block and every nested container it carries.
///
/// Rejects truncated payloads, trailing bytes, non-monotonic offsets, unknown
/// tags, malformed scalar payloads, unsorted or duplicate object keys and
/// nesting at or deeper than [`MAX_JSON_DEPTH`].
///
/// Returns the subtree nesting depth: `1` for a container without nested
/// containers, plus one per nested level.
pub(crate) fn validate_container(container: &[u8], depth: usize) -> Option<usize> {
  if depth >= MAX_JSON_DEPTH {
    return None;
  }
  let header = u32::from_le_bytes(container.get(..4)?.try_into().ok()?);
  let kind_tag = header >> KIND_SHIFT;
  let count = (header & COUNT_MASK) as usize;
  let jentry_cnt = match kind_tag {
    KIND_ARRAY => count,
    KIND_OBJECT => count.checked_mul(2)?,
    // A scalar wrapper is only meaningful as the document root; nested
    // containers always hold arrays or objects.
    KIND_SCALAR if depth == 0 && count == 1 => 1,
    _ => return None,
  };
  let table_end = 4_usize.checked_add(jentry_cnt.checked_mul(4)?)?;
  if container.len() < table_end {
    return None;
  }
  if jentry_cnt == 0 {
    // An empty array or object is exactly the four-byte header.
    return (container.len() == 4).then_some(1);
  }
  let payload = container.get(table_end..)?;
  let mut prev_end = 0_usize;
  let mut prev_key: Option<&[u8]> = None;
  for idx in 0..jentry_cnt {
    let entry = read_jentry(container, idx)?;
    let tag = entry >> super::TAG_SHIFT;
    let end = (entry & OFF_MASK) as usize;
    if tag > TAG_CONTAINER {
      return None;
    }
    if kind_tag == KIND_OBJECT && idx < count && tag != TAG_STRING {
      return None;
    }
    if kind_tag == KIND_SCALAR && tag == TAG_CONTAINER {
      return None;
    }
    if end < prev_end {
      return None;
    }
    let data = payload.get(prev_end..end)?;
    match tag {
      TAG_NULL | super::TAG_FALSE | super::TAG_TRUE => {
        if !data.is_empty() {
          return None;
        }
      }
      TAG_INT64 => {
        if data.len() != 8 {
          return None;
        }
      }
      TAG_STRING => {
        let text = from_utf8(data).ok()?;
        if kind_tag == KIND_OBJECT && idx < count {
          let key = text.as_bytes();
          if let Some(prev) = prev_key
            && cmp_key_bytes(prev, key) != Ordering::Less
          {
            return None;
          }
          prev_key = Some(key);
        }
      }
      TAG_CONTAINER => {}
      super::TAG_NUMBER => {
        // A number payload must be a complete RFC 8259 number token; clients
        // can otherwise smuggle `1 2`, `+1` or `01` past validation.
        if !is_json_number(data) {
          return None;
        }
      }
      _ => return None,
    }
    prev_end = end;
  }
  // The final cumulative offset must land exactly at the buffer end.
  if table_end.checked_add(prev_end)? != container.len() {
    return None;
  }
  let mut child_depth = 0_usize;
  for idx in 0..jentry_cnt {
    let entry = read_jentry(container, idx)?;
    if entry >> super::TAG_SHIFT != TAG_CONTAINER {
      continue;
    }
    let end = (entry & OFF_MASK) as usize;
    let start = if idx == 0 {
      0
    } else {
      (read_jentry(container, idx - 1)? & OFF_MASK) as usize
    };
    let nested = payload.get(start..end)?;
    child_depth = child_depth.max(validate_container(nested, depth + 1)?);
  }
  // One level for this container plus the deepest nested subtree. A scalar
  // wrapper has no nested level and therefore reports `1`.
  Some(child_depth + 1)
}

/// Whether `raw` is one complete JSON number token.
fn is_json_number(raw: &[u8]) -> bool {
  let mut idx = 0_usize;
  if raw.first() == Some(&b'-') {
    idx = 1;
  }
  match raw.get(idx) {
    Some(b'0') => idx += 1,
    Some(b'1'..=b'9') => {
      idx += 1;
      while raw.get(idx).is_some_and(u8::is_ascii_digit) {
        idx += 1;
      }
    }
    _ => return false,
  }
  if raw.get(idx) == Some(&b'.') {
    idx += 1;
    let frac_start = idx;
    while raw.get(idx).is_some_and(u8::is_ascii_digit) {
      idx += 1;
    }
    if idx == frac_start {
      return false;
    }
  }
  if matches!(raw.get(idx), Some(b'e' | b'E')) {
    idx += 1;
    if matches!(raw.get(idx), Some(b'+' | b'-')) {
      idx += 1;
    }
    let exp_start = idx;
    while raw.get(idx).is_some_and(u8::is_ascii_digit) {
      idx += 1;
    }
    if idx == exp_start {
      return false;
    }
  }
  idx == raw.len()
}
