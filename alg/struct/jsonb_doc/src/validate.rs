//! Binary JSONB container validation.

use core::{cmp::Ordering, str::from_utf8};

use crate::{
  COUNT_MASK, JsonbError, KIND_ARRAY, KIND_OBJECT, KIND_SCALAR, KIND_SHIFT, OFF_MASK,
  TAG_CONTAINER, TAG_FALSE, TAG_INT64, TAG_NULL, TAG_NUMBER, TAG_SHIFT, TAG_STRING, TAG_TRUE,
  cmp_key_bytes, read_jentry,
};

/// Validates one container block and every nested container it carries up to `max_depth`.
///
/// Rejects truncated payloads, trailing bytes, non-monotonic offsets, unknown
/// tags, malformed scalar payloads, unsorted or duplicate object keys, and
/// nesting at or deeper than `max_depth`.
///
/// Returns the subtree nesting depth: `1` for a container without nested
/// containers, plus one per nested level.
pub(crate) fn validate_container_with_depth(
  container: &[u8],
  depth: usize,
  max_depth: usize,
) -> Result<usize, JsonbError> {
  if depth >= max_depth {
    return Err(JsonbError::DepthExceeded);
  }
  let hdr_bytes: [u8; 4] = container
    .get(..4)
    .ok_or(JsonbError::InvalidBinary("truncated container header"))?
    .try_into()
    .map_err(|_| JsonbError::InvalidBinary("truncated container header"))?;
  let header = u32::from_le_bytes(hdr_bytes);
  let kind_tag = header >> KIND_SHIFT;
  let count = (header & COUNT_MASK) as usize;
  let jentry_cnt = match kind_tag {
    KIND_ARRAY => count,
    KIND_OBJECT => count.checked_mul(2).ok_or(JsonbError::CountOverflow)?,
    // A scalar wrapper is only meaningful as the document root; nested
    // containers always hold arrays or objects.
    KIND_SCALAR if depth == 0 && count == 1 => 1,
    _ => {
      return Err(JsonbError::InvalidBinary(
        "invalid container kind or root scalar count",
      ));
    }
  };
  let table_bytes = jentry_cnt
    .checked_mul(4)
    .ok_or(JsonbError::OffsetOverflow)?;
  let table_end = 4_usize
    .checked_add(table_bytes)
    .ok_or(JsonbError::OffsetOverflow)?;
  if container.len() < table_end {
    return Err(JsonbError::InvalidBinary("truncated jentry table"));
  }
  if jentry_cnt == 0 {
    // An empty array or object is exactly the four-byte header.
    return if container.len() == 4 {
      Ok(1)
    } else {
      Err(JsonbError::InvalidBinary(
        "trailing bytes after empty container",
      ))
    };
  }
  let payload = container
    .get(table_end..)
    .ok_or(JsonbError::InvalidBinary("missing container payload"))?;
  let mut prev_end = 0_usize;
  let mut prev_key: Option<&[u8]> = None;
  let mut child_depth = 0_usize;
  for idx in 0..jentry_cnt {
    let entry = read_jentry(container, idx).ok_or(JsonbError::InvalidBinary("truncated jentry"))?;
    let tag = entry >> TAG_SHIFT;
    let end = (entry & OFF_MASK) as usize;
    if tag > TAG_CONTAINER {
      return Err(JsonbError::InvalidBinary("unknown jentry tag"));
    }
    if kind_tag == KIND_OBJECT && idx < count && tag != TAG_STRING {
      return Err(JsonbError::InvalidBinary("object key entry must be string"));
    }
    if kind_tag == KIND_SCALAR && tag == TAG_CONTAINER {
      return Err(JsonbError::InvalidBinary(
        "scalar wrapper cannot hold nested container",
      ));
    }
    if end < prev_end {
      return Err(JsonbError::InvalidBinary("non-monotonic jentry offset"));
    }
    let data = payload
      .get(prev_end..end)
      .ok_or(JsonbError::InvalidBinary("jentry offset out of bounds"))?;
    match tag {
      TAG_NULL | TAG_FALSE | TAG_TRUE => {
        if !data.is_empty() {
          return Err(JsonbError::InvalidBinary(
            "null or boolean entry must have empty payload",
          ));
        }
      }
      TAG_INT64 => {
        if data.len() != 8 {
          return Err(JsonbError::InvalidBinary("int64 entry must be 8 bytes"));
        }
      }
      TAG_STRING => {
        let text = from_utf8(data)
          .map_err(|_| JsonbError::InvalidBinary("invalid utf-8 in string entry"))?;
        if kind_tag == KIND_OBJECT && idx < count {
          let key = text.as_bytes();
          if let Some(prev) = prev_key
            && cmp_key_bytes(prev, key) != Ordering::Less
          {
            return Err(JsonbError::InvalidBinary(
              "unsorted or duplicate object keys",
            ));
          }
          prev_key = Some(key);
        }
      }
      TAG_CONTAINER => {
        // Validate the nested container in the same pass that walks this
        // entry table, reusing the already bounded payload slice.
        child_depth = child_depth.max(validate_container_with_depth(data, depth + 1, max_depth)?);
      }
      TAG_NUMBER => {
        // A number payload must be a complete RFC 8259 number token; clients
        // can otherwise smuggle `1 2`, `+1`, or `01` past validation.
        if !is_json_number(data) {
          return Err(JsonbError::InvalidBinary("invalid number token payload"));
        }
      }
      _ => return Err(JsonbError::InvalidBinary("unknown jentry tag")),
    }
    prev_end = end;
  }
  // The final cumulative offset must land exactly at the buffer end.
  if table_end.checked_add(prev_end) != Some(container.len()) {
    return Err(JsonbError::InvalidBinary("container length mismatch"));
  }
  // One level for this container plus the deepest nested subtree. A scalar
  // wrapper has no nested level and therefore reports `1`.
  Ok(child_depth + 1)
}

/// Nesting depth of an already validated container block.
///
/// The caller must pass bytes that previously passed [`validate_container_with_depth`],
/// so the offsets and tags are trustworthy and the walk performs no checks.
pub(crate) fn container_depth(container: &[u8]) -> usize {
  let header = u32::from_le_bytes([container[0], container[1], container[2], container[3]]);
  let kind_tag = header >> KIND_SHIFT;
  let count = (header & COUNT_MASK) as usize;
  let jentry_cnt = match kind_tag {
    KIND_ARRAY => count,
    KIND_OBJECT => count * 2,
    _ => 1,
  };
  let payload_base = 4 + jentry_cnt * 4;
  let mut child_depth = 0_usize;
  for idx in 0..jentry_cnt {
    let pos = 4 + idx * 4;
    let entry = u32::from_le_bytes([
      container[pos],
      container[pos + 1],
      container[pos + 2],
      container[pos + 3],
    ]);
    if entry >> TAG_SHIFT != TAG_CONTAINER {
      continue;
    }
    let end = (entry & OFF_MASK) as usize;
    let start = if idx == 0 {
      0
    } else {
      let prev = pos - 4;
      let prior = u32::from_le_bytes([
        container[prev],
        container[prev + 1],
        container[prev + 2],
        container[prev + 3],
      ]);
      (prior & OFF_MASK) as usize
    };
    let nested = &container[payload_base + start..payload_base + end];
    child_depth = child_depth.max(container_depth(nested));
  }
  child_depth + 1
}

/// Whether `raw` is one complete RFC 8259 JSON number token.
pub fn is_json_number(raw: &[u8]) -> bool {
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
