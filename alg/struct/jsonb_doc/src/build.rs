//! Generic binary JSONB container builders enforcing count, offset, and depth bounds.

use core::{mem, str::from_utf8};

use hipstr::LocalHipByt;

use crate::{
  COUNT_MASK, JSONB_BIN_MAGIC, JsonbDoc, JsonbError, JsonbRef, JsonbTag, KIND_ARRAY, KIND_OBJECT,
  KIND_SCALAR, KIND_SHIFT, MAX_JSON_DEPTH, OFF_MASK, TAG_SHIFT, TAG_STRING, cmp_key_bytes,
  read_jentry,
  validate::{is_json_number, validate_container_with_depth},
};

/// Packs a container header word, rejecting counts above [`COUNT_MASK`].
#[inline]
pub(crate) fn pack_header(kind: u32, count: usize) -> Result<u32, JsonbError> {
  if count > COUNT_MASK as usize {
    return Err(JsonbError::CountOverflow);
  }
  let count_u32 = u32::try_from(count).map_err(|_| JsonbError::CountOverflow)?;
  Ok((kind << KIND_SHIFT) | count_u32)
}

/// Encodes one `JEntry` slot, rejecting cumulative payload offsets above
/// [`crate::MAX_CONTAINER_PAYLOAD`].
#[inline]
pub fn encode_jentry(tag: JsonbTag, payload_end: usize) -> Result<u32, JsonbError> {
  pack_jentry(tag.as_u32(), payload_end)
}

/// Packs one raw `JEntry` slot, rejecting cumulative payload offsets above [`OFF_MASK`].
#[inline]
pub(crate) fn pack_jentry(tag: u32, payload_end: usize) -> Result<u32, JsonbError> {
  if payload_end > OFF_MASK as usize {
    return Err(JsonbError::OffsetOverflow);
  }
  let off_u32 = u32::try_from(payload_end).map_err(|_| JsonbError::OffsetOverflow)?;
  Ok((tag << TAG_SHIFT) | off_u32)
}

/// Sorts object key-value entries in canonical `(len, bytes)` order and keeps
/// the last occurrence for duplicate keys.
pub(crate) fn sort_dedup_pairs<V>(pair_li: &mut Vec<(&str, V)>) {
  pair_li.sort_by(|left, right| cmp_key_bytes(left.0.as_bytes(), right.0.as_bytes()));
  // `slice::sort_by` is stable, so the later duplicate swaps into `kept.1`.
  pair_li.dedup_by(|later, kept| {
    if later.0 == kept.0 {
      mem::swap(&mut kept.1, &mut later.1);
      true
    } else {
      false
    }
  });
}

/// Builds a root binary JSONB array document by invoking `write_elem` for indices `0..count`.
///
/// The callback receives `(index, buf, child_depth)` and appends element payload
/// bytes into `buf`, returning the element's [`JsonbTag`]. Container count
/// (`COUNT_MASK`), cumulative payload offset (`OFF_MASK`), and nesting depth
/// (`MAX_JSON_DEPTH`) are checked centrally, and the completed document is
/// validated in a single pass.
pub fn build_array_with<F, E>(count: usize, write_elem: F) -> Result<JsonbDoc, E>
where
  F: FnMut(usize, &mut Vec<u8>, usize) -> Result<JsonbTag, E>,
  E: From<JsonbError>,
{
  build_array_with_depth(count, MAX_JSON_DEPTH, write_elem)
}

/// Builds a root binary JSONB array document enforcing explicit `max_depth`.
pub fn build_array_with_depth<F, E>(
  count: usize,
  max_depth: usize,
  mut write_elem: F,
) -> Result<JsonbDoc, E>
where
  F: FnMut(usize, &mut Vec<u8>, usize) -> Result<JsonbTag, E>,
  E: From<JsonbError>,
{
  let cap = count.min(4096).saturating_mul(16).saturating_add(16);
  let mut out = Vec::with_capacity(cap);
  out.push(JSONB_BIN_MAGIC);
  write_array_block_with_depth(count, &mut out, 0, max_depth, |idx, buf, child_depth| {
    write_elem(idx, buf, child_depth).map(JsonbTag::as_u32)
  })?;
  validate_container_with_depth(&out[1..], 0, max_depth)?;
  Ok(JsonbDoc::from_validated(LocalHipByt::from(out)))
}

/// Appends an array container block (without `JSONB_BIN_MAGIC`) into `out`.
pub fn write_array_with<F, E>(
  count: usize,
  out: &mut Vec<u8>,
  depth: usize,
  write_elem: F,
) -> Result<(), E>
where
  F: FnMut(usize, &mut Vec<u8>, usize) -> Result<JsonbTag, E>,
  E: From<JsonbError>,
{
  write_array_with_depth(count, out, depth, MAX_JSON_DEPTH, write_elem)
}

/// Appends an array container block (without `JSONB_BIN_MAGIC`) into `out`, enforcing `max_depth`.
pub fn write_array_with_depth<F, E>(
  count: usize,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
  mut write_elem: F,
) -> Result<(), E>
where
  F: FnMut(usize, &mut Vec<u8>, usize) -> Result<JsonbTag, E>,
  E: From<JsonbError>,
{
  write_array_block_with_depth(count, out, depth, max_depth, |idx, buf, child_depth| {
    write_elem(idx, buf, child_depth).map(JsonbTag::as_u32)
  })
}

pub(crate) fn write_array_block_with_depth<F, E>(
  count: usize,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
  mut write_elem: F,
) -> Result<(), E>
where
  F: FnMut(usize, &mut Vec<u8>, usize) -> Result<u32, E>,
  E: From<JsonbError>,
{
  if depth >= max_depth {
    return Err(JsonbError::DepthExceeded.into());
  }
  let header = pack_header(KIND_ARRAY, count)?;
  let saved_len = out.len();
  let res = (|| -> Result<(), E> {
    out.extend_from_slice(&header.to_le_bytes());
    let table_start = out.len();
    let table_len = count.checked_mul(4).ok_or(JsonbError::OffsetOverflow)?;
    let payload_start = table_start
      .checked_add(table_len)
      .ok_or(JsonbError::OffsetOverflow)?;
    out.resize(payload_start, 0);
    for idx in 0..count {
      let item_start = out.len();
      let tag = write_elem(idx, out, depth + 1)?;
      if out.len() < item_start {
        return Err(JsonbError::InvalidBinary("callback truncated output buffer").into());
      }
      let cumulative_end = out.len() - payload_start;
      let entry = pack_jentry(tag, cumulative_end)?;
      let pos = table_start + idx * 4;
      out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
    }
    Ok(())
  })();
  if res.is_err() {
    out.truncate(saved_len);
  }
  res
}

/// Builds a root binary JSONB object document from `(key, value)` items.
///
/// Keys are sorted in canonical `(len, bytes)` order and duplicate keys keep
/// the last occurrence. The callback receives `(value, buf, child_depth)` and
/// appends value payload bytes into `buf`, returning its [`JsonbTag`].
pub fn build_object_with<'a, V, I, F, E>(pairs: I, write_val: F) -> Result<JsonbDoc, E>
where
  I: IntoIterator<Item = (&'a str, V)>,
  F: FnMut(V, &mut Vec<u8>, usize) -> Result<JsonbTag, E>,
  E: From<JsonbError>,
{
  build_object_with_depth(pairs, MAX_JSON_DEPTH, write_val)
}

/// Builds a root binary JSONB object document enforcing explicit `max_depth`.
pub fn build_object_with_depth<'a, V, I, F, E>(
  pairs: I,
  max_depth: usize,
  write_val: F,
) -> Result<JsonbDoc, E>
where
  I: IntoIterator<Item = (&'a str, V)>,
  F: FnMut(V, &mut Vec<u8>, usize) -> Result<JsonbTag, E>,
  E: From<JsonbError>,
{
  let iter = pairs.into_iter();
  let (hint, _) = iter.size_hint();
  let cap = hint.min(4096).saturating_mul(24).saturating_add(16);
  let mut out = Vec::with_capacity(cap);
  out.push(JSONB_BIN_MAGIC);
  write_object_with_depth(iter, &mut out, 0, max_depth, write_val)?;
  validate_container_with_depth(&out[1..], 0, max_depth)?;
  Ok(JsonbDoc::from_validated(LocalHipByt::from(out)))
}

/// Appends an object container block (without `JSONB_BIN_MAGIC`) into `out`.
pub fn write_object_with<'a, V, I, F, E>(
  pairs: I,
  out: &mut Vec<u8>,
  depth: usize,
  write_val: F,
) -> Result<(), E>
where
  I: IntoIterator<Item = (&'a str, V)>,
  F: FnMut(V, &mut Vec<u8>, usize) -> Result<JsonbTag, E>,
  E: From<JsonbError>,
{
  write_object_with_depth(pairs, out, depth, MAX_JSON_DEPTH, write_val)
}

/// Appends an object container block (without `JSONB_BIN_MAGIC`) into `out`, enforcing `max_depth`.
pub fn write_object_with_depth<'a, V, I, F, E>(
  pairs: I,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
  mut write_val: F,
) -> Result<(), E>
where
  I: IntoIterator<Item = (&'a str, V)>,
  F: FnMut(V, &mut Vec<u8>, usize) -> Result<JsonbTag, E>,
  E: From<JsonbError>,
{
  if depth >= max_depth {
    return Err(JsonbError::DepthExceeded.into());
  }
  let mut sorted_li: Vec<(&'a str, V)> = pairs.into_iter().collect();
  sort_dedup_pairs(&mut sorted_li);
  write_sorted_object_block_with_depth(sorted_li, out, depth, max_depth, |val, buf, child_depth| {
    write_val(val, buf, child_depth).map(JsonbTag::as_u32)
  })
}

pub(crate) fn write_sorted_object_block_with_depth<V, F, E>(
  sorted_li: Vec<(&str, V)>,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
  mut write_val: F,
) -> Result<(), E>
where
  F: FnMut(V, &mut Vec<u8>, usize) -> Result<u32, E>,
  E: From<JsonbError>,
{
  if depth >= max_depth {
    return Err(JsonbError::DepthExceeded.into());
  }
  let count = sorted_li.len();
  let header = pack_header(KIND_OBJECT, count)?;
  let saved_len = out.len();
  let res = (|| -> Result<(), E> {
    out.extend_from_slice(&header.to_le_bytes());
    let table_start = out.len();
    let jentry_cnt = count.checked_mul(2).ok_or(JsonbError::CountOverflow)?;
    let table_len = jentry_cnt
      .checked_mul(4)
      .ok_or(JsonbError::OffsetOverflow)?;
    let payload_start = table_start
      .checked_add(table_len)
      .ok_or(JsonbError::OffsetOverflow)?;
    out.resize(payload_start, 0);

    for (idx, (key, _)) in sorted_li.iter().enumerate() {
      out.extend_from_slice(key.as_bytes());
      let cumulative_end = out.len() - payload_start;
      let entry = pack_jentry(TAG_STRING, cumulative_end)?;
      let pos = table_start + idx * 4;
      out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
    }

    for (idx, (_, val)) in sorted_li.into_iter().enumerate() {
      let item_start = out.len();
      let tag = write_val(val, out, depth + 1)?;
      if out.len() < item_start {
        return Err(JsonbError::InvalidBinary("callback truncated output buffer").into());
      }
      let cumulative_end = out.len() - payload_start;
      let entry = pack_jentry(tag, cumulative_end)?;
      let pos = table_start + (count + idx) * 4;
      out[pos..pos + 4].copy_from_slice(&entry.to_le_bytes());
    }
    Ok(())
  })();
  if res.is_err() {
    out.truncate(saved_len);
  }
  res
}

/// Builds a root scalar binary JSONB document using a callback writer.
///
/// The callback must write a single scalar payload and return a non-container
/// [`JsonbTag`].
pub fn build_scalar_with<F, E>(write_scalar: F) -> Result<JsonbDoc, E>
where
  F: FnOnce(&mut Vec<u8>) -> Result<JsonbTag, E>,
  E: From<JsonbError>,
{
  let mut out = Vec::with_capacity(24);
  out.push(JSONB_BIN_MAGIC);
  let header = (KIND_SCALAR << KIND_SHIFT) | 1;
  out.extend_from_slice(&header.to_le_bytes());
  let entry_pos = out.len();
  out.extend_from_slice(&0_u32.to_le_bytes());
  let payload_start = out.len();
  let tag = write_scalar(&mut out)?;
  if out.len() < payload_start {
    return Err(JsonbError::InvalidBinary("callback truncated output buffer").into());
  }
  if tag == JsonbTag::Container {
    return Err(JsonbError::InvalidBinary("scalar document cannot hold nested container").into());
  }
  let payload_len = out.len() - payload_start;
  let entry = encode_jentry(tag, payload_len)?;
  validate_written_leaf(tag, &out[payload_start..])?;
  out[entry_pos..entry_pos + 4].copy_from_slice(&entry.to_le_bytes());
  Ok(JsonbDoc::from_validated(LocalHipByt::from(out)))
}

/// Embeds an already validated [`JsonbRef`] into an enclosing container payload
/// buffer at nesting `depth`.
///
/// Enforces remaining nesting depth (`depth + view.depth() <= MAX_JSON_DEPTH` for
/// containers) and unwraps root scalar documents into inline scalar payloads so
/// nested scalar wrappers are never emitted.
pub fn write_embedded_jsonb(
  view: JsonbRef<'_>,
  out: &mut Vec<u8>,
  depth: usize,
) -> Result<JsonbTag, JsonbError> {
  write_embedded_jsonb_with_depth(view, out, depth, MAX_JSON_DEPTH)
}

/// Embeds an already validated [`JsonbRef`] into an enclosing container payload
/// buffer at nesting `depth`, enforcing `max_depth`.
pub fn write_embedded_jsonb_with_depth(
  view: JsonbRef<'_>,
  out: &mut Vec<u8>,
  depth: usize,
  max_depth: usize,
) -> Result<JsonbTag, JsonbError> {
  if depth > max_depth {
    return Err(JsonbError::DepthExceeded);
  }
  let container = view.container_bytes();
  let (kind_tag, _) = view.container().header();
  if kind_tag != KIND_SCALAR {
    if depth.saturating_add(view.depth()) > max_depth {
      return Err(JsonbError::DepthExceeded);
    }
    out.extend_from_slice(container);
    return Ok(JsonbTag::Container);
  }
  let entry =
    read_jentry(container, 0).ok_or(JsonbError::InvalidBinary("missing scalar jentry"))?;
  let payload_len = (entry & OFF_MASK) as usize;
  let payload = container
    .get(8..8 + payload_len)
    .ok_or(JsonbError::InvalidBinary("truncated scalar jentry payload"))?;
  let raw_tag = entry >> TAG_SHIFT;
  let tag = match raw_tag {
    0 => JsonbTag::Null,
    1 => JsonbTag::False,
    2 => JsonbTag::True,
    3 => JsonbTag::Int64,
    4 => JsonbTag::Number,
    5 => JsonbTag::String,
    _ => return Err(JsonbError::InvalidBinary("invalid scalar entry tag")),
  };
  out.extend_from_slice(payload);
  Ok(tag)
}

fn validate_written_leaf(tag: JsonbTag, payload: &[u8]) -> Result<(), JsonbError> {
  match tag {
    JsonbTag::Null | JsonbTag::False | JsonbTag::True => {
      if !payload.is_empty() {
        return Err(JsonbError::InvalidBinary(
          "null or boolean entry must have empty payload",
        ));
      }
    }
    JsonbTag::Int64 => {
      if payload.len() != 8 {
        return Err(JsonbError::InvalidBinary("int64 entry must be 8 bytes"));
      }
    }
    JsonbTag::String => {
      from_utf8(payload).map_err(|_| JsonbError::InvalidBinary("invalid utf-8 in string entry"))?;
    }
    JsonbTag::Number => {
      if !is_json_number(payload) {
        return Err(JsonbError::InvalidBinary("invalid number token payload"));
      }
    }
    JsonbTag::Container => {}
  }
  Ok(())
}
