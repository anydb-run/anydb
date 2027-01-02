//! Compact inline value codecs (`ENC_INLINE`) for small collections (`len <= 32`, `<= 512 B`).
//!
//! Layout per inline collection body (following `expiry_le8 || tag`):
//! - Byte `0`: [`ENC_INLINE`] (`1`), distinguishing inline values from [`ENC_OUTLINE`] (`0`).
//! - Varint `count` (`1..=32`) using canonical minimal LEB128 encoding.
//! - Entries:
//!   - Hash: sorted strictly ascending by `field` (`field_len || field || val_len || val`).
//!   - Set: sorted strictly ascending by `member` (`member_len || member`).
//!   - ZSet: sorted strictly ascending by `(encode_ord_score(score), member)`
//!     (`member_len || member || score_le8`), rejecting NaN and `-0.0`.
//!   - List: positional head-to-tail order (`item_len || item`).

use super::{
  Failure, Result,
  zset::{decode_score_val, encode_ord_score, encode_score_val},
};

/// Owned `(field, value)` pair for inline hash storage.
pub(super) type InlinePair = (Vec<u8>, Vec<u8>);
/// Borrowed `(field, value)` pair for inline hash encoding.
pub(super) type InlineRefPair<'a> = (&'a [u8], &'a [u8]);
/// Owned `(member, score)` pair for inline sorted-set storage.
pub(super) type InlineZsetItem = (Vec<u8>, f64);

struct ZsetEncodeRef<'a> {
  member: &'a [u8],
  ord: [u8; 8],
  score_le: [u8; 8],
}

/// Value header tag for outline instance-backed collections (`InstanceHead` / `ListHead`).
pub(crate) const ENC_OUTLINE: u8 = 0;
/// Value header tag for inline packed collections stored inside the main KV row.
pub(crate) const ENC_INLINE: u8 = 1;
/// Maximum element count eligible for `ENC_INLINE`.
pub(super) const INLINE_MAX_LEN: usize = 32;
/// Maximum encoded body byte length (including `ENC_INLINE` byte) eligible for `ENC_INLINE`.
pub(super) const INLINE_MAX_BYTES: usize = 512;

fn push_var_u32(out: &mut Vec<u8>, mut val: u32) {
  loop {
    let byte = (val & 0x7F) as u8;
    val >>= 7;
    if val == 0 {
      out.push(byte);
      break;
    }
    out.push(byte | 0x80);
  }
}

fn take_var_u32(raw: &[u8], at: &mut usize) -> Result<u32> {
  let mut val = 0_u32;
  let mut shift = 0_u32;
  for step in 0..5_usize {
    let byte = *raw.get(*at).ok_or(Failure::Storage)?;
    *at += 1;
    if step == 4 && (byte & 0xF0) != 0 {
      return Err(Failure::Storage);
    }
    let low = u32::from(byte & 0x7F);
    if step > 0 && byte < 0x80 && low == 0 {
      // Reject non-canonical overlong varint encodings.
      return Err(Failure::Storage);
    }
    val |= low << shift;
    if (byte & 0x80) == 0 {
      return Ok(val);
    }
    shift += 7;
  }
  Err(Failure::Storage)
}

fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
  let len = u32::try_from(bytes.len()).map_err(|_| Failure::Storage)?;
  push_var_u32(out, len);
  out.extend_from_slice(bytes);
  Ok(())
}

fn take_bytes<'a>(raw: &'a [u8], at: &mut usize) -> Result<&'a [u8]> {
  let len = usize::try_from(take_var_u32(raw, at)?).map_err(|_| Failure::Storage)?;
  let end = (*at).checked_add(len).ok_or(Failure::Storage)?;
  let slice = raw.get(*at..end).ok_or(Failure::Storage)?;
  *at = end;
  Ok(slice)
}

fn take_inline_count(body: &[u8], at: &mut usize) -> Result<usize> {
  if body.len() > INLINE_MAX_BYTES || body.first().copied() != Some(ENC_INLINE) {
    return Err(Failure::Storage);
  }
  *at = 1;
  let cnt = usize::try_from(take_var_u32(body, at)?).map_err(|_| Failure::Storage)?;
  if cnt == 0 || cnt > INLINE_MAX_LEN {
    return Err(Failure::Storage);
  }
  Ok(cnt)
}

/// Encodes sorted unique hash `(field, value)` pairs if within `len <= 32 && <= 512 B`.
pub(super) fn try_encode_inline_hash<'a, I>(count: usize, entries: I) -> Result<Option<Vec<u8>>>
where
  I: IntoIterator<Item = (&'a [u8], &'a [u8])>,
{
  if count == 0 || count > INLINE_MAX_LEN {
    return Ok(None);
  }
  let mut out = Vec::with_capacity(64);
  out.push(ENC_INLINE);
  push_var_u32(&mut out, count as u32);
  let mut prev: Option<&[u8]> = None;
  let mut written = 0_usize;
  for (field, value) in entries {
    if prev.is_some_and(|p| p >= field) {
      return Err(Failure::Storage);
    }
    prev = Some(field);
    if field.len() > INLINE_MAX_BYTES || value.len() > INLINE_MAX_BYTES {
      return Ok(None);
    }
    push_bytes(&mut out, field)?;
    push_bytes(&mut out, value)?;
    if out.len() > INLINE_MAX_BYTES {
      return Ok(None);
    }
    written += 1;
  }
  if written != count {
    return Err(Failure::Storage);
  }
  Ok(Some(out))
}

/// Encodes an unsorted slice of unique hash entries by sorting a copy of references.
pub(super) fn try_encode_inline_hash_unsorted(entries: &[InlinePair]) -> Result<Option<Vec<u8>>> {
  if entries.is_empty() || entries.len() > INLINE_MAX_LEN {
    return Ok(None);
  }
  let mut refs: Vec<InlineRefPair<'_>> = entries
    .iter()
    .map(|(f, v)| (f.as_slice(), v.as_slice()))
    .collect();
  refs.sort_unstable_by(|a, b| a.0.cmp(b.0));
  try_encode_inline_hash(refs.len(), refs)
}

/// Decodes a validated inline hash body into sorted `(field, value)` pairs.
pub(super) fn decode_inline_hash(body: &[u8]) -> Result<Vec<InlinePair>> {
  let mut at = 0_usize;
  let cnt = take_inline_count(body, &mut at)?;
  let mut out: Vec<InlinePair> = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let field = take_bytes(body, &mut at)?;
    if let Some((prev, _)) = out.last()
      && prev.as_slice() >= field
    {
      return Err(Failure::Storage);
    }
    let val = take_bytes(body, &mut at)?;
    out.push((field.to_vec(), val.to_vec()));
  }
  if at != body.len() {
    return Err(Failure::Storage);
  }
  Ok(out)
}

/// Looks up one field inside an inline hash body without allocating.
pub(crate) fn inline_hash_get<'a>(body: &'a [u8], target: &[u8]) -> Result<Option<&'a [u8]>> {
  let mut at = 0_usize;
  let cnt = take_inline_count(body, &mut at)?;
  let mut found = None;
  let mut prev: Option<&[u8]> = None;
  for _ in 0..cnt {
    let field = take_bytes(body, &mut at)?;
    if prev.is_some_and(|p| p >= field) {
      return Err(Failure::Storage);
    }
    prev = Some(field);
    let val = take_bytes(body, &mut at)?;
    if field == target {
      found = Some(val);
    }
  }
  if at != body.len() {
    return Err(Failure::Storage);
  }
  Ok(found)
}

/// Encodes sorted unique set members if within `len <= 32 && <= 512 B`.
pub(super) fn try_encode_inline_set<'a, I>(count: usize, members: I) -> Result<Option<Vec<u8>>>
where
  I: IntoIterator<Item = &'a [u8]>,
{
  if count == 0 || count > INLINE_MAX_LEN {
    return Ok(None);
  }
  let mut out = Vec::with_capacity(64);
  out.push(ENC_INLINE);
  push_var_u32(&mut out, count as u32);
  let mut prev: Option<&[u8]> = None;
  let mut written = 0_usize;
  for member in members {
    if prev.is_some_and(|p| p >= member) {
      return Err(Failure::Storage);
    }
    prev = Some(member);
    if member.len() > INLINE_MAX_BYTES {
      return Ok(None);
    }
    push_bytes(&mut out, member)?;
    if out.len() > INLINE_MAX_BYTES {
      return Ok(None);
    }
    written += 1;
  }
  if written != count {
    return Err(Failure::Storage);
  }
  Ok(Some(out))
}

/// Encodes an unsorted slice of unique set members.
pub(super) fn try_encode_inline_set_unsorted(members: &[Vec<u8>]) -> Result<Option<Vec<u8>>> {
  if members.is_empty() || members.len() > INLINE_MAX_LEN {
    return Ok(None);
  }
  let mut refs: Vec<&[u8]> = members.iter().map(Vec::as_slice).collect();
  refs.sort_unstable();
  try_encode_inline_set(refs.len(), refs)
}

/// Decodes a validated inline set body into sorted unique members.
pub(super) fn decode_inline_set(body: &[u8]) -> Result<Vec<Vec<u8>>> {
  let mut at = 0_usize;
  let cnt = take_inline_count(body, &mut at)?;
  let mut out: Vec<Vec<u8>> = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let member = take_bytes(body, &mut at)?;
    if let Some(prev) = out.last()
      && prev.as_slice() >= member
    {
      return Err(Failure::Storage);
    }
    out.push(member.to_vec());
  }
  if at != body.len() {
    return Err(Failure::Storage);
  }
  Ok(out)
}

/// Checks membership inside an inline set body without allocating.
pub(super) fn inline_set_contains(body: &[u8], target: &[u8]) -> Result<bool> {
  let mut at = 0_usize;
  let cnt = take_inline_count(body, &mut at)?;
  let mut found = false;
  let mut prev: Option<&[u8]> = None;
  for _ in 0..cnt {
    let member = take_bytes(body, &mut at)?;
    if prev.is_some_and(|p| p >= member) {
      return Err(Failure::Storage);
    }
    prev = Some(member);
    if member == target {
      found = true;
    }
  }
  if at != body.len() {
    return Err(Failure::Storage);
  }
  Ok(found)
}

/// Encodes an unsorted slice of unique `(member, score)` zset pairs if within `len <= 32 && <= 512 B`.
pub(super) fn try_encode_inline_zset(items: &[InlineZsetItem]) -> Result<Option<Vec<u8>>> {
  if items.is_empty() || items.len() > INLINE_MAX_LEN {
    return Ok(None);
  }
  let mut refs: Vec<ZsetEncodeRef<'_>> = Vec::with_capacity(items.len());
  for (member, score) in items {
    let ord = encode_ord_score(*score)?;
    refs.push(ZsetEncodeRef {
      member: member.as_slice(),
      ord,
      score_le: encode_score_val(*score),
    });
  }
  refs.sort_unstable_by(|a, b| a.ord.cmp(&b.ord).then_with(|| a.member.cmp(b.member)));
  // Reject duplicate members cleanly.
  let mut by_mem: Vec<&[u8]> = refs.iter().map(|r| r.member).collect();
  by_mem.sort_unstable();
  if by_mem.windows(2).any(|w| w[0] == w[1]) {
    return Err(Failure::Storage);
  }
  let mut out = Vec::with_capacity(64);
  out.push(ENC_INLINE);
  push_var_u32(&mut out, refs.len() as u32);
  for item in refs {
    if item.member.len() > INLINE_MAX_BYTES {
      return Ok(None);
    }
    push_bytes(&mut out, item.member)?;
    out.extend_from_slice(&item.score_le);
    if out.len() > INLINE_MAX_BYTES {
      return Ok(None);
    }
  }
  Ok(Some(out))
}

/// Decodes a validated inline zset body into score-sorted `(member, score)` pairs.
pub(super) fn decode_inline_zset(body: &[u8]) -> Result<Vec<InlineZsetItem>> {
  let mut at = 0_usize;
  let cnt = take_inline_count(body, &mut at)?;
  let mut out: Vec<InlineZsetItem> = Vec::with_capacity(cnt);
  let mut prev_ord: Option<[u8; 8]> = None;
  for _ in 0..cnt {
    let member = take_bytes(body, &mut at)?;
    let end = at.checked_add(8).ok_or(Failure::Storage)?;
    let score_raw = body.get(at..end).ok_or(Failure::Storage)?;
    at = end;
    let score = decode_score_val(score_raw)?;
    let ord = encode_ord_score(score)?;
    if let (Some(po), Some((pm, _))) = (prev_ord, out.last())
      && (po, pm.as_slice()) >= (ord, member)
    {
      return Err(Failure::Storage);
    }
    prev_ord = Some(ord);
    out.push((member.to_vec(), score));
  }
  if at != body.len() {
    return Err(Failure::Storage);
  }
  if out.len() > 1 {
    let mut mems: Vec<&[u8]> = out.iter().map(|(m, _)| m.as_slice()).collect();
    mems.sort_unstable();
    if mems.windows(2).any(|w| w[0] == w[1]) {
      return Err(Failure::Storage);
    }
  }
  Ok(out)
}

/// Looks up one member's score inside an inline zset body without allocating.
pub(super) fn inline_zset_score(body: &[u8], target: &[u8]) -> Result<Option<f64>> {
  let mut at = 0_usize;
  let cnt = take_inline_count(body, &mut at)?;
  let mut found = None;
  for _ in 0..cnt {
    let member = take_bytes(body, &mut at)?;
    let end = at.checked_add(8).ok_or(Failure::Storage)?;
    let score_raw = body.get(at..end).ok_or(Failure::Storage)?;
    at = end;
    let score = decode_score_val(score_raw)?;
    if member == target {
      found = Some(score);
    }
  }
  if at != body.len() {
    return Err(Failure::Storage);
  }
  Ok(found)
}

/// Encodes positional list items if within `len <= 32 && <= 512 B`.
pub(super) fn try_encode_inline_list<'a, I>(count: usize, items: I) -> Result<Option<Vec<u8>>>
where
  I: IntoIterator<Item = &'a [u8]>,
{
  if count == 0 || count > INLINE_MAX_LEN {
    return Ok(None);
  }
  let mut out = Vec::with_capacity(64);
  out.push(ENC_INLINE);
  push_var_u32(&mut out, count as u32);
  let mut written = 0_usize;
  for item in items {
    if item.len() > INLINE_MAX_BYTES {
      return Ok(None);
    }
    push_bytes(&mut out, item)?;
    if out.len() > INLINE_MAX_BYTES {
      return Ok(None);
    }
    written += 1;
  }
  if written != count {
    return Err(Failure::Storage);
  }
  Ok(Some(out))
}

/// Decodes a validated inline list body into head-to-tail elements.
pub(super) fn decode_inline_list(body: &[u8]) -> Result<Vec<Vec<u8>>> {
  let mut at = 0_usize;
  let cnt = take_inline_count(body, &mut at)?;
  let mut out = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let elem = take_bytes(body, &mut at)?;
    out.push(elem.to_vec());
  }
  if at != body.len() {
    return Err(Failure::Storage);
  }
  Ok(out)
}
