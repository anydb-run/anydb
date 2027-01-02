//! Order-preserving stream key/value codecs, ID arithmetic, and metadata header.

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::StreamId;
use itoa::Buffer;

use super::super::{Failure, Result};

/// Main-key type tag separating streams from path hashes and other types.
pub(in crate::storage) const TAG_STREAM: u8 = 6;
/// Subkey domain tag isolating stream entry subkeys from other collections.
pub(in crate::storage) const STREAM_SUBKEY_TAG: u8 = b'X';
/// Fixed stream header body: 16-byte instance + 8-byte len + 3×16-byte IDs + 8-byte added.
pub(super) const STREAM_HEAD_LEN: usize = 80;
/// Minimum possible stream entry identifier (`0-0`).
pub(in crate::storage) const ZERO_ID: StreamId = StreamId::new(0, 0);
/// Maximum possible stream entry identifier (`u64::MAX-u64::MAX`).
pub(super) const MAX_ID: StreamId = StreamId::new(u64::MAX, u64::MAX);

pub(in crate::storage) const INVALID_ID: Failure =
  Failure::Command("ERR Invalid stream ID specified as stream command argument");
pub(super) const ID_MUST_BE_GT_ZERO: Failure =
  Failure::Command("ERR The ID specified in XADD must be greater than 0-0");
pub(super) const ID_NOT_GREATER: Failure = Failure::Command(
  "ERR The ID specified in XADD is equal or smaller than the target stream top item",
);
pub(super) const ID_EXHAUSTED: Failure =
  Failure::Command("ERR The stream has exhausted the last possible ID, unable to add more items");

/// Live metadata stored in a stream's main key value.
#[derive(Clone, Copy)]
pub(in crate::storage) struct StreamHead {
  pub(in crate::storage) expiry: u64,
  pub(in crate::storage) instance: u128,
  pub(in crate::storage) len: u64,
  pub(in crate::storage) last_id: StreamId,
  pub(in crate::storage) first_id: StreamId,
  pub(in crate::storage) max_deleted_id: StreamId,
  pub(in crate::storage) entries_added: u64,
}

impl StreamHead {
  /// Creates an empty stream metadata header with a fresh instance id.
  pub(in crate::storage) const fn new(expiry: u64, instance: u128) -> Self {
    Self {
      expiry,
      instance,
      len: 0,
      last_id: ZERO_ID,
      first_id: ZERO_ID,
      max_deleted_id: ZERO_ID,
      entries_added: 0,
    }
  }

  /// Encodes the fixed-size 80-byte stream metadata body.
  pub(in crate::storage) fn encode(&self) -> [u8; STREAM_HEAD_LEN] {
    let mut out = [0_u8; STREAM_HEAD_LEN];
    out[..16].copy_from_slice(&self.instance.to_le_bytes());
    out[16..24].copy_from_slice(&self.len.to_le_bytes());
    out[24..40].copy_from_slice(&self.last_id.to_wire());
    out[40..56].copy_from_slice(&self.first_id.to_wire());
    out[56..72].copy_from_slice(&self.max_deleted_id.to_wire());
    out[72..80].copy_from_slice(&self.entries_added.to_le_bytes());
    out
  }

  /// Decodes the fixed-size 80-byte stream metadata body with an outer expiry.
  pub(in crate::storage) fn decode(expiry: u64, body: &[u8]) -> Result<Self> {
    if body.len() != STREAM_HEAD_LEN {
      return Err(Failure::Storage);
    }
    let instance = u128::from_le_bytes(body[..16].try_into().map_err(|_| Failure::Storage)?);
    let len = u64::from_le_bytes(body[16..24].try_into().map_err(|_| Failure::Storage)?);
    let last_id = decode_id_wire(&body[24..40])?;
    let first_id = decode_id_wire(&body[40..56])?;
    let max_deleted_id = decode_id_wire(&body[56..72])?;
    let entries_added = u64::from_le_bytes(body[72..80].try_into().map_err(|_| Failure::Storage)?);
    Ok(Self {
      expiry,
      instance,
      len,
      last_id,
      first_id,
      max_deleted_id,
      entries_added,
    })
  }
}

/// ID specification accepted by `XADD`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AddId {
  Auto,
  AutoSeq(u64),
  Explicit(StreamId),
}

/// Builds the full storage subkey for one stream entry id inside `base`.
pub(in crate::storage) fn entry_subkey(base: &[u8], id: StreamId) -> Vec<u8> {
  let mut out = Vec::with_capacity(base.len() + 16);
  out.extend_from_slice(base);
  out.extend_from_slice(&id.to_wire());
  out
}

/// Decodes a 16-byte big-endian wire identifier into a [`StreamId`].
pub(in crate::storage) fn decode_id_wire(raw: &[u8]) -> Result<StreamId> {
  if raw.len() != 16 {
    return Err(Failure::Storage);
  }
  let ms = u64::from_be_bytes(raw[..8].try_into().map_err(|_| Failure::Storage)?);
  let seq = u64::from_be_bytes(raw[8..16].try_into().map_err(|_| Failure::Storage)?);
  Ok(StreamId::new(ms, seq))
}

/// Extracts the [`StreamId`] suffix from a full entry subkey under `base`.
pub(in crate::storage) fn decode_subkey_id(base: &[u8], full_key: &[u8]) -> Result<StreamId> {
  let rest = full_key.strip_prefix(base).ok_or(Failure::Storage)?;
  decode_id_wire(rest)
}

/// Formats a stream identifier as canonical ASCII `<ms>-<seq>`.
pub(in crate::storage) fn format_id(id: StreamId) -> Vec<u8> {
  let mut ms_buf = Buffer::new();
  let mut seq_buf = Buffer::new();
  let ms = ms_buf.format(id.ms).as_bytes();
  let seq = seq_buf.format(id.seq).as_bytes();
  let mut out = Vec::with_capacity(ms.len() + 1 + seq.len());
  out.extend_from_slice(ms);
  out.push(b'-');
  out.extend_from_slice(seq);
  out
}

/// Returns the smallest stream id strictly greater than `id`, if one exists.
pub(in crate::storage) const fn next_id(id: StreamId) -> Option<StreamId> {
  if id.seq < u64::MAX {
    Some(StreamId::new(id.ms, id.seq + 1))
  } else if id.ms < u64::MAX {
    Some(StreamId::new(id.ms + 1, 0))
  } else {
    None
  }
}

/// Returns the largest stream id strictly smaller than `id`, if one exists.
pub(in crate::storage) const fn prev_id(id: StreamId) -> Option<StreamId> {
  if id.seq > 0 {
    Some(StreamId::new(id.ms, id.seq - 1))
  } else if id.ms > 0 {
    Some(StreamId::new(id.ms - 1, u64::MAX))
  } else {
    None
  }
}

/// Resolves the next monotonic entry id for `XADD`.
pub(super) fn resolve_add_id(spec: AddId, last_id: StreamId, now_ms: u64) -> Result<StreamId> {
  match spec {
    AddId::Auto => {
      if now_ms > last_id.ms {
        let seq = u64::from(now_ms == 0 && last_id == ZERO_ID);
        Ok(StreamId::new(now_ms, seq))
      } else {
        next_id(last_id).ok_or(ID_EXHAUSTED)
      }
    }
    AddId::AutoSeq(ms) => {
      if ms > last_id.ms {
        let seq = u64::from(ms == 0 && last_id == ZERO_ID);
        Ok(StreamId::new(ms, seq))
      } else if ms == last_id.ms {
        let seq = last_id.seq.checked_add(1).ok_or(ID_EXHAUSTED)?;
        Ok(StreamId::new(ms, seq))
      } else {
        Err(ID_NOT_GREATER)
      }
    }
    AddId::Explicit(id) => {
      if id == ZERO_ID {
        return Err(ID_MUST_BE_GT_ZERO);
      }
      if id <= last_id {
        return Err(ID_NOT_GREATER);
      }
      Ok(id)
    }
  }
}

fn parse_u64_strict(raw: &[u8]) -> Result<u64> {
  if raw.is_empty() || matches!(raw, [b'0', _, ..]) || !raw.iter().all(u8::is_ascii_digit) {
    return Err(INVALID_ID);
  }
  str::from_utf8(raw)
    .ok()
    .and_then(|s| s.parse::<u64>().ok())
    .ok_or(INVALID_ID)
}

/// Parses an `XADD` id argument (`*`, `<ms>-*`, `<ms>-<seq>`, or `<ms>`).
pub(super) fn parse_add_id(raw: &[u8]) -> Result<AddId> {
  if raw == b"*" {
    return Ok(AddId::Auto);
  }
  let Some(pos) = raw.iter().position(|&b| b == b'-') else {
    return Ok(AddId::Explicit(StreamId::new(parse_u64_strict(raw)?, 0)));
  };
  let ms = parse_u64_strict(&raw[..pos])?;
  let rhs = &raw[pos + 1..];
  if rhs == b"*" {
    Ok(AddId::AutoSeq(ms))
  } else {
    Ok(AddId::Explicit(StreamId::new(ms, parse_u64_strict(rhs)?)))
  }
}

/// Parses an exact stream id (`<ms>` with default seq 0, or `<ms>-<seq>`).
pub(in crate::storage) fn parse_exact_id(raw: &[u8]) -> Result<StreamId> {
  let Some(pos) = raw.iter().position(|&b| b == b'-') else {
    return Ok(StreamId::new(parse_u64_strict(raw)?, 0));
  };
  let ms = parse_u64_strict(&raw[..pos])?;
  let seq = parse_u64_strict(&raw[pos + 1..])?;
  Ok(StreamId::new(ms, seq))
}

/// Parses a range bound (`-`, `+`, `<id>`, or `(<id>`).
///
/// Returns `Ok(None)` when an exclusive bound falls outside `[0-0, MAX_ID]`.
pub(in crate::storage) fn parse_range_bound(raw: &[u8], is_end: bool) -> Result<Option<StreamId>> {
  if raw == b"-" {
    return Ok(Some(ZERO_ID));
  }
  if raw == b"+" {
    return Ok(Some(MAX_ID));
  }
  let (inner, exclude) = match raw.strip_prefix(b"(") {
    Some(rest) => {
      if rest.is_empty() || rest == b"-" || rest == b"+" {
        return Err(INVALID_ID);
      }
      (rest, true)
    }
    None => (raw, false),
  };
  let id = match inner.iter().position(|&b| b == b'-') {
    None => {
      let ms = parse_u64_strict(inner)?;
      let seq = if is_end && !exclude { u64::MAX } else { 0 };
      StreamId::new(ms, seq)
    }
    Some(pos) => {
      let ms = parse_u64_strict(&inner[..pos])?;
      let seq = parse_u64_strict(&inner[pos + 1..])?;
      StreamId::new(ms, seq)
    }
  };
  if exclude {
    Ok(if is_end { prev_id(id) } else { next_id(id) })
  } else {
    Ok(Some(id))
  }
}

fn push_len_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
  let len = u32::try_from(bytes.len()).map_err(|_| Failure::Storage)?;
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(bytes);
  Ok(())
}

/// Encodes command field/value argument pairs into one entry value blob.
pub(super) fn encode_entry_pairs(pairs: &[CmdArg<'_>]) -> Result<Vec<u8>> {
  let pair_cnt = u32::try_from(pairs.len() / 2).map_err(|_| Failure::Storage)?;
  let body_len: usize = pairs.iter().map(|a| 4 + a.as_bytes().len()).sum();
  let mut out = Vec::with_capacity(4 + body_len);
  out.extend_from_slice(&pair_cnt.to_le_bytes());
  for [field, value] in pairs.as_chunks::<2>().0 {
    push_len_bytes(&mut out, field.as_bytes())?;
    push_len_bytes(&mut out, value.as_bytes())?;
  }
  Ok(out)
}

/// Encodes a flat snapshot field/value vector into one entry value blob.
pub(super) fn encode_entry_flat(flat: &[Vec<u8>]) -> Result<Vec<u8>> {
  if flat.is_empty() || !flat.len().is_multiple_of(2) {
    return Err(Failure::Storage);
  }
  let pair_cnt = u32::try_from(flat.len() / 2).map_err(|_| Failure::Storage)?;
  let body_len: usize = flat.iter().map(|b| 4 + b.len()).sum();
  let mut out = Vec::with_capacity(4 + body_len);
  out.extend_from_slice(&pair_cnt.to_le_bytes());
  for item in flat {
    push_len_bytes(&mut out, item)?;
  }
  Ok(out)
}

fn read_chunk<'a>(raw: &'a [u8], pos: &mut usize) -> Result<&'a [u8]> {
  let len_end = pos.checked_add(4).ok_or(Failure::Storage)?;
  let len_bytes: [u8; 4] = raw
    .get(*pos..len_end)
    .ok_or(Failure::Storage)?
    .try_into()
    .map_err(|_| Failure::Storage)?;
  let len = usize::try_from(u32::from_le_bytes(len_bytes)).map_err(|_| Failure::Storage)?;
  let end = len_end.checked_add(len).ok_or(Failure::Storage)?;
  let slice = raw.get(len_end..end).ok_or(Failure::Storage)?;
  *pos = end;
  Ok(slice)
}

/// Decodes one stored entry into the RESP pair `[id, [field, value, ...]]`.
pub(in crate::storage) fn decode_entry_reply(id: StreamId, raw: &[u8]) -> Result<Reply> {
  if raw.len() < 4 {
    return Err(Failure::Storage);
  }
  let pair_cnt = usize::try_from(u32::from_le_bytes(
    raw[..4].try_into().map_err(|_| Failure::Storage)?,
  ))
  .map_err(|_| Failure::Storage)?;
  let item_cnt = pair_cnt.checked_mul(2).ok_or(Failure::Storage)?;
  let mut pos = 4_usize;
  let mut items = Vec::with_capacity(item_cnt.min(64));
  for _ in 0..item_cnt {
    items.push(Reply::Bulk(read_chunk(raw, &mut pos)?.to_vec()));
  }
  if pos != raw.len() {
    return Err(Failure::Storage);
  }
  Ok(Reply::Array(vec![
    Reply::Bulk(format_id(id)),
    Reply::Array(items),
  ]))
}
