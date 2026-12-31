//! Binary codecs, subkey builders, and ID helpers for stream consumer groups.
//!
//! All subkeys are scoped to the live stream `instance` from `storage/stream/`
//! (`TAG_STREAM = 6`, `STREAM_SUBKEY_TAG = b'X'`) so deleting, overwriting, or
//! expiring a stream isolates every retired group, consumer, and PEL record.
//! Consumer and PEL subkeys are additionally scoped to a random 128-bit
//! `group_id` so `XGROUP DESTROY` isolates stale records in O(1).

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_repl::StreamId;
use itoa::Buffer;

use super::super::{Failure, INSTANCE_ID_LEN, Result, instance_subkey_prefix};

/// Fixed stream header body width matching `storage/stream/codec.rs`.
pub(super) const STREAM_HEAD_LEN: usize = 80;
/// Fixed group metadata body width: 16-byte group id + 16-byte last id + flag + 3x8-byte counters.
pub(in crate::storage) const GROUP_META_LEN: usize = 57;
/// Fixed consumer metadata body width: seen_time + active_time + pel_len.
pub(in crate::storage) const CONSUMER_META_LEN: usize = 24;
/// Minimum PEL value header width: delivery_time + delivery_count + consumer_len.
const PEL_HEAD_LEN: usize = 20;

/// Subkey domain tag for group metadata (`[key, b'G', instance, group]`).
pub(in crate::storage) const STREAM_GROUP_TAG: u8 = b'G';
/// Subkey domain tag for consumer metadata (`[key, b'C', instance, group_id, consumer]`).
pub(in crate::storage) const STREAM_CONSUMER_TAG: u8 = b'C';
/// Subkey domain tag for group PEL entries (`[key, b'L', instance, group_id, id_wire]`).
pub(in crate::storage) const STREAM_PEL_TAG: u8 = b'L';
/// Subkey domain tag for per-consumer PEL index (`[key, b'O', instance, group_id, len_be4, consumer, id_wire]`).
pub(in crate::storage) const STREAM_CPEL_TAG: u8 = b'O';

/// Minimum possible stream entry identifier (`0-0`).
pub(super) const ZERO_ID: StreamId = StreamId::new(0, 0);
/// Maximum possible stream entry identifier (`u64::MAX-u64::MAX`).
pub(super) const MAX_ID: StreamId = StreamId::new(u64::MAX, u64::MAX);

pub(super) const INVALID_ID: Failure =
  Failure::Command("ERR Invalid stream ID specified as stream command argument");
pub(super) const NO_SUCH_KEY: Failure = Failure::Command("ERR no such key");
pub(super) const NO_GROUP: Failure =
  Failure::Command("NOGROUP No such key or consumer group in stream");
pub(super) const BUSY_GROUP: Failure =
  Failure::Command("BUSYGROUP Consumer Group name already exists");
pub(super) const CREATE_REQUIRES_KEY: Failure = Failure::Command(
  "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.",
);

/// Mirror of `storage/stream/codec.rs::StreamHead` (exact 80-byte layout).
#[derive(Clone, Copy)]
pub(super) struct StreamMeta {
  pub(super) expiry: u64,
  pub(super) instance: u128,
  pub(super) len: u64,
  pub(super) last_id: StreamId,
  pub(super) first_id: StreamId,
  pub(super) max_deleted_id: StreamId,
  pub(super) entries_added: u64,
}

impl StreamMeta {
  /// Builds an empty persistent stream metadata header with a fresh instance id.
  pub(super) const fn new(expiry: u64, instance: u128) -> Self {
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
  pub(super) fn encode(&self) -> [u8; STREAM_HEAD_LEN] {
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
  pub(super) fn decode(expiry: u64, body: &[u8]) -> Result<Self> {
    if body.len() != STREAM_HEAD_LEN {
      return Err(Failure::Storage);
    }
    let instance = read_u128_le(body, 0)?;
    let len = read_u64_le(body, 16)?;
    let last_id = decode_id_wire(&body[24..40])?;
    let first_id = decode_id_wire(&body[40..56])?;
    let max_deleted_id = decode_id_wire(&body[56..72])?;
    let entries_added = read_u64_le(body, 72)?;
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

/// Persistent metadata for one consumer group.
#[derive(Clone, Copy)]
pub(in crate::storage) struct GroupMeta {
  pub(in crate::storage) group_id: u128,
  pub(in crate::storage) last_id: StreamId,
  pub(in crate::storage) entries_read: Option<u64>,
  pub(in crate::storage) pel_len: u64,
  pub(in crate::storage) consumers_len: u64,
}

impl GroupMeta {
  /// Encodes the fixed-size 57-byte group metadata record.
  pub(in crate::storage) fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(GROUP_META_LEN);
    out.extend_from_slice(&self.group_id.to_le_bytes());
    out.extend_from_slice(&self.last_id.to_wire());
    match self.entries_read {
      Some(val) => {
        out.push(1);
        out.extend_from_slice(&val.to_le_bytes());
      }
      None => {
        out.push(0);
        out.extend_from_slice(&0_u64.to_le_bytes());
      }
    }
    out.extend_from_slice(&self.pel_len.to_le_bytes());
    out.extend_from_slice(&self.consumers_len.to_le_bytes());
    out
  }

  /// Decodes a fixed-size 57-byte group metadata record.
  pub(in crate::storage) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != GROUP_META_LEN {
      return Err(Failure::Storage);
    }
    let group_id = read_u128_le(raw, 0)?;
    let last_id = decode_id_wire(&raw[16..32])?;
    let flag = *raw.get(32).ok_or(Failure::Storage)?;
    let er_val = read_u64_le(raw, 33)?;
    let entries_read = match flag {
      0 => None,
      1 => Some(er_val),
      _ => return Err(Failure::Storage),
    };
    let pel_len = read_u64_le(raw, 41)?;
    let consumers_len = read_u64_le(raw, 49)?;
    Ok(Self {
      group_id,
      last_id,
      entries_read,
      pel_len,
      consumers_len,
    })
  }
}

/// Persistent metadata for one consumer inside a group.
#[derive(Clone, Copy)]
pub(in crate::storage) struct ConsumerMeta {
  /// Wall-clock milliseconds of last successful consumer interaction.
  pub(in crate::storage) seen_time: u64,
  /// Wall-clock milliseconds of last successful delivery/claim (`0` means never).
  pub(in crate::storage) active_time: u64,
  /// Current count of pending entries owned by this consumer.
  pub(in crate::storage) pel_len: u64,
}

impl ConsumerMeta {
  /// Encodes the fixed-size 24-byte consumer metadata record.
  pub(in crate::storage) fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(CONSUMER_META_LEN);
    out.extend_from_slice(&self.seen_time.to_le_bytes());
    out.extend_from_slice(&self.active_time.to_le_bytes());
    out.extend_from_slice(&self.pel_len.to_le_bytes());
    out
  }

  /// Decodes a fixed-size 24-byte consumer metadata record.
  pub(in crate::storage) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != CONSUMER_META_LEN {
      return Err(Failure::Storage);
    }
    Ok(Self {
      seen_time: read_u64_le(raw, 0)?,
      active_time: read_u64_le(raw, 8)?,
      pel_len: read_u64_le(raw, 16)?,
    })
  }
}

/// One pending entry record stored without duplicating message payload.
#[derive(Clone)]
pub(in crate::storage) struct PelEntry {
  pub(in crate::storage) delivery_time: u64,
  pub(in crate::storage) delivery_count: u64,
  pub(in crate::storage) consumer: Vec<u8>,
}

impl PelEntry {
  /// Encodes one PEL record.
  pub(in crate::storage) fn encode(&self) -> Result<Vec<u8>> {
    let len = u32::try_from(self.consumer.len()).map_err(|_| Failure::Storage)?;
    let mut out = Vec::with_capacity(PEL_HEAD_LEN + self.consumer.len());
    out.extend_from_slice(&self.delivery_time.to_le_bytes());
    out.extend_from_slice(&self.delivery_count.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&self.consumer);
    Ok(out)
  }

  /// Decodes one PEL record.
  pub(in crate::storage) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() < PEL_HEAD_LEN {
      return Err(Failure::Storage);
    }
    let delivery_time = read_u64_le(raw, 0)?;
    let delivery_count = read_u64_le(raw, 8)?;
    let len_bytes: [u8; 4] = raw
      .get(16..20)
      .ok_or(Failure::Storage)?
      .try_into()
      .map_err(|_| Failure::Storage)?;
    let consumer_len =
      usize::try_from(u32::from_le_bytes(len_bytes)).map_err(|_| Failure::Storage)?;
    let end = PEL_HEAD_LEN
      .checked_add(consumer_len)
      .ok_or(Failure::Storage)?;
    if raw.len() != end {
      return Err(Failure::Storage);
    }
    let consumer = raw.get(PEL_HEAD_LEN..end).ok_or(Failure::Storage)?.to_vec();
    Ok(Self {
      delivery_time,
      delivery_count,
      consumer,
    })
  }
}

fn read_u64_le(raw: &[u8], offset: usize) -> Result<u64> {
  let end = offset.checked_add(8).ok_or(Failure::Storage)?;
  let bytes: [u8; 8] = raw
    .get(offset..end)
    .ok_or(Failure::Storage)?
    .try_into()
    .map_err(|_| Failure::Storage)?;
  Ok(u64::from_le_bytes(bytes))
}

fn read_u128_le(raw: &[u8], offset: usize) -> Result<u128> {
  let end = offset.checked_add(16).ok_or(Failure::Storage)?;
  let bytes: [u8; 16] = raw
    .get(offset..end)
    .ok_or(Failure::Storage)?
    .try_into()
    .map_err(|_| Failure::Storage)?;
  Ok(u128::from_le_bytes(bytes))
}

/// Builds the full subkey for one stream entry id under `entry_base`.
pub(super) fn entry_subkey(entry_base: &[u8], id: StreamId) -> Vec<u8> {
  let mut out = Vec::with_capacity(entry_base.len() + 16);
  out.extend_from_slice(entry_base);
  out.extend_from_slice(&id.to_wire());
  out
}

/// Builds the prefix covering all group metadata records of one stream instance.
pub(in crate::storage) fn group_prefix(k: &[u8], instance: u128) -> Vec<u8> {
  instance_subkey_prefix(k, STREAM_GROUP_TAG, instance)
}

/// Builds the subkey for one named group inside a stream instance.
pub(in crate::storage) fn group_subkey(k: &[u8], instance: u128, group: &[u8]) -> Vec<u8> {
  let mut out = group_prefix(k, instance);
  out.extend_from_slice(group);
  out
}

fn scoped_group_prefix(k: &[u8], tag: u8, instance: u128, group_id: u128) -> Vec<u8> {
  let mut out = Vec::with_capacity(k.len() + 1 + INSTANCE_ID_LEN + INSTANCE_ID_LEN);
  out.extend_from_slice(k);
  out.push(tag);
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(&group_id.to_le_bytes());
  out
}

/// Builds the prefix covering all consumers of one group.
pub(in crate::storage) fn consumer_prefix(k: &[u8], instance: u128, group_id: u128) -> Vec<u8> {
  scoped_group_prefix(k, STREAM_CONSUMER_TAG, instance, group_id)
}

/// Builds the subkey for one named consumer inside a group.
pub(in crate::storage) fn consumer_subkey(
  k: &[u8],
  instance: u128,
  group_id: u128,
  consumer: &[u8],
) -> Vec<u8> {
  let mut out = consumer_prefix(k, instance, group_id);
  out.extend_from_slice(consumer);
  out
}

/// Builds the prefix covering all PEL entries of one group, ordered by id.
pub(in crate::storage) fn pel_prefix(k: &[u8], instance: u128, group_id: u128) -> Vec<u8> {
  scoped_group_prefix(k, STREAM_PEL_TAG, instance, group_id)
}

/// Builds the subkey for one pending entry id under `pel_base`.
pub(in crate::storage) fn pel_subkey(pel_base: &[u8], id: StreamId) -> Vec<u8> {
  entry_subkey(pel_base, id)
}

/// Builds the collision-free prefix covering all PEL ids owned by one consumer.
pub(in crate::storage) fn cpel_prefix(
  k: &[u8],
  instance: u128,
  group_id: u128,
  consumer: &[u8],
) -> Result<Vec<u8>> {
  let len = u32::try_from(consumer.len()).map_err(|_| Failure::Storage)?;
  let mut out = scoped_group_prefix(k, STREAM_CPEL_TAG, instance, group_id);
  out.reserve(4 + consumer.len());
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(consumer);
  Ok(out)
}

/// Builds the subkey for one consumer-PEL index entry under `cpel_base`.
pub(in crate::storage) fn cpel_subkey(cpel_base: &[u8], id: StreamId) -> Vec<u8> {
  entry_subkey(cpel_base, id)
}

/// Decodes a 16-byte big-endian wire identifier into a [`StreamId`].
pub(super) fn decode_id_wire(raw: &[u8]) -> Result<StreamId> {
  if raw.len() != 16 {
    return Err(Failure::Storage);
  }
  let ms = u64::from_be_bytes(raw[..8].try_into().map_err(|_| Failure::Storage)?);
  let seq = u64::from_be_bytes(raw[8..16].try_into().map_err(|_| Failure::Storage)?);
  Ok(StreamId::new(ms, seq))
}

/// Extracts the [`StreamId`] suffix from a full subkey under `base`.
pub(super) fn decode_subkey_id(base: &[u8], full_key: &[u8]) -> Result<StreamId> {
  let rest = full_key.strip_prefix(base).ok_or(Failure::Storage)?;
  decode_id_wire(rest)
}

/// Formats a stream identifier as canonical ASCII `<ms>-<seq>`.
pub(super) fn format_id(id: StreamId) -> Vec<u8> {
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

/// Formats an unsigned integer as canonical ASCII decimal bytes.
pub(super) fn format_u64(val: u64) -> Vec<u8> {
  let mut buf = Buffer::new();
  buf.format(val).as_bytes().to_vec()
}

/// Returns the smallest stream id strictly greater than `id`, if one exists.
pub(super) const fn next_id(id: StreamId) -> Option<StreamId> {
  if id.seq < u64::MAX {
    Some(StreamId::new(id.ms, id.seq + 1))
  } else if id.ms < u64::MAX {
    Some(StreamId::new(id.ms + 1, 0))
  } else {
    None
  }
}

/// Returns the largest stream id strictly smaller than `id`, if one exists.
pub(super) const fn prev_id(id: StreamId) -> Option<StreamId> {
  if id.seq > 0 {
    Some(StreamId::new(id.ms, id.seq - 1))
  } else if id.ms > 0 {
    Some(StreamId::new(id.ms - 1, u64::MAX))
  } else {
    None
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

/// Parses an exact stream id (`<ms>` with default seq 0, or `<ms>-<seq>`).
pub(super) fn parse_exact_id(raw: &[u8]) -> Result<StreamId> {
  let Some(pos) = raw.iter().position(|&b| b == b'-') else {
    return Ok(StreamId::new(parse_u64_strict(raw)?, 0));
  };
  let ms = parse_u64_strict(&raw[..pos])?;
  let seq = parse_u64_strict(&raw[pos + 1..])?;
  Ok(StreamId::new(ms, seq))
}

/// Parses a `GROUP CREATE`/`SETID` id argument (`$` or exact `<id>`).
pub(super) fn parse_group_id(raw: &[u8], stream_last: StreamId) -> Result<StreamId> {
  if raw == b"$" {
    Ok(stream_last)
  } else {
    parse_exact_id(raw)
  }
}

/// Parses a range bound (`-`, `+`, `<id>`, or `(<id>`).
///
/// Returns `Ok(None)` when an exclusive bound falls outside `[0-0, MAX_ID]`.
pub(super) fn parse_range_bound(raw: &[u8], is_end: bool) -> Result<Option<StreamId>> {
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

/// Decodes one stored entry blob into the RESP pair `[id, [field, value, ...]]`.
pub(super) fn decode_entry_reply(id: StreamId, raw: &[u8]) -> Result<Reply> {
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

/// Infers `entries_read` for `XGROUP CREATE` / `SETID` when omitted by the client.
pub(super) fn estimate_entries_read(
  explicit: Option<u64>,
  last_id: StreamId,
  head: &StreamMeta,
) -> Option<u64> {
  if let Some(val) = explicit {
    return Some(val);
  }
  if last_id == ZERO_ID || head.entries_added == 0 {
    return Some(0);
  }
  if last_id >= head.last_id {
    return Some(head.entries_added);
  }
  None
}

/// Computes `lag` for `XINFO GROUPS`, returning `None` when indeterminate.
pub(in crate::storage) fn group_lag(group: &GroupMeta, entries_added: u64) -> Option<u64> {
  let read = group.entries_read?;
  if entries_added < read {
    return None;
  }
  Some(entries_added - read)
}
