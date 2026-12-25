//! Framed CRC32C-protected WAL codec with explicit compression tags and torn-tail recovery.

use icode::DEFAULT_LIMIT;

use crate::{
  codec::{
    CompressionKind, Crc32cHasher, checked_u32, decode_payload, encode_payload, read_u16_le,
    read_u32_le,
  },
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit WAL frame magic bytes (`AWAL`).
pub const WAL_MAGIC: [u8; 4] = *b"AWAL";
/// Fixed frame header byte length (`magic(4) + ver(2) + codec(1) + flags(1) + raw_len(4) + stored_len(4) + crc32c(4)`).
pub const WAL_HEADER_LEN: usize = 20;
/// Threshold at which default [`encode_wal_frame`] enables `Lz4Frame` compression (4 KiB).
pub const WAL_COMPRESS_THRESHOLD: usize = 4 * 1024;
/// Header flag indicating the frame payload encodes `Vec<WalRecord>` instead of a single record.
pub const WAL_FLAG_BATCH: u8 = 1;
/// Default upper bound on one decoded WAL frame's uncompressed payload (64 MiB).
pub const DEFAULT_WAL_MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Default upper bound on total decoded bytes across one WAL replay stream (256 MiB).
pub const DEFAULT_WAL_MAX_TOTAL_BYTES: usize = 256 * 1024 * 1024;

/// Mutation tag encoded in [`WalOp`].
pub const WAL_OP_PUT: u8 = 1;
/// Tombstone delete tag encoded in [`WalOp`].
pub const WAL_OP_DELETE: u8 = 2;

/// One mutation entry stored inside a [`WalRecord`].
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct WalOp {
  /// `WAL_OP_PUT` (1) or `WAL_OP_DELETE` (2).
  pub kind: u8,
  /// Raw key bytes.
  pub key: Vec<u8>,
  /// Raw value bytes (empty for deletes).
  pub val: Vec<u8>,
}

impl WalOp {
  fn validate(&self) -> FormatResult<()> {
    match self.kind {
      WAL_OP_PUT => Ok(()),
      WAL_OP_DELETE if self.val.is_empty() => Ok(()),
      _ => Err(FormatErr::InvalidWalOp),
    }
  }

  /// Constructs a `Put` WAL mutation.
  pub fn put(key: Vec<u8>, val: Vec<u8>) -> Self {
    Self {
      kind: WAL_OP_PUT,
      key,
      val,
    }
  }

  /// Constructs a `Delete` WAL tombstone.
  pub fn delete(key: Vec<u8>) -> Self {
    Self {
      kind: WAL_OP_DELETE,
      key,
      val: Vec::new(),
    }
  }
}

/// Atomic batch written as one WAL frame.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct WalRecord {
  /// Monotonic shard sequence number.
  pub seq: u64,
  /// Ordered mutations applied atomically in this batch.
  op_li: Vec<WalOp>,
}

impl WalRecord {
  /// Maximum operation count, aggregate key bytes or aggregate value bytes per batch.
  pub const COLUMN_LIMIT: usize = DEFAULT_LIMIT;

  /// Validate each flattened column before any mutation can become visible.
  pub fn new(seq: u64, op_li: Vec<WalOp>) -> FormatResult<Self> {
    validate_ops(&op_li, DEFAULT_LIMIT)?;
    Ok(Self { seq, op_li })
  }

  /// Operations in their original order, with replay bounds preserved.
  pub fn op_li(&self) -> &[WalOp] {
    &self.op_li
  }
}

fn validate_ops(op_li: &[WalOp], limit: usize) -> FormatResult<()> {
  if op_li.len() > limit {
    return Err(FormatErr::WalTooLarge);
  }
  let mut key_left = limit;
  let mut val_left = limit;
  for op in op_li {
    op.validate()?;
    key_left = key_left
      .checked_sub(op.key.len())
      .ok_or(FormatErr::WalTooLarge)?;
    val_left = val_left
      .checked_sub(op.val.len())
      .ok_or(FormatErr::WalTooLarge)?;
  }
  Ok(())
}

/// Replay bounds enforced while decoding a WAL byte stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalDecodeLimits {
  /// Maximum operation count, aggregate key bytes, or aggregate value bytes per record.
  pub column_limit: usize,
  /// Maximum uncompressed byte size of any single frame.
  pub max_frame_raw_bytes: usize,
  /// Maximum aggregate uncompressed bytes across the entire stream.
  pub max_total_bytes: usize,
}

impl Default for WalDecodeLimits {
  fn default() -> Self {
    Self {
      column_limit: WalRecord::COLUMN_LIMIT,
      max_frame_raw_bytes: DEFAULT_WAL_MAX_FRAME_BYTES,
      max_total_bytes: DEFAULT_WAL_MAX_TOTAL_BYTES,
    }
  }
}

/// Result of replaying a WAL byte stream after restart or failover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecovery {
  /// Valid records recovered in stream order.
  pub record_li: Vec<WalRecord>,
  /// Byte offset immediately after the last valid frame.
  pub valid_byte: usize,
  /// `true` when an incomplete trailing frame was safely ignored.
  pub truncated_tail: bool,
}

fn write_wal_frame(raw: &[u8], codec: CompressionKind, flags: u8) -> FormatResult<Vec<u8>> {
  if raw.len() > DEFAULT_WAL_MAX_FRAME_BYTES {
    return Err(FormatErr::PayloadTooLarge {
      len: raw.len(),
      limit: DEFAULT_WAL_MAX_FRAME_BYTES,
    });
  }
  let raw_len = checked_u32(raw.len())?;
  let (actual_codec, payload) = encode_payload(codec, raw)?;
  let stored_len = checked_u32(payload.len())?;

  let mut header_prefix = [0_u8; 16];
  header_prefix[0..4].copy_from_slice(&WAL_MAGIC);
  header_prefix[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
  header_prefix[6] = actual_codec as u8;
  header_prefix[7] = flags;
  header_prefix[8..12].copy_from_slice(&raw_len.to_le_bytes());
  header_prefix[12..16].copy_from_slice(&stored_len.to_le_bytes());

  let mut hasher = Crc32cHasher::new();
  hasher.update(&header_prefix);
  hasher.update(&payload);
  let sum = hasher.finalize();

  let mut out = Vec::with_capacity(WAL_HEADER_LEN + payload.len());
  out.extend_from_slice(&header_prefix);
  out.extend_from_slice(&sum.to_le_bytes());
  out.extend_from_slice(&payload);
  Ok(out)
}

/// Borrowed encoding mirror of [`WalRecord`] avoiding `WalOp` vector clones on group commit.
#[derive(icode::Encode)]
struct WalRecordRef<'a> {
  seq: u64,
  op_li: &'a [WalOp],
}

/// Encodes one [`WalRecord`] with explicit codec and checked `u32` header bounds.
pub fn encode_wal_frame_with(record: &WalRecord, codec: CompressionKind) -> FormatResult<Vec<u8>> {
  validate_ops(&record.op_li, WalRecord::COLUMN_LIMIT)?;
  let raw = icode::encode(record);
  write_wal_frame(&raw, codec, 0)
}

/// Encodes one [`WalRecord`], keeping frames `< 4 KiB` raw and trying `Lz4Frame` at `>= 4 KiB`.
pub fn encode_wal_frame(record: &WalRecord) -> FormatResult<Vec<u8>> {
  encode_wal_frame_ref(record.seq, &record.op_li)
}

/// Encodes one WAL record from borrowed `(seq, op_li)` without cloning `WalOp` items.
pub fn encode_wal_frame_ref(seq: u64, op_li: &[WalOp]) -> FormatResult<Vec<u8>> {
  validate_ops(op_li, WalRecord::COLUMN_LIMIT)?;
  let raw = icode::encode(&WalRecordRef { seq, op_li });
  let codec = if raw.len() < WAL_COMPRESS_THRESHOLD {
    CompressionKind::Raw
  } else {
    CompressionKind::Lz4Frame
  };
  write_wal_frame(&raw, codec, 0)
}

/// Encodes a non-empty batch of [`WalRecord`] entries as one compressed WAL frame.
pub fn encode_wal_batch(records: &[WalRecord], codec: CompressionKind) -> FormatResult<Vec<u8>> {
  if records.is_empty() {
    return Err(FormatErr::InvalidBlock(Box::from("empty WAL batch")));
  }
  for rec in records {
    validate_ops(&rec.op_li, WalRecord::COLUMN_LIMIT)?;
  }
  let raw = icode::encode(records);
  write_wal_frame(&raw, codec, WAL_FLAG_BATCH)
}

/// Encodes a non-empty batch of borrowed `(seq, op_li)` entries as one compressed WAL frame.
pub fn encode_wal_batch_ref(
  records: &[(u64, &[WalOp])],
  codec: CompressionKind,
) -> FormatResult<Vec<u8>> {
  if records.is_empty() {
    return Err(FormatErr::InvalidBlock(Box::from("empty WAL batch")));
  }
  let mut refs = Vec::with_capacity(records.len());
  for &(seq, op_li) in records {
    validate_ops(op_li, WalRecord::COLUMN_LIMIT)?;
    refs.push(WalRecordRef { seq, op_li });
  }
  let raw = icode::encode(&refs);
  write_wal_frame(&raw, codec, WAL_FLAG_BATCH)
}

/// Verifies header and CRC32C of the first WAL frame and returns its on-disk [`CompressionKind`].
pub fn peek_wal_frame_codec(raw: &[u8]) -> FormatResult<CompressionKind> {
  if raw.len() < WAL_HEADER_LEN {
    return Err(FormatErr::Truncated);
  }
  if raw[0..4] != WAL_MAGIC {
    return Err(FormatErr::BadMagic);
  }
  let ver = read_u16_le(raw, 4)?;
  if ver != FORMAT_VER {
    return Err(FormatErr::UnsupportedVer(ver));
  }
  let codec = CompressionKind::from_tag(raw[6])?;
  let flags = raw[7];
  if flags & !WAL_FLAG_BATCH != 0 {
    return Err(FormatErr::InvalidBlock(
      format!("unknown WAL flags {flags:#x}").into(),
    ));
  }
  let stored_len = read_u32_le(raw, 12)? as usize;
  let expected = read_u32_le(raw, 16)?;
  let payload_end = WAL_HEADER_LEN
    .checked_add(stored_len)
    .ok_or(FormatErr::Truncated)?;
  let payload = raw
    .get(WAL_HEADER_LEN..payload_end)
    .ok_or(FormatErr::Truncated)?;
  let mut hasher = Crc32cHasher::new();
  hasher.update(&raw[0..16]);
  hasher.update(payload);
  let actual = hasher.finalize();
  if expected != actual {
    return Err(FormatErr::CorruptCrc { expected, actual });
  }
  Ok(codec)
}

/// Decodes a sequence of WAL frames using [`WalDecodeLimits::default`].
pub fn decode_wal_stream(raw: &[u8]) -> FormatResult<WalRecovery> {
  decode_wal_stream_with_limits(raw, WalDecodeLimits::default())
}

/// Decodes WAL frames enforcing column, per-frame, and aggregate stream memory bounds.
pub fn decode_wal_stream_with_limits(
  raw: &[u8],
  limits: WalDecodeLimits,
) -> FormatResult<WalRecovery> {
  let mut record_li = Vec::new();
  let mut pos = 0_usize;
  let mut total_decoded = 0_usize;
  let mut truncated_tail = false;

  while pos < raw.len() {
    let rem = raw.len() - pos;
    if rem < WAL_HEADER_LEN {
      truncated_tail = true;
      break;
    }
    if raw[pos..pos + 4] != WAL_MAGIC {
      return Err(FormatErr::BadMagic);
    }
    let ver = read_u16_le(raw, pos + 4)?;
    if ver != FORMAT_VER {
      return Err(FormatErr::UnsupportedVer(ver));
    }
    let codec = CompressionKind::from_tag(raw[pos + 6])?;
    let flags = raw[pos + 7];
    if flags & !WAL_FLAG_BATCH != 0 {
      return Err(FormatErr::InvalidBlock(
        format!("unknown WAL flags {flags:#x}").into(),
      ));
    }
    let raw_len = read_u32_le(raw, pos + 8)? as usize;
    let stored_len = read_u32_le(raw, pos + 12)? as usize;
    let expected = read_u32_le(raw, pos + 16)?;

    if raw_len > limits.max_frame_raw_bytes {
      return Err(FormatErr::PayloadTooLarge {
        len: raw_len,
        limit: limits.max_frame_raw_bytes,
      });
    }
    if stored_len > limits.max_frame_raw_bytes {
      return Err(FormatErr::PayloadTooLarge {
        len: stored_len,
        limit: limits.max_frame_raw_bytes,
      });
    }
    let Some(payload_end) = pos
      .checked_add(WAL_HEADER_LEN)
      .and_then(|start| start.checked_add(stored_len))
    else {
      truncated_tail = true;
      break;
    };
    if payload_end > raw.len() {
      truncated_tail = true;
      break;
    }

    let payload = &raw[pos + WAL_HEADER_LEN..payload_end];
    let mut hasher = Crc32cHasher::new();
    hasher.update(&raw[pos..pos + 16]);
    hasher.update(payload);
    let actual = hasher.finalize();
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }

    let next_total = total_decoded
      .checked_add(raw_len)
      .ok_or(FormatErr::PayloadTooLarge {
        len: usize::MAX,
        limit: limits.max_total_bytes,
      })?;
    if next_total > limits.max_total_bytes {
      return Err(FormatErr::PayloadTooLarge {
        len: next_total,
        limit: limits.max_total_bytes,
      });
    }
    let decoded = decode_payload(codec, payload, raw_len, limits.max_frame_raw_bytes)?;
    total_decoded = next_total;

    if flags & WAL_FLAG_BATCH != 0 {
      let batch: Vec<WalRecord> =
        icode::decode(&decoded).map_err(|e| FormatErr::Codec(format!("{e:?}").into()))?;
      if batch.is_empty() {
        return Err(FormatErr::InvalidBlock(Box::from("empty WAL batch frame")));
      }
      for rec in batch {
        validate_ops(&rec.op_li, limits.column_limit)?;
        record_li.push(rec);
      }
    } else {
      let rec: WalRecord =
        icode::decode(&decoded).map_err(|e| FormatErr::Codec(format!("{e:?}").into()))?;
      validate_ops(&rec.op_li, limits.column_limit)?;
      record_li.push(rec);
    }
    pos = payload_end;
  }

  Ok(WalRecovery {
    record_li,
    valid_byte: pos,
    truncated_tail,
  })
}
