//! Framed CRC32C-protected WAL codec with explicit compression tags, sequence metadata, and torn-tail recovery.

use icode::DEFAULT_LIMIT;

use crate::{
  codec::{
    CompressionKind, Crc32cHasher, checked_u32, decode_payload, encode_payload, read_u16_le,
    read_u32_le, read_u64_le,
  },
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit WAL frame magic bytes (`AWAL`).
pub const WAL_MAGIC: [u8; 4] = *b"AWAL";
/// Fixed frame header length:
/// `magic(4) + ver(2) + flags(2) + codec(1) + reserved(3) + record_cnt(4) + first_seq(8) + last_seq(8) + raw_len(4) + stored_len(4) + crc32c(4)`.
pub const WAL_HEADER_LEN: usize = 44;
/// Threshold at which default [`encode_wal_frame`] enables `Lz4Frame` compression (4 KiB).
pub const WAL_COMPRESS_THRESHOLD: usize = 4 * 1024;
/// `G00` header flag bit 0: payload compressed (`actual_codec != Raw`).
pub const WAL_FLAG_COMPRESSED: u16 = 1 << 0;
/// `G00` header flag bit 1: reserved for envelope encryption (`unsupported` in phase 1).
pub const WAL_FLAG_ENCRYPTED: u16 = 1 << 1;
/// `G00` header flag bit 2: reserved for cross-region origin tag (`unsupported` in phase 1).
pub const WAL_FLAG_GEO_ORIGIN_TAG: u16 = 1 << 2;
/// Header flag indicating the frame payload encodes `Vec<WalRecord>` instead of a single record.
pub const WAL_FLAG_BATCH: u16 = 1 << 3;
/// Default upper bound on one decoded WAL frame's uncompressed payload (64 MiB).
pub const DEFAULT_WAL_MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Default upper bound on total decoded bytes across one WAL replay stream (256 MiB).
pub const DEFAULT_WAL_MAX_TOTAL_BYTES: usize = 256 * 1024 * 1024;

const SUPPORTED_WAL_FLAGS: u16 = WAL_FLAG_COMPRESSED | WAL_FLAG_BATCH;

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

#[derive(Clone, Copy)]
struct WalSeqSpan {
  record_cnt: usize,
  first_seq: u64,
  last_seq: u64,
}

fn append_wal_frame_into(
  raw: &[u8],
  codec: CompressionKind,
  extra_flags: u16,
  span: WalSeqSpan,
  out: &mut Vec<u8>,
) -> FormatResult<()> {
  if raw.len() > DEFAULT_WAL_MAX_FRAME_BYTES {
    return Err(FormatErr::PayloadTooLarge {
      len: raw.len(),
      limit: DEFAULT_WAL_MAX_FRAME_BYTES,
    });
  }
  let cnt_u32 = checked_u32(span.record_cnt)?;
  let raw_len = checked_u32(raw.len())?;
  let (actual_codec, payload) = encode_payload(codec, raw)?;
  let stored_len = checked_u32(payload.len())?;
  let flags = extra_flags
    | if actual_codec == CompressionKind::Raw {
      0
    } else {
      WAL_FLAG_COMPRESSED
    };

  let mut header_prefix = [0_u8; WAL_HEADER_LEN - 4];
  header_prefix[0..4].copy_from_slice(&WAL_MAGIC);
  header_prefix[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
  header_prefix[6..8].copy_from_slice(&flags.to_le_bytes());
  header_prefix[8] = actual_codec as u8;
  // bytes 9..12 reserved (zero).
  header_prefix[12..16].copy_from_slice(&cnt_u32.to_le_bytes());
  header_prefix[16..24].copy_from_slice(&span.first_seq.to_le_bytes());
  header_prefix[24..32].copy_from_slice(&span.last_seq.to_le_bytes());
  header_prefix[32..36].copy_from_slice(&raw_len.to_le_bytes());
  header_prefix[36..40].copy_from_slice(&stored_len.to_le_bytes());

  let mut hasher = Crc32cHasher::new();
  hasher.update(&header_prefix);
  hasher.update(&payload);
  let sum = hasher.finalize();

  out.reserve(WAL_HEADER_LEN + payload.len());
  out.extend_from_slice(&header_prefix);
  out.extend_from_slice(&sum.to_le_bytes());
  out.extend_from_slice(&payload);
  Ok(())
}

/// Borrowed encoding mirror of [`WalRecord`] avoiding `WalOp` vector clones on group commit.
#[derive(icode::Encode)]
struct WalRecordRef<'a> {
  seq: u64,
  op_li: &'a [WalOp],
}

/// Encodes one [`WalRecord`] with explicit codec and appends it into `out`.
pub fn encode_wal_frame_with_into(
  record: &WalRecord,
  codec: CompressionKind,
  out: &mut Vec<u8>,
) -> FormatResult<()> {
  validate_ops(&record.op_li, WalRecord::COLUMN_LIMIT)?;
  let raw = icode::encode(record);
  let span = WalSeqSpan {
    record_cnt: 1,
    first_seq: record.seq,
    last_seq: record.seq,
  };
  append_wal_frame_into(&raw, codec, 0, span, out)
}

/// Encodes one [`WalRecord`] with explicit codec and checked `u32` header bounds.
pub fn encode_wal_frame_with(record: &WalRecord, codec: CompressionKind) -> FormatResult<Vec<u8>> {
  let mut out = Vec::new();
  encode_wal_frame_with_into(record, codec, &mut out)?;
  Ok(out)
}

/// Encodes one [`WalRecord`], keeping frames `< 4 KiB` raw and trying `Lz4Frame` at `>= 4 KiB`.
pub fn encode_wal_frame(record: &WalRecord) -> FormatResult<Vec<u8>> {
  encode_wal_frame_ref(record.seq, &record.op_li)
}

/// Encodes one borrowed WAL record `(seq, op_li)` and appends it into `out`.
pub fn encode_wal_frame_ref_into(seq: u64, op_li: &[WalOp], out: &mut Vec<u8>) -> FormatResult<()> {
  validate_ops(op_li, WalRecord::COLUMN_LIMIT)?;
  let raw = icode::encode(&WalRecordRef { seq, op_li });
  let codec = if raw.len() < WAL_COMPRESS_THRESHOLD {
    CompressionKind::Raw
  } else {
    CompressionKind::Lz4Frame
  };
  let span = WalSeqSpan {
    record_cnt: 1,
    first_seq: seq,
    last_seq: seq,
  };
  append_wal_frame_into(&raw, codec, 0, span, out)
}

/// Encodes one WAL record from borrowed `(seq, op_li)` without cloning `WalOp` items.
pub fn encode_wal_frame_ref(seq: u64, op_li: &[WalOp]) -> FormatResult<Vec<u8>> {
  let mut out = Vec::new();
  encode_wal_frame_ref_into(seq, op_li, &mut out)?;
  Ok(out)
}

fn validate_batch_seqs(mut seqs: impl Iterator<Item = u64>) -> FormatResult<(u64, u64)> {
  let Some(first) = seqs.next() else {
    return Err(FormatErr::InvalidBlock(Box::from("empty WAL batch")));
  };
  let mut prev = first;
  for seq in seqs {
    if seq <= prev {
      return Err(FormatErr::InvalidBlock(
        format!("non-monotonic WAL batch seq {seq} after {prev}").into(),
      ));
    }
    prev = seq;
  }
  Ok((first, prev))
}

/// Encodes a non-empty batch of [`WalRecord`] entries as one compressed WAL frame.
pub fn encode_wal_batch(records: &[WalRecord], codec: CompressionKind) -> FormatResult<Vec<u8>> {
  let (first_seq, last_seq) = validate_batch_seqs(records.iter().map(|r| r.seq))?;
  for rec in records {
    validate_ops(&rec.op_li, WalRecord::COLUMN_LIMIT)?;
  }
  let raw = icode::encode(records);
  let mut out = Vec::new();
  let span = WalSeqSpan {
    record_cnt: records.len(),
    first_seq,
    last_seq,
  };
  append_wal_frame_into(&raw, codec, WAL_FLAG_BATCH, span, &mut out)?;
  Ok(out)
}

/// Encodes a non-empty batch of borrowed `(seq, op_li)` entries and appends into `out`.
pub fn encode_wal_batch_ref_into(
  records: &[(u64, &[WalOp])],
  codec: CompressionKind,
  out: &mut Vec<u8>,
) -> FormatResult<()> {
  let (first_seq, last_seq) = validate_batch_seqs(records.iter().map(|&(s, _)| s))?;
  let mut refs = Vec::with_capacity(records.len());
  for &(seq, op_li) in records {
    validate_ops(op_li, WalRecord::COLUMN_LIMIT)?;
    refs.push(WalRecordRef { seq, op_li });
  }
  let raw = icode::encode(&refs);
  let span = WalSeqSpan {
    record_cnt: records.len(),
    first_seq,
    last_seq,
  };
  append_wal_frame_into(&raw, codec, WAL_FLAG_BATCH, span, out)
}

/// Encodes a non-empty batch of borrowed `(seq, op_li)` entries as one compressed WAL frame.
pub fn encode_wal_batch_ref(
  records: &[(u64, &[WalOp])],
  codec: CompressionKind,
) -> FormatResult<Vec<u8>> {
  let mut out = Vec::new();
  encode_wal_batch_ref_into(records, codec, &mut out)?;
  Ok(out)
}

struct ParsedWalFrame<'a> {
  flags: u16,
  codec: CompressionKind,
  record_cnt: u32,
  first_seq: u64,
  last_seq: u64,
  raw_len: usize,
  payload: &'a [u8],
  frame_end: usize,
}

fn parse_and_verify_wal_header(
  raw: &[u8],
  limits: WalDecodeLimits,
) -> FormatResult<ParsedWalFrame<'_>> {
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
  let flags = read_u16_le(raw, 6)?;
  if flags & !SUPPORTED_WAL_FLAGS != 0 {
    return Err(FormatErr::InvalidBlock(
      format!("unsupported WAL flags {flags:#x}").into(),
    ));
  }
  let codec = CompressionKind::from_tag(raw[8])?;
  if raw[9..12] != [0, 0, 0] {
    return Err(FormatErr::InvalidBlock(Box::from(
      "WAL reserved header bytes must be zero",
    )));
  }
  let record_cnt = read_u32_le(raw, 12)?;
  if record_cnt == 0 {
    return Err(FormatErr::InvalidBlock(Box::from(
      "WAL frame record_cnt must be non-zero",
    )));
  }
  let first_seq = read_u64_le(raw, 16)?;
  let last_seq = read_u64_le(raw, 24)?;
  if first_seq > last_seq {
    return Err(FormatErr::InvalidBlock(Box::from(
      "WAL frame first_seq exceeds last_seq",
    )));
  }
  let raw_len = read_u32_le(raw, 32)? as usize;
  let stored_len = read_u32_le(raw, 36)? as usize;
  let expected = read_u32_le(raw, 40)?;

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
  let payload_end = WAL_HEADER_LEN
    .checked_add(stored_len)
    .ok_or(FormatErr::Truncated)?;
  let payload = raw
    .get(WAL_HEADER_LEN..payload_end)
    .ok_or(FormatErr::Truncated)?;

  let mut hasher = Crc32cHasher::new();
  hasher.update(&raw[0..WAL_HEADER_LEN - 4]);
  hasher.update(payload);
  let actual = hasher.finalize();
  if expected != actual {
    return Err(FormatErr::CorruptCrc { expected, actual });
  }

  Ok(ParsedWalFrame {
    flags,
    codec,
    record_cnt,
    first_seq,
    last_seq,
    raw_len,
    payload,
    frame_end: payload_end,
  })
}

/// Verifies header and CRC32C of the first WAL frame and returns its on-disk [`CompressionKind`].
pub fn peek_wal_frame_codec(raw: &[u8]) -> FormatResult<CompressionKind> {
  Ok(parse_and_verify_wal_header(raw, WalDecodeLimits::default())?.codec)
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
    let parsed = match parse_and_verify_wal_header(&raw[pos..], limits) {
      Ok(frame) => frame,
      Err(FormatErr::Truncated) => {
        truncated_tail = true;
        break;
      }
      Err(err) => return Err(err),
    };

    let next_total =
      total_decoded
        .checked_add(parsed.raw_len)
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
    let decoded = decode_payload(
      parsed.codec,
      parsed.payload,
      parsed.raw_len,
      limits.max_frame_raw_bytes,
    )?;
    total_decoded = next_total;

    if parsed.flags & WAL_FLAG_BATCH != 0 {
      let batch: Vec<WalRecord> =
        icode::decode(&decoded).map_err(|e| FormatErr::Codec(format!("{e:?}").into()))?;
      if batch.is_empty() || batch.len() != parsed.record_cnt as usize {
        return Err(FormatErr::InvalidBlock(Box::from(
          "WAL batch record count mismatch",
        )));
      }
      let (actual_first, actual_last) = validate_batch_seqs(batch.iter().map(|r| r.seq))?;
      if actual_first != parsed.first_seq || actual_last != parsed.last_seq {
        return Err(FormatErr::InvalidBlock(Box::from(
          "WAL batch sequence range mismatch",
        )));
      }
      for rec in batch {
        validate_ops(&rec.op_li, limits.column_limit)?;
        record_li.push(rec);
      }
    } else {
      if parsed.record_cnt != 1 {
        return Err(FormatErr::InvalidBlock(Box::from(
          "single WAL frame must declare record_cnt == 1",
        )));
      }
      let rec: WalRecord =
        icode::decode(&decoded).map_err(|e| FormatErr::Codec(format!("{e:?}").into()))?;
      if rec.seq != parsed.first_seq || rec.seq != parsed.last_seq {
        return Err(FormatErr::InvalidBlock(Box::from(
          "single WAL frame sequence mismatch",
        )));
      }
      validate_ops(&rec.op_li, limits.column_limit)?;
      record_li.push(rec);
    }
    pos += parsed.frame_end;
  }

  Ok(WalRecovery {
    record_li,
    valid_byte: pos,
    truncated_tail,
  })
}
