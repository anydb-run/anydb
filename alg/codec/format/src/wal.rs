//! Framed CRC32C-protected WAL codec with compact 32B header, sequence compression, and torn-tail recovery.

use core::mem::size_of;

use icode::varint::{decode_var_u64, push_var_u64};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32, U64},
};

use crate::{
  block::{BlockBuilder, EntryKind},
  codec::{
    CodecKind, Crc32cHasher, FormatCodec, block_codec_from_tag, checked_u32, decode_payload,
    encode_payload,
  },
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit WAL frame magic bytes (`AWAL`).
pub const WAL_MAGIC: [u8; 4] = *b"AWAL";
/// Threshold at which default [`encode_wal_frame`] enables `Lz4Fast` compression (4 KiB).
pub const WAL_COMPRESS_THRESHOLD: usize = 4 * 1024;
/// Header flag indicating the frame payload encodes a multi-record batch.
pub const WAL_FLAG_BATCH: u8 = 1 << 7;
/// Default upper bound on one decoded WAL frame's uncompressed payload (64 MiB).
pub const DEFAULT_WAL_MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Default upper bound on total decoded bytes across one WAL replay stream (256 MiB).
pub const DEFAULT_WAL_MAX_TOTAL_BYTES: usize = 256 * 1024 * 1024;

const WAL_CODEC_MASK: u8 = 0x07;
const WAL_FLAG_SPARSE_SEQ: u8 = 1 << 6;
const WAL_RESERVED_FLAGS_MASK: u8 = 0b0011_1000;

/// Fixed 32-byte little-endian WAL frame header (`magic(4) + ver(2) + codec_flags(1) + reserved(1) + record_cnt(4) + first_seq(8) + raw_len(4) + stored_len(4) + crc32c(4)`).
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct WalFrameHeader {
  magic: [u8; 4],
  ver: U16,
  codec_flags: u8,
  reserved: u8,
  record_cnt: U32,
  first_seq: U64,
  raw_len: U32,
  stored_len: U32,
  crc32c: U32,
}

/// Fixed WAL frame header length (`32` bytes).
pub const WAL_HEADER_LEN: usize = size_of::<WalFrameHeader>();
const _: () = assert!(WAL_HEADER_LEN == 32);

/// Mutation tag encoded in [`WalOp`].
pub const WAL_OP_PUT: u8 = 1;
/// Tombstone delete tag encoded in [`WalOp`].
pub const WAL_OP_DELETE: u8 = 2;

/// One mutation entry stored inside a [`WalRecord`].
#[derive(Debug, Clone, PartialEq, Eq)]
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
  /// Monotonic shard sequence number.
  pub seq: u64,
  /// Ordered mutations applied atomically in this batch.
  op_li: Vec<WalOp>,
}

impl WalRecord {
  /// Maximum operation count, aggregate key bytes or aggregate value bytes per batch.
  pub const COLUMN_LIMIT: usize = BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN;

  /// Validate each flattened column before any mutation can become visible.
  pub fn new(seq: u64, op_li: Vec<WalOp>) -> FormatResult<Self> {
    validate_ops(&op_li, Self::COLUMN_LIMIT)?;
    Ok(Self { seq, op_li })
  }

  /// Validates a mutation batch against the WAL column and single-entry block bounds.
  pub fn validate_ops(op_li: &[WalOp]) -> FormatResult<()> {
    validate_ops(op_li, Self::COLUMN_LIMIT)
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
    let kind = match op.kind {
      WAL_OP_PUT => EntryKind::Put,
      WAL_OP_DELETE => EntryKind::Delete,
      _ => return Err(FormatErr::InvalidWalOp),
    };
    BlockBuilder::validate_single_entry(op.key.len(), kind, op.val.len())?;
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

#[inline]
fn take_u8_body(src: &mut &[u8]) -> FormatResult<u8> {
  let (head, tail) = src
    .split_first()
    .ok_or_else(|| FormatErr::InvalidBlock(Box::from("truncated WAL record body")))?;
  *src = tail;
  Ok(*head)
}

#[inline]
fn take_var_u64(src: &mut &[u8]) -> FormatResult<u64> {
  let (val, used) =
    decode_var_u64(src).map_err(|_| FormatErr::InvalidBlock(Box::from("malformed WAL varint")))?;
  *src = &src[used..];
  Ok(val)
}

#[inline]
fn take_var_len(src: &mut &[u8]) -> FormatResult<usize> {
  let val = take_var_u64(src)?;
  usize::try_from(val).map_err(|_| FormatErr::WalTooLarge)
}

#[inline]
fn take_slice<'a>(src: &mut &'a [u8], len: usize) -> FormatResult<&'a [u8]> {
  let (head, tail) = src
    .split_at_checked(len)
    .ok_or_else(|| FormatErr::InvalidBlock(Box::from("truncated WAL operation slice")))?;
  *src = tail;
  Ok(head)
}

fn encode_ops_into(op_li: &[WalOp], limit: usize, out: &mut Vec<u8>) -> FormatResult<()> {
  validate_ops(op_li, limit)?;
  push_var_u64(out, op_li.len() as u64);
  for op in op_li {
    out.push(op.kind);
    push_var_u64(out, op.key.len() as u64);
    out.extend_from_slice(&op.key);
    if op.kind == WAL_OP_PUT {
      push_var_u64(out, op.val.len() as u64);
      out.extend_from_slice(&op.val);
    }
  }
  Ok(())
}

fn decode_ops_from(src: &mut &[u8], limit: usize) -> FormatResult<Vec<WalOp>> {
  let op_cnt = take_var_len(src)?;
  if op_cnt > limit {
    return Err(FormatErr::WalTooLarge);
  }
  let mut op_li = Vec::with_capacity(op_cnt.min(src.len()));
  let mut key_left = limit;
  let mut val_left = limit;
  for _ in 0..op_cnt {
    let kind = take_u8_body(src)?;
    let entry_kind = match kind {
      WAL_OP_PUT => EntryKind::Put,
      WAL_OP_DELETE => EntryKind::Delete,
      _ => return Err(FormatErr::InvalidWalOp),
    };
    let key_len = take_var_len(src)?;
    key_left = key_left
      .checked_sub(key_len)
      .ok_or(FormatErr::WalTooLarge)?;
    let key = take_slice(src, key_len)?.to_vec();
    let val = if kind == WAL_OP_PUT {
      let val_len = take_var_len(src)?;
      val_left = val_left
        .checked_sub(val_len)
        .ok_or(FormatErr::WalTooLarge)?;
      BlockBuilder::validate_single_entry(key_len, entry_kind, val_len)?;
      take_slice(src, val_len)?.to_vec()
    } else {
      BlockBuilder::validate_single_entry(key_len, entry_kind, 0)?;
      Vec::new()
    };
    op_li.push(WalOp { kind, key, val });
  }
  Ok(op_li)
}

fn append_wal_frame_into(
  raw: &[u8],
  codec: CodecKind,
  extra_flags: u8,
  record_cnt: usize,
  first_seq: u64,
  out: &mut Vec<u8>,
) -> FormatResult<()> {
  if raw.len() > DEFAULT_WAL_MAX_FRAME_BYTES {
    return Err(FormatErr::PayloadTooLarge {
      len: raw.len(),
      limit: DEFAULT_WAL_MAX_FRAME_BYTES,
    });
  }
  let cnt_u32 = checked_u32(record_cnt)?;
  let raw_len = checked_u32(raw.len())?;
  let (actual_codec, payload) = encode_payload(codec, raw)?;
  let stored_len = checked_u32(payload.len())?;
  let codec_flags = (actual_codec.tag() & WAL_CODEC_MASK) | extra_flags;

  let mut hdr = WalFrameHeader {
    magic: WAL_MAGIC,
    ver: U16::new(FORMAT_VER),
    codec_flags,
    reserved: 0,
    record_cnt: U32::new(cnt_u32),
    first_seq: U64::new(first_seq),
    raw_len: U32::new(raw_len),
    stored_len: U32::new(stored_len),
    crc32c: U32::ZERO,
  };

  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr.as_bytes()[..WAL_HEADER_LEN - 4]);
  hasher.update(&payload);
  hdr.crc32c = U32::new(hasher.finalize());

  out.reserve(WAL_HEADER_LEN + payload.len());
  out.extend_from_slice(hdr.as_bytes());
  out.extend_from_slice(&payload);
  Ok(())
}

/// Encodes one [`WalRecord`] with explicit codec and appends it into `out`.
pub fn encode_wal_frame_with_into(
  record: &WalRecord,
  codec: CodecKind,
  out: &mut Vec<u8>,
) -> FormatResult<()> {
  let mut raw = Vec::new();
  encode_ops_into(&record.op_li, WalRecord::COLUMN_LIMIT, &mut raw)?;
  append_wal_frame_into(&raw, codec, 0, 1, record.seq, out)
}

/// Encodes one [`WalRecord`] with explicit codec and checked `u32` header bounds.
pub fn encode_wal_frame_with(record: &WalRecord, codec: CodecKind) -> FormatResult<Vec<u8>> {
  let mut out = Vec::new();
  encode_wal_frame_with_into(record, codec, &mut out)?;
  Ok(out)
}

/// Encodes one [`WalRecord`], keeping frames `< 4 KiB` raw and trying `Lz4Fast` at `>= 4 KiB`.
pub fn encode_wal_frame(record: &WalRecord) -> FormatResult<Vec<u8>> {
  encode_wal_frame_ref(record.seq, &record.op_li)
}

/// Encodes one borrowed WAL record `(seq, op_li)` and appends it into `out`.
pub fn encode_wal_frame_ref_into(seq: u64, op_li: &[WalOp], out: &mut Vec<u8>) -> FormatResult<()> {
  let mut raw = Vec::new();
  encode_ops_into(op_li, WalRecord::COLUMN_LIMIT, &mut raw)?;
  let codec = if raw.len() < WAL_COMPRESS_THRESHOLD {
    CodecKind::Raw
  } else {
    CodecKind::Lz4Fast
  };
  append_wal_frame_into(&raw, codec, 0, 1, seq, out)
}

/// Encodes one WAL record from borrowed `(seq, op_li)` without cloning `WalOp` items.
pub fn encode_wal_frame_ref(seq: u64, op_li: &[WalOp]) -> FormatResult<Vec<u8>> {
  let mut out = Vec::new();
  encode_wal_frame_ref_into(seq, op_li, &mut out)?;
  Ok(out)
}

fn validate_batch_seqs(mut seqs: impl Iterator<Item = u64>) -> FormatResult<(u64, bool)> {
  let Some(first) = seqs.next() else {
    return Err(FormatErr::InvalidBlock(Box::from("empty WAL batch")));
  };
  let mut prev = first;
  let mut sparse = false;
  for seq in seqs {
    if seq <= prev {
      return Err(FormatErr::InvalidBlock(
        format!("non-monotonic WAL batch seq {seq} after {prev}").into(),
      ));
    }
    if seq != prev.saturating_add(1) {
      sparse = true;
    }
    prev = seq;
  }
  Ok((first, sparse))
}

/// Encodes a non-empty batch of [`WalRecord`] entries as one compressed WAL frame.
pub fn encode_wal_batch(records: &[WalRecord], codec: CodecKind) -> FormatResult<Vec<u8>> {
  let (first_seq, sparse) = validate_batch_seqs(records.iter().map(|r| r.seq))?;
  let mut raw = Vec::new();
  let mut prev_seq = first_seq;
  for (idx, rec) in records.iter().enumerate() {
    if idx > 0 && sparse {
      push_var_u64(&mut raw, rec.seq - prev_seq - 1);
      prev_seq = rec.seq;
    }
    encode_ops_into(&rec.op_li, WalRecord::COLUMN_LIMIT, &mut raw)?;
  }
  let flags = WAL_FLAG_BATCH | if sparse { WAL_FLAG_SPARSE_SEQ } else { 0 };
  let mut out = Vec::new();
  append_wal_frame_into(&raw, codec, flags, records.len(), first_seq, &mut out)?;
  Ok(out)
}

/// Encodes a non-empty batch of borrowed `(seq, op_li)` entries and appends into `out`.
pub fn encode_wal_batch_ref_into(
  records: &[(u64, &[WalOp])],
  codec: CodecKind,
  out: &mut Vec<u8>,
) -> FormatResult<()> {
  let (first_seq, sparse) = validate_batch_seqs(records.iter().map(|&(s, _)| s))?;
  let mut raw = Vec::new();
  let mut prev_seq = first_seq;
  for (idx, &(seq, op_li)) in records.iter().enumerate() {
    if idx > 0 && sparse {
      push_var_u64(&mut raw, seq - prev_seq - 1);
      prev_seq = seq;
    }
    encode_ops_into(op_li, WalRecord::COLUMN_LIMIT, &mut raw)?;
  }
  let flags = WAL_FLAG_BATCH | if sparse { WAL_FLAG_SPARSE_SEQ } else { 0 };
  append_wal_frame_into(&raw, codec, flags, records.len(), first_seq, out)
}

/// Encodes a non-empty batch of borrowed `(seq, op_li)` entries as one compressed WAL frame.
pub fn encode_wal_batch_ref(
  records: &[(u64, &[WalOp])],
  codec: CodecKind,
) -> FormatResult<Vec<u8>> {
  let mut out = Vec::new();
  encode_wal_batch_ref_into(records, codec, &mut out)?;
  Ok(out)
}

struct ParsedWalFrame<'a> {
  codec_flags: u8,
  codec: CodecKind,
  record_cnt: u32,
  first_seq: u64,
  raw_len: usize,
  payload: &'a [u8],
  frame_end: usize,
}

fn parse_and_verify_wal_header(
  raw: &[u8],
  limits: WalDecodeLimits,
) -> FormatResult<ParsedWalFrame<'_>> {
  let Ok((hdr, after_hdr)) = WalFrameHeader::ref_from_prefix(raw) else {
    return Err(FormatErr::Truncated);
  };
  if hdr.magic != WAL_MAGIC {
    return Err(FormatErr::BadMagic);
  }
  let ver = hdr.ver.get();
  if ver != FORMAT_VER {
    return Err(FormatErr::UnsupportedVer(ver));
  }
  let codec_flags = hdr.codec_flags;
  if codec_flags & WAL_RESERVED_FLAGS_MASK != 0 {
    return Err(FormatErr::InvalidBlock(
      format!("unsupported WAL flags {codec_flags:#x}").into(),
    ));
  }
  let codec = block_codec_from_tag(codec_flags & WAL_CODEC_MASK)?;
  if hdr.reserved != 0 {
    return Err(FormatErr::InvalidBlock(Box::from(
      "WAL reserved header byte must be zero",
    )));
  }
  let record_cnt = hdr.record_cnt.get();
  if record_cnt == 0 {
    return Err(FormatErr::InvalidBlock(Box::from(
      "WAL frame record_cnt must be non-zero",
    )));
  }
  let first_seq = hdr.first_seq.get();
  let raw_len = hdr.raw_len.get() as usize;
  let stored_len = hdr.stored_len.get() as usize;
  let expected = hdr.crc32c.get();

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
  let Some((payload, _)) = after_hdr.split_at_checked(stored_len) else {
    return Err(FormatErr::Truncated);
  };
  let payload_end = WAL_HEADER_LEN + stored_len;

  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr.as_bytes()[..WAL_HEADER_LEN - 4]);
  hasher.update(payload);
  let actual = hasher.finalize();
  if expected != actual {
    return Err(FormatErr::CorruptCrc { expected, actual });
  }

  Ok(ParsedWalFrame {
    codec_flags,
    codec,
    record_cnt,
    first_seq,
    raw_len,
    payload,
    frame_end: payload_end,
  })
}

/// Verifies header and CRC32C of the first WAL frame and returns its on-disk [`CodecKind`].
pub fn peek_wal_frame_codec(raw: &[u8]) -> FormatResult<CodecKind> {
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
  let mut prev_frame_last_seq: Option<u64> = None;
  let mut codec_ctx: Option<FormatCodec> = None;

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
    if let Some(prev_last) = prev_frame_last_seq
      && parsed.first_seq <= prev_last
    {
      return Err(FormatErr::InvalidBlock(Box::from(
        "WAL frame sequence is not strictly monotonic",
      )));
    }
    let decoded = if parsed.codec == CodecKind::Raw {
      decode_payload(
        CodecKind::Raw,
        parsed.payload,
        parsed.raw_len,
        limits.max_frame_raw_bytes,
      )?
    } else {
      let ctx = match codec_ctx.as_mut() {
        Some(existing) => existing,
        None => codec_ctx.insert(FormatCodec::new()?),
      };
      ctx.decode_payload(
        parsed.codec,
        parsed.payload,
        parsed.raw_len,
        limits.max_frame_raw_bytes,
      )?
    };
    total_decoded = next_total;

    let mut body = decoded.as_ref();
    let frame_last_seq = if parsed.codec_flags & WAL_FLAG_BATCH != 0 {
      let is_sparse = parsed.codec_flags & WAL_FLAG_SPARSE_SEQ != 0;
      let mut prev_seq = 0_u64;
      for idx in 0..parsed.record_cnt {
        let seq = if idx == 0 {
          parsed.first_seq
        } else if is_sparse {
          let gap = take_var_u64(&mut body)?;
          prev_seq
            .checked_add(1)
            .and_then(|s| s.checked_add(gap))
            .ok_or_else(|| FormatErr::InvalidBlock(Box::from("WAL sequence overflow")))?
        } else {
          prev_seq
            .checked_add(1)
            .ok_or_else(|| FormatErr::InvalidBlock(Box::from("WAL sequence overflow")))?
        };
        let op_li = decode_ops_from(&mut body, limits.column_limit)?;
        prev_seq = seq;
        record_li.push(WalRecord { seq, op_li });
      }
      if !body.is_empty() {
        return Err(FormatErr::InvalidBlock(Box::from(
          "trailing bytes in batch WAL frame",
        )));
      }
      prev_seq
    } else {
      if parsed.record_cnt != 1 || parsed.codec_flags & WAL_FLAG_SPARSE_SEQ != 0 {
        return Err(FormatErr::InvalidBlock(Box::from(
          "single WAL frame must declare record_cnt == 1 without sparse seq",
        )));
      }
      let op_li = decode_ops_from(&mut body, limits.column_limit)?;
      if !body.is_empty() {
        return Err(FormatErr::InvalidBlock(Box::from(
          "trailing bytes in single WAL frame",
        )));
      }
      record_li.push(WalRecord {
        seq: parsed.first_seq,
        op_li,
      });
      parsed.first_seq
    };
    prev_frame_last_seq = Some(frame_last_seq);
    pos += parsed.frame_end;
  }

  Ok(WalRecovery {
    record_li,
    valid_byte: pos,
    truncated_tail,
  })
}

/// Decodes a sealed immutable WAL segment strictly, rejecting any truncated or torn tail at EOF.
pub fn decode_sealed_wal_strict(raw: &[u8]) -> FormatResult<Vec<WalRecord>> {
  decode_sealed_wal_strict_with_limits(raw, WalDecodeLimits::default())
}

/// Decodes a sealed immutable WAL segment with explicit limits, rejecting truncated tails at EOF.
pub fn decode_sealed_wal_strict_with_limits(
  raw: &[u8],
  limits: WalDecodeLimits,
) -> FormatResult<Vec<WalRecord>> {
  let recovery = decode_wal_stream_with_limits(raw, limits)?;
  if recovery.truncated_tail || recovery.valid_byte != raw.len() {
    return Err(FormatErr::Truncated);
  }
  Ok(recovery.record_li)
}

/// Returns `true` when the successor sealed WAL segment starts at or before `wm`, guaranteeing
/// all records in `[first_seq, next_first_seq)` strictly precede `wm` without reading the segment.
#[inline]
#[must_use]
pub const fn wal_segment_precedes_by_next(next_first_seq: Option<u64>, wm: u64) -> bool {
  match next_first_seq {
    Some(next) => next <= wm,
    None => false,
  }
}

/// Error returned when checking a sealed WAL segment against its expected starting sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SealedWalCheckErr {
  /// Wire format, CRC, truncation, or column limit violation.
  Format(FormatErr),
  /// Frame sequence diverged from the expected contiguous starting sequence.
  Sequence {
    /// Expected contiguous WAL sequence number.
    expected: u64,
    /// Actual WAL sequence number observed in the decoded frame.
    actual: u64,
  },
}

/// Validates that `rec_li` is non-empty, starts at `expected_start`, increments monotonically
/// without gaps, and satisfies `WalRecord::validate_ops`, returning the highest sequence.
pub fn validate_wal_seq_range(
  expected_start: u64,
  rec_li: &[WalRecord],
) -> Result<u64, SealedWalCheckErr> {
  let Some(first) = rec_li.first() else {
    return Err(SealedWalCheckErr::Format(FormatErr::Truncated));
  };
  let mut expected = expected_start;
  if first.seq != expected {
    return Err(SealedWalCheckErr::Sequence {
      expected,
      actual: first.seq,
    });
  }
  WalRecord::validate_ops(first.op_li()).map_err(SealedWalCheckErr::Format)?;
  for rec in &rec_li[1..] {
    expected = expected
      .checked_add(1)
      .ok_or(SealedWalCheckErr::Format(FormatErr::WalTooLarge))?;
    if rec.seq != expected {
      return Err(SealedWalCheckErr::Sequence {
        expected,
        actual: rec.seq,
      });
    }
    WalRecord::validate_ops(rec.op_li()).map_err(SealedWalCheckErr::Format)?;
  }
  Ok(expected)
}

/// Strictly decodes a sealed WAL segment, validates starting sequence `expected_first_seq`,
/// strict `+1` sequence continuity, and op bounds, and returns its highest sequence number.
pub fn sealed_wal_last_seq(raw: &[u8], expected_first_seq: u64) -> Result<u64, SealedWalCheckErr> {
  let record_li = decode_sealed_wal_strict(raw).map_err(SealedWalCheckErr::Format)?;
  validate_wal_seq_range(expected_first_seq, &record_li)
}
