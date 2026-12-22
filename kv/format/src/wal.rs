//! Framed CRC32-protected WAL codec with crash-tail truncation recovery.

use crc32fast::hash as crc32;
use icode::DEFAULT_LIMIT;

use crate::{
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit WAL frame magic bytes (`AWAL`).
pub const WAL_MAGIC: [u8; 4] = *b"AWAL";
/// Fixed frame header byte length (`magic(4) + ver(2) + len(4) + crc32(4)`).
pub const WAL_HEADER_LEN: usize = 14;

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
    if op_li.len() > DEFAULT_LIMIT {
      return Err(FormatErr::WalTooLarge);
    }
    let mut key_left = DEFAULT_LIMIT;
    let mut val_left = DEFAULT_LIMIT;
    for op in &op_li {
      op.validate()?;
      key_left = key_left
        .checked_sub(op.key.len())
        .ok_or(FormatErr::WalTooLarge)?;
      val_left = val_left
        .checked_sub(op.val.len())
        .ok_or(FormatErr::WalTooLarge)?;
    }
    Ok(Self { seq, op_li })
  }

  /// Operations in their original order, with replay bounds preserved.
  pub fn op_li(&self) -> &[WalOp] {
    &self.op_li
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

/// Encodes one [`WalRecord`] into `[magic: 4][ver: 2][len: 4][crc32: 4][icode payload]`.
pub fn encode_wal_frame(record: &WalRecord) -> Vec<u8> {
  let payload = icode::encode(record);
  let sum = crc32(&payload);
  let mut out = Vec::with_capacity(WAL_HEADER_LEN + payload.len());
  out.extend_from_slice(&WAL_MAGIC);
  out.extend_from_slice(&FORMAT_VER.to_le_bytes());
  out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
  out.extend_from_slice(&sum.to_le_bytes());
  out.extend_from_slice(&payload);
  out
}

/// Decodes a sequence of WAL frames, tolerating a torn tail while rejecting corruption.
pub fn decode_wal_stream(raw: &[u8]) -> FormatResult<WalRecovery> {
  let mut record_li = Vec::new();
  let mut pos = 0_usize;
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
    let ver = u16::from_le_bytes([raw[pos + 4], raw[pos + 5]]);
    if ver != FORMAT_VER {
      return Err(FormatErr::UnsupportedVer(ver));
    }
    let len = u32::from_le_bytes([raw[pos + 6], raw[pos + 7], raw[pos + 8], raw[pos + 9]]) as usize;
    let expected = u32::from_le_bytes([raw[pos + 10], raw[pos + 11], raw[pos + 12], raw[pos + 13]]);
    let Some(payload_end) = pos
      .checked_add(WAL_HEADER_LEN)
      .and_then(|start| start.checked_add(len))
    else {
      truncated_tail = true;
      break;
    };
    if payload_end > raw.len() {
      truncated_tail = true;
      break;
    }
    let payload = &raw[pos + WAL_HEADER_LEN..payload_end];
    let actual = crc32(payload);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    let rec: WalRecord =
      icode::decode(payload).map_err(|e| FormatErr::Codec(format!("{e:?}").into()))?;
    rec.op_li.iter().try_for_each(WalOp::validate)?;
    record_li.push(rec);
    pos = payload_end;
  }

  Ok(WalRecovery {
    record_li,
    valid_byte: pos,
    truncated_tail,
  })
}
