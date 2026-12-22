//! Prefix-compressed SST data block backed by `prefix_block` (`eliasfano` + `fearless_simd`).

use crc32fast::hash as crc32;
use prefix_block::{Block, BlockBuilder as PrefixBuilder, DEFAULT_RESTART_INTERVAL};

use crate::error::{FormatErr, FormatResult};

/// Minimum recommended data block size (4 KiB).
pub const MIN_BLOCK_SIZE: usize = 4 * 1024;
/// Default data block size (16 KiB) avoiding 4 MiB chunk read amplification.
pub const DEFAULT_BLOCK_SIZE: usize = 16 * 1024;
/// Maximum recommended data block size (64 KiB).
pub const MAX_BLOCK_SIZE: usize = 64 * 1024;

/// Mutation tag encoded inside one SST data block entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum EntryKind {
  /// Live key/value record.
  Put = 1,
  /// Tombstone marking key deletion.
  Delete = 2,
}

impl EntryKind {
  fn from_byte(b: u8) -> FormatResult<Self> {
    match b {
      1 => Ok(Self::Put),
      2 => Ok(Self::Delete),
      other => Err(FormatErr::InvalidBlock(
        format!("unknown entry kind {other}").into(),
      )),
    }
  }
}

/// Decoded key/value or tombstone record from a [`DataBlock`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockEntry {
  /// Full uncompressed key bytes.
  pub key: Vec<u8>,
  /// Record kind (`Put` or `Delete`).
  pub kind: EntryKind,
  /// Value bytes (empty for `Delete`).
  pub val: Vec<u8>,
}

/// Builds a CRC32-protected SST data block backed by [`prefix_block::BlockBuilder`].
#[derive(Debug)]
pub struct BlockBuilder {
  inner: PrefixBuilder,
  est_bytes: usize,
  val_scratch: Vec<u8>,
}

impl Default for BlockBuilder {
  fn default() -> Self {
    Self::new()
  }
}

impl BlockBuilder {
  /// Creates an empty block builder using `prefix_block::DEFAULT_RESTART_INTERVAL`.
  pub fn new() -> Self {
    Self {
      inner: PrefixBuilder::with_restart_interval(DEFAULT_RESTART_INTERVAL),
      est_bytes: 28,
      val_scratch: Vec::new(),
    }
  }

  /// Appends one strictly sorted entry `(key, kind, val)` to the block.
  pub fn push(&mut self, key: &[u8], kind: EntryKind, val: &[u8]) -> FormatResult<()> {
    let val_bytes = if kind == EntryKind::Delete { &[][..] } else { val };
    self.val_scratch.clear();
    self.val_scratch.reserve(1 + val_bytes.len());
    self.val_scratch.push(kind as u8);
    self.val_scratch.extend_from_slice(val_bytes);
    self
      .inner
      .push(key, &self.val_scratch)
      .map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?;
    self.est_bytes = self
      .est_bytes
      .saturating_add(4 + key.len() / 2 + 1 + val_bytes.len());
    Ok(())
  }

  /// Estimated encoded byte size including restart index, footer, and CRC32 trailer.
  #[inline]
  pub const fn estimated_size(&self) -> usize {
    self.est_bytes
  }

  /// Number of entries appended so far.
  #[inline]
  pub fn entry_cnt(&self) -> usize {
    self.inner.len()
  }

  /// Returns `true` when no entries have been added.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }

  /// Finalizes the block, appending the outer CRC32 checksum.
  pub fn finish(self) -> Vec<u8> {
    let mut out = self.inner.finish();
    let sum = crc32(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    out
  }
}

/// Value payload decoded for a single entry lookup.
pub type BlockLookup = (EntryKind, Vec<u8>);

/// Verified immutable SST data block supporting binary search without re-validation.
#[derive(Debug, Clone)]
pub struct DataBlock {
  block: Block,
}

impl DataBlock {
  /// Validates trailing CRC32 and `prefix_block` structural invariants once.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    if raw.len() < 4 {
      return Err(FormatErr::Truncated);
    }
    let body_len = raw.len() - 4;
    let expected = u32::from_le_bytes([
      raw[body_len],
      raw[body_len + 1],
      raw[body_len + 2],
      raw[body_len + 3],
    ]);
    let actual = crc32(&raw[..body_len]);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    let block = Block::from_bytes(raw[..body_len].into())
      .map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?;
    Ok(Self { block })
  }

  /// Binary-searches restart points and scans at most one group to find `target`.
  pub fn get(&self, target: &[u8]) -> FormatResult<Option<BlockLookup>> {
    let Some(val) = self.block.get(target) else {
      return Ok(None);
    };
    decode_val(val).map(Some)
  }

  /// Decodes all sorted entries contained in this block.
  pub fn entry_li(&self) -> FormatResult<Vec<BlockEntry>> {
    let mut out = Vec::with_capacity(self.block.len());
    let mut cursor = self.block.iter();
    while cursor.valid() {
      let key = cursor
        .key()
        .ok_or_else(|| FormatErr::InvalidBlock(Box::from("missing block key")))?;
      let raw_val = cursor
        .val()
        .ok_or_else(|| FormatErr::InvalidBlock(Box::from("missing block value")))?;
      let (kind, val) = decode_val(raw_val)?;
      out.push(BlockEntry {
        key: key.to_vec(),
        kind,
        val,
      });
      if !cursor.advance() {
        break;
      }
    }
    Ok(out)
  }
}

fn decode_val(raw: &[u8]) -> FormatResult<BlockLookup> {
  let (&tag, payload) = raw
    .split_first()
    .ok_or_else(|| FormatErr::InvalidBlock(Box::from("empty entry value")))?;
  let kind = EntryKind::from_byte(tag)?;
  let val = if kind == EntryKind::Delete {
    Vec::new()
  } else {
    payload.to_vec()
  };
  Ok((kind, val))
}
