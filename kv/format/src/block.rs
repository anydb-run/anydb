//! Prefix-compressed fine-grained SST data block (4 KiB - 64 KiB) with restart binary search.

use core::cmp::Ordering;

use crc32fast::hash as crc32;

use crate::error::{FormatErr, FormatResult};

/// Minimum recommended data block size (4 KiB).
pub const MIN_BLOCK_SIZE: usize = 4 * 1024;
/// Default data block size (16 KiB) avoiding 4 MiB chunk read amplification.
pub const DEFAULT_BLOCK_SIZE: usize = 16 * 1024;
/// Maximum recommended data block size (64 KiB).
pub const MAX_BLOCK_SIZE: usize = 64 * 1024;
/// Entries between full-key restart points for binary search.
pub const RESTART_INTERVAL: usize = 16;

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

/// Builds a prefix-compressed SST data block with trailing restarts and CRC32.
#[derive(Debug, Default)]
pub struct BlockBuilder {
  buf: Vec<u8>,
  restart_li: Vec<u32>,
  last_key: Vec<u8>,
  entry_cnt: usize,
}

impl BlockBuilder {
  /// Creates an empty block builder.
  pub fn new() -> Self {
    Self::default()
  }

  /// Appends one sorted entry `(key, kind, val)` to the block.
  pub fn push(&mut self, key: &[u8], kind: EntryKind, val: &[u8]) {
    let shared = if self.entry_cnt.is_multiple_of(RESTART_INTERVAL) {
      let off = u32::try_from(self.buf.len()).unwrap_or(u32::MAX);
      self.restart_li.push(off);
      0_usize
    } else {
      let max_shared = self.last_key.len().min(key.len());
      let mut n = 0_usize;
      while n < max_shared && self.last_key[n] == key[n] {
        n += 1;
      }
      n
    };
    let unshared = key.len() - shared;
    let val_bytes = if kind == EntryKind::Delete { &[][..] } else { val };

    self.buf.extend_from_slice(&(shared as u32).to_le_bytes());
    self.buf.extend_from_slice(&(unshared as u32).to_le_bytes());
    self
      .buf
      .extend_from_slice(&(val_bytes.len() as u32).to_le_bytes());
    self.buf.push(kind as u8);
    self.buf.extend_from_slice(&key[shared..]);
    self.buf.extend_from_slice(val_bytes);

    self.last_key.clear();
    self.last_key.extend_from_slice(key);
    self.entry_cnt += 1;
  }

  /// Estimated encoded byte size including restart array and CRC32 trailer.
  #[inline]
  pub fn estimated_size(&self) -> usize {
    self.buf.len() + self.restart_li.len() * 4 + 8
  }

  /// Number of entries appended so far.
  #[inline]
  pub const fn entry_cnt(&self) -> usize {
    self.entry_cnt
  }

  /// Returns `true` when no entries have been added.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.entry_cnt == 0
  }

  /// Finalizes the block, appending the restart table, count, and CRC32 checksum.
  pub fn finish(mut self) -> Vec<u8> {
    for &off in &self.restart_li {
      self.buf.extend_from_slice(&off.to_le_bytes());
    }
    self
      .buf
      .extend_from_slice(&(self.restart_li.len() as u32).to_le_bytes());
    let sum = crc32(&self.buf);
    self.buf.extend_from_slice(&sum.to_le_bytes());
    self.buf
  }
}

/// Value payload decoded for a single entry lookup.
pub type BlockLookup = (EntryKind, Vec<u8>);

/// Verified immutable SST data block supporting binary search across restart points.
#[derive(Debug, Clone)]
pub struct DataBlock {
  raw: Vec<u8>,
  data_end: usize,
  restart_li: Vec<u32>,
}

impl DataBlock {
  /// Validates trailing CRC32 and restart offset invariants, returning a decoded block handle.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    if raw.len() < 8 {
      return Err(FormatErr::Truncated);
    }
    let crc_off = raw.len() - 4;
    let expected = read_u32_le(raw, crc_off)?;
    let actual = crc32(&raw[..crc_off]);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    let cnt_off = crc_off - 4;
    let restart_cnt = read_u32_le(raw, cnt_off)? as usize;
    let table_byte = restart_cnt
      .checked_mul(4)
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("restart table overflow")))?;
    if table_byte > cnt_off {
      return Err(FormatErr::Truncated);
    }
    let data_end = cnt_off - table_byte;
    let mut restart_li = Vec::with_capacity(restart_cnt);
    let mut prev: Option<u32> = None;
    for i in 0..restart_cnt {
      let off = read_u32_le(raw, data_end + i * 4)?;
      if (off as usize) >= data_end {
        return Err(FormatErr::InvalidBlock(Box::from(
          "restart offset past block data",
        )));
      }
      if let Some(p) = prev
        && off <= p
      {
        return Err(FormatErr::InvalidBlock(Box::from(
          "restart offsets not strictly ascending",
        )));
      }
      prev = Some(off);
      restart_li.push(off);
    }
    Ok(Self {
      raw: raw.to_vec(),
      data_end,
      restart_li,
    })
  }

  /// Binary-searches restart points and scans at most one bucket to find `target`.
  pub fn get(&self, target: &[u8]) -> FormatResult<Option<BlockLookup>> {
    if self.restart_li.is_empty() {
      return Ok(None);
    }
    let mut lo = 0_usize;
    let mut hi = self.restart_li.len();
    while lo < hi {
      let mid = lo + (hi - lo) / 2;
      let mut pos = self.restart_li[mid] as usize;
      let mut key = Vec::new();
      let (kind, _) = self.decode_entry_at(&mut pos, &mut key)?;
      let _ = kind;
      match key.as_slice().cmp(target) {
        Ordering::Less => lo = mid + 1,
        Ordering::Greater => hi = mid,
        Ordering::Equal => {
          let mut pos2 = self.restart_li[mid] as usize;
          let mut key2 = Vec::new();
          let (k, v) = self.decode_entry_at(&mut pos2, &mut key2)?;
          return Ok(Some((k, v)));
        }
      }
    }
    let start_bucket = lo.saturating_sub(1);
    let mut pos = self.restart_li[start_bucket] as usize;
    let limit = if start_bucket + 1 < self.restart_li.len() {
      self.restart_li[start_bucket + 1] as usize
    } else {
      self.data_end
    };
    let mut key = Vec::new();
    while pos < limit {
      let (kind, val) = self.decode_entry_at(&mut pos, &mut key)?;
      match key.as_slice().cmp(target) {
        Ordering::Equal => return Ok(Some((kind, val))),
        Ordering::Greater => return Ok(None),
        Ordering::Less => {}
      }
    }
    Ok(None)
  }

  /// Decodes all sorted entries contained in this block.
  pub fn entry_li(&self) -> FormatResult<Vec<BlockEntry>> {
    let mut out = Vec::new();
    let mut pos = 0_usize;
    let mut key = Vec::new();
    while pos < self.data_end {
      let (kind, val) = self.decode_entry_at(&mut pos, &mut key)?;
      out.push(BlockEntry {
        key: key.clone(),
        kind,
        val,
      });
    }
    Ok(out)
  }

  fn decode_entry_at(
    &self,
    pos: &mut usize,
    key_buf: &mut Vec<u8>,
  ) -> FormatResult<BlockLookup> {
    let hdr_end = pos.checked_add(13).ok_or(FormatErr::Truncated)?;
    if hdr_end > self.data_end {
      return Err(FormatErr::Truncated);
    }
    let shared = read_u32_le(&self.raw, *pos)? as usize;
    let unshared = read_u32_le(&self.raw, *pos + 4)? as usize;
    let val_len = read_u32_le(&self.raw, *pos + 8)? as usize;
    let kind = EntryKind::from_byte(self.raw[*pos + 12])?;
    *pos = hdr_end;

    if shared > key_buf.len() {
      return Err(FormatErr::InvalidBlock(Box::from(
        "shared prefix exceeds previous key",
      )));
    }
    let key_end = pos.checked_add(unshared).ok_or(FormatErr::Truncated)?;
    let val_end = key_end.checked_add(val_len).ok_or(FormatErr::Truncated)?;
    if val_end > self.data_end {
      return Err(FormatErr::Truncated);
    }
    key_buf.truncate(shared);
    key_buf.extend_from_slice(&self.raw[*pos..key_end]);
    let val = self.raw[key_end..val_end].to_vec();
    *pos = val_end;
    Ok((kind, val))
  }
}

fn read_u32_le(buf: &[u8], off: usize) -> FormatResult<u32> {
  let end = off.checked_add(4).ok_or(FormatErr::Truncated)?;
  let slice = buf.get(off..end).ok_or(FormatErr::Truncated)?;
  let mut arr = [0_u8; 4];
  arr.copy_from_slice(slice);
  Ok(u32::from_le_bytes(arr))
}
