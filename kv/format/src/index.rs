//! Prefix-compressed two-level SST block index backed by `prefix_block` and varint `BlockHandle`s.

use core::mem;

use icode::varint::{decode_var_u64, push_var_u64};
use prefix_block::{
  BlockBuilder as PrefixBuilder, BlockRef, Cursor as PrefixCursor, DEFAULT_RESTART_INTERVAL,
};

use crate::{
  codec::{checked_u32, crc32c, read_u16_le, read_u32_le},
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit SST index frame magic bytes (`AIDX`).
pub const INDEX_MAGIC: [u8; 4] = *b"AIDX";
/// Fixed index header length (`magic(4) + ver(2) + flags(1) + reserved(1) + entry_cnt(4) + payload_len(4)`).
pub const INDEX_HEADER_LEN: usize = 16;
/// Default maximum number of index entries accepted during decoding.
pub const DEFAULT_MAX_INDEX_ENTRIES: usize = 1_048_576;
/// Default maximum byte length accepted for an encoded index frame (64 MiB).
pub const DEFAULT_MAX_INDEX_BYTES: usize = 64 * 1024 * 1024;
/// Inline flat index threshold (`16 KiB`); larger indexes split into two-level partitions.
pub const DEFAULT_INDEX_INLINE_THRESHOLD: usize = 16 * 1024;
/// Target encoded size (`4 KiB`) for each second-level index partition block.
pub const DEFAULT_INDEX_PARTITION_BYTES: usize = 4 * 1024;

const INDEX_FLAG_PARTITIONED: u8 = 1 << 0;

/// Byte range pointer to one block inside an immutable SST object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct BlockHandle {
  /// Starting byte offset in the SST object.
  pub off: u64,
  /// Encoded byte length of the block.
  pub len: u32,
}

impl BlockHandle {
  /// Builds a handle from byte positions, rejecting a section longer than `u32::MAX`.
  pub fn new(off: usize, len: usize) -> FormatResult<Self> {
    Ok(Self {
      off: off as u64,
      len: checked_u32(len)?,
    })
  }
}

/// Owned index entry recording the separator key (`>= block.last_key`, `< next.first_key`).
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct IndexEntry {
  /// Shortest separator key strictly below the next block's first key (`last_key` on final block).
  pub sep_key: Vec<u8>,
  /// Exact byte range for `ObjStore::range_read`.
  pub handle: BlockHandle,
}

/// Result of encoding an SST index in either inline flat or two-level partitioned layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedIndex {
  /// Flat leaf index (`flags=0`) or compact top-level partition index (`flags=INDEX_FLAG_PARTITIONED`).
  pub top_bytes: Vec<u8>,
  /// Second-level leaf `AIDX` partition blocks emitted contiguously before the filter frame.
  pub partitions: Vec<Vec<u8>>,
}

/// Computes the shortest separator `sep` such that `prev_last <= sep < next_first` when `prev_last < next_first`.
pub fn shortest_separator(prev_last: &[u8], next_first: &[u8]) -> Vec<u8> {
  let Some(diff) = prev_last
    .iter()
    .zip(next_first.iter())
    .position(|(a, b)| a != b)
  else {
    return prev_last.to_vec();
  };

  if prev_last[diff] < u8::MAX && prev_last[diff] + 1 < next_first[diff] {
    let mut out = prev_last[..=diff].to_vec();
    out[diff] += 1;
    return out;
  }

  for idx in (diff + 1)..prev_last.len() {
    if prev_last[idx] < u8::MAX {
      let mut out = prev_last[..=idx].to_vec();
      out[idx] += 1;
      return out;
    }
  }

  prev_last.to_vec()
}

#[inline]
const fn varint_len_u64(mut v: u64) -> usize {
  let mut n = 1_usize;
  while v >= 0x80 {
    v >>= 7;
    n += 1;
  }
  n
}

fn estimate_flat_index_bytes(entries: &[IndexEntry]) -> usize {
  let mut data_len = 0_usize;
  let mut prev: &[u8] = &[];
  for (idx, entry) in entries.iter().enumerate() {
    let shared = if idx.is_multiple_of(DEFAULT_RESTART_INTERVAL as usize) {
      0
    } else {
      prev
        .iter()
        .zip(entry.sep_key.iter())
        .take_while(|(a, b)| a == b)
        .count()
    };
    let suffix = entry.sep_key.len() - shared;
    let val_len = varint_len_u64(entry.handle.off) + varint_len_u64(u64::from(entry.handle.len));
    data_len = data_len
      .saturating_add(varint_len_u64(shared as u64))
      .saturating_add(varint_len_u64(suffix as u64))
      .saturating_add(varint_len_u64(val_len as u64))
      .saturating_add(suffix)
      .saturating_add(val_len);
    prev = &entry.sep_key;
  }
  let restart_cnt = entries.len().div_ceil(DEFAULT_RESTART_INTERVAL as usize);
  INDEX_HEADER_LEN + 4 + 28 + data_len + restart_cnt * 2
}

fn encode_handle_val(buf: &mut Vec<u8>, handle: BlockHandle) {
  buf.clear();
  push_var_u64(buf, handle.off);
  push_var_u64(buf, u64::from(handle.len));
}

fn decode_handle_val(val: &[u8]) -> FormatResult<BlockHandle> {
  let map_varint_err = |err| FormatErr::InvalidBlock(format!("invalid index varint: {err}").into());
  let (off, used_off) = decode_var_u64(val).map_err(map_varint_err)?;
  let (len_u64, used_len) = decode_var_u64(&val[used_off..]).map_err(map_varint_err)?;
  if used_off + used_len != val.len() {
    return Err(FormatErr::InvalidBlock(Box::from(
      "trailing bytes in encoded BlockHandle",
    )));
  }
  let len = u32::try_from(len_u64)
    .map_err(|_| FormatErr::InvalidBlock(Box::from("index block handle length exceeds u32")))?;
  Ok(BlockHandle { off, len })
}

fn encode_frame(flags: u8, total_entry_cnt: usize, payload: &[u8]) -> FormatResult<Vec<u8>> {
  let cnt_u32 = checked_u32(total_entry_cnt)?;
  let payload_len = checked_u32(payload.len())?;
  let mut out = Vec::with_capacity(INDEX_HEADER_LEN + payload.len() + 4);
  out.extend_from_slice(&INDEX_MAGIC);
  out.extend_from_slice(&FORMAT_VER.to_le_bytes());
  out.push(flags);
  out.push(0);
  out.extend_from_slice(&cnt_u32.to_le_bytes());
  out.extend_from_slice(&payload_len.to_le_bytes());
  out.extend_from_slice(payload);
  let sum = crc32c(&out);
  out.extend_from_slice(&sum.to_le_bytes());
  Ok(out)
}

/// Zero-copy borrowed view over an encoded SST `AIDX` frame.
#[derive(Debug, Clone, Copy)]
pub struct SstIndexRef<'a> {
  partitioned: bool,
  entry_cnt: usize,
  block: BlockRef<'a>,
}

impl<'a> SstIndexRef<'a> {
  /// Verifies CRC32C and structural invariants with default entry/byte limits.
  pub fn decode_checked(raw: &'a [u8]) -> FormatResult<Self> {
    Self::decode_checked_with_limit(raw, DEFAULT_MAX_INDEX_ENTRIES, DEFAULT_MAX_INDEX_BYTES)
  }

  /// Verifies CRC32C FIRST, then parses the `prefix_block` payload within explicit limits.
  pub fn decode_checked_with_limit(
    raw: &'a [u8],
    max_entries: usize,
    max_bytes: usize,
  ) -> FormatResult<Self> {
    if raw.len() < INDEX_HEADER_LEN + 4 {
      return Err(FormatErr::Truncated);
    }
    let crc_off = raw.len() - 4;
    let expected = read_u32_le(raw, crc_off)?;
    let actual = crc32c(&raw[..crc_off]);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    Self::parse_body_with_limit(raw, crc_off, max_entries, max_bytes)
  }

  /// Parses an index frame whose CRC32C was already validated upon cache admission.
  pub fn from_verified(raw: &'a [u8]) -> FormatResult<Self> {
    if raw.len() < INDEX_HEADER_LEN + 4 {
      return Err(FormatErr::Truncated);
    }
    let crc_off = raw.len() - 4;
    Self::parse_body_with_limit(
      raw,
      crc_off,
      DEFAULT_MAX_INDEX_ENTRIES,
      DEFAULT_MAX_INDEX_BYTES,
    )
  }

  fn parse_body_with_limit(
    raw: &'a [u8],
    crc_off: usize,
    max_entries: usize,
    max_bytes: usize,
  ) -> FormatResult<Self> {
    if raw[0..4] != INDEX_MAGIC {
      return Err(FormatErr::BadMagic);
    }
    let ver = read_u16_le(raw, 4)?;
    if ver != FORMAT_VER {
      return Err(FormatErr::UnsupportedVer(ver));
    }
    let flags = raw[6];
    if flags & !INDEX_FLAG_PARTITIONED != 0 {
      return Err(FormatErr::InvalidBlock(
        format!("unknown index flags {flags:#x}").into(),
      ));
    }
    if raw[7] != 0 {
      return Err(FormatErr::InvalidBlock(Box::from(
        "index header reserved byte must be zero",
      )));
    }
    if raw.len() > max_bytes {
      return Err(FormatErr::PayloadTooLarge {
        len: raw.len(),
        limit: max_bytes,
      });
    }
    let entry_cnt = read_u32_le(raw, 8)? as usize;
    if entry_cnt > max_entries {
      return Err(FormatErr::PayloadTooLarge {
        len: entry_cnt,
        limit: max_entries,
      });
    }
    let payload_len = read_u32_le(raw, 12)? as usize;
    let payload_end = INDEX_HEADER_LEN
      .checked_add(payload_len)
      .ok_or(FormatErr::Truncated)?;
    if payload_end != crc_off {
      return Err(FormatErr::InvalidBlock(Box::from(
        "index payload length does not match frame size",
      )));
    }
    let block = BlockRef::from_bytes(&raw[INDEX_HEADER_LEN..payload_end])
      .map_err(|e| FormatErr::InvalidBlock(format!("invalid index prefix block: {e}").into()))?;
    let partitioned = flags & INDEX_FLAG_PARTITIONED != 0;
    if !partitioned && block.len() != entry_cnt {
      return Err(FormatErr::InvalidBlock(Box::from(
        "flat index entry_cnt mismatch",
      )));
    }
    if partitioned && (entry_cnt == 0 || block.is_empty() || block.len() > entry_cnt) {
      return Err(FormatErr::InvalidBlock(Box::from(
        "partitioned index must contain non-empty top-level entries covering >= 1 leaf entries",
      )));
    }

    Ok(Self {
      partitioned,
      entry_cnt,
      block,
    })
  }

  /// Returns `true` when this frame is a top-level partitioned index pointing to leaf partition blocks.
  #[inline]
  pub const fn is_partitioned(&self) -> bool {
    self.partitioned
  }

  /// Total leaf entries covered by this index (or entries inside this partition block).
  #[inline]
  pub const fn entry_cnt(&self) -> usize {
    self.entry_cnt
  }

  /// Number of entries directly stored inside this frame.
  #[inline]
  pub fn block_cnt(&self) -> usize {
    self.block.len()
  }

  /// Zero-allocation binary search returning the first block handle whose `sep_key >= target`.
  pub fn find_handle(&self, target: &[u8]) -> FormatResult<Option<BlockHandle>> {
    let Some(val) = self.block.lower_bound(target) else {
      return Ok(None);
    };
    decode_handle_val(val).map(Some)
  }

  /// Returns a borrowed cursor positioned at entry `0`.
  #[inline]
  pub fn cursor(&self) -> SstIndexCursor<'a> {
    SstIndexCursor {
      inner: self.block.iter(),
    }
  }

  /// Returns a borrowed cursor positioned at the first entry with `sep_key >= target`.
  #[inline]
  pub fn seek(&self, target: &[u8]) -> SstIndexCursor<'a> {
    SstIndexCursor {
      inner: self.block.seek(target),
    }
  }

  /// Decodes the `idx`-th direct entry inside this frame into an owned [`IndexEntry`].
  pub fn get(&self, idx: usize) -> FormatResult<Option<IndexEntry>> {
    if idx >= self.block.len() {
      return Ok(None);
    }
    let mut cur = self.cursor();
    for _ in 0..idx {
      if !cur.advance() {
        return Ok(None);
      }
    }
    if !cur.valid() {
      return Ok(None);
    }
    let (sep_key, handle) = cur.entry()?;
    Ok(Some(IndexEntry {
      sep_key: sep_key.to_vec(),
      handle,
    }))
  }

  /// Materializes an owned flat [`SstIndex`] from this validated frame.
  pub fn to_owned_index(&self) -> FormatResult<SstIndex> {
    let mut entry_li = Vec::with_capacity(self.block.len());
    let mut cur = self.cursor();
    while cur.valid() {
      let (sep_key, handle) = cur.entry()?;
      entry_li.push(IndexEntry {
        sep_key: sep_key.to_vec(),
        handle,
      });
      if !cur.advance() {
        break;
      }
    }
    Ok(SstIndex { entry_li })
  }
}

/// Borrowed sequential cursor over separator entries inside an [`SstIndexRef`].
pub struct SstIndexCursor<'a> {
  inner: PrefixCursor<'a>,
}

impl<'a> SstIndexCursor<'a> {
  /// Returns `true` while positioned at a valid entry.
  #[inline]
  pub fn valid(&self) -> bool {
    self.inner.valid()
  }

  /// Advances to the next separator entry.
  #[inline]
  pub fn advance(&mut self) -> bool {
    self.inner.advance()
  }

  /// Returns `(sep_key, handle)` at the current position.
  #[inline]
  pub fn entry(&self) -> FormatResult<(&[u8], BlockHandle)> {
    let key = self
      .inner
      .key()
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("cursor not positioned on index entry")))?;
    let val = self
      .inner
      .val()
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("cursor missing index handle")))?;
    let handle = decode_handle_val(val)?;
    Ok((key, handle))
  }
}

/// Sorted list of block [`IndexEntry`] descriptors encoded with prefix delta compression.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SstIndex {
  /// Entries sorted in strictly ascending `sep_key` order.
  pub entry_li: Vec<IndexEntry>,
}

impl SstIndex {
  fn validate_entries(&self) -> FormatResult<()> {
    let mut prev_sep: Option<&[u8]> = None;
    for entry in &self.entry_li {
      if prev_sep.is_some_and(|prev| prev >= entry.sep_key.as_slice()) {
        return Err(FormatErr::InvalidBlock(Box::from(
          "index separator keys are not strictly ascending",
        )));
      }
      prev_sep = Some(entry.sep_key.as_slice());
    }
    Ok(())
  }

  fn encode_slice(entries: &[IndexEntry], flags: u8, total_cnt: usize) -> FormatResult<Vec<u8>> {
    let mut builder = PrefixBuilder::with_restart_interval(DEFAULT_RESTART_INTERVAL);
    let mut val_buf = Vec::with_capacity(16);
    for entry in entries {
      encode_handle_val(&mut val_buf, entry.handle);
      builder
        .push(&entry.sep_key, &val_buf)
        .map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?;
    }
    let payload = builder.finish();
    encode_frame(flags, total_cnt, &payload)
  }

  /// Encodes as a flat single-level `AIDX` frame validated by CRC32C.
  pub fn encode_checked(&self) -> FormatResult<Vec<u8>> {
    self.validate_entries()?;
    Self::encode_slice(&self.entry_li, 0, self.entry_li.len())
  }

  /// Encodes inline when small (`<= inline_threshold_bytes`), otherwise emits ~`partition_target_bytes`
  /// second-level leaf partition frames positioned starting at `partitions_base_off` plus a compact
  /// top-level partitioned `AIDX` frame.
  pub fn encode_partitioned_at(
    &self,
    partitions_base_off: u64,
    partition_target_bytes: usize,
    inline_threshold_bytes: usize,
  ) -> FormatResult<EncodedIndex> {
    self.validate_entries()?;
    if self.entry_li.len() <= 1
      || estimate_flat_index_bytes(&self.entry_li) <= inline_threshold_bytes
    {
      let flat = Self::encode_slice(&self.entry_li, 0, self.entry_li.len())?;
      return Ok(EncodedIndex {
        top_bytes: flat,
        partitions: Vec::new(),
      });
    }

    let part_limit = partition_target_bytes.max(256);
    let mut partitions = Vec::new();
    let mut top_entries = Vec::new();
    let mut part_builder = PrefixBuilder::with_restart_interval(DEFAULT_RESTART_INTERVAL);
    let mut val_buf = Vec::with_capacity(16);
    let mut cur_count = 0usize;
    let mut part_off = partitions_base_off;
    let mut last_sep: &[u8] = &[];

    for entry in &self.entry_li {
      if cur_count > 0 && part_builder.estimated_size() + INDEX_HEADER_LEN + 4 >= part_limit {
        let part_payload = mem::replace(
          &mut part_builder,
          PrefixBuilder::with_restart_interval(DEFAULT_RESTART_INTERVAL),
        )
        .finish();
        let part_frame = encode_frame(0, cur_count, &part_payload)?;
        let handle = BlockHandle {
          off: part_off,
          len: checked_u32(part_frame.len())?,
        };
        part_off = part_off
          .checked_add(part_frame.len() as u64)
          .ok_or_else(|| FormatErr::InvalidBlock(Box::from("index partition offset overflow")))?;
        partitions.push(part_frame);
        top_entries.push(IndexEntry {
          sep_key: last_sep.to_vec(),
          handle,
        });
        cur_count = 0;
      }

      encode_handle_val(&mut val_buf, entry.handle);
      part_builder
        .push(&entry.sep_key, &val_buf)
        .map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?;
      last_sep = &entry.sep_key;
      cur_count += 1;
    }

    if cur_count > 0 {
      let part_payload = part_builder.finish();
      let part_frame = encode_frame(0, cur_count, &part_payload)?;
      let handle = BlockHandle {
        off: part_off,
        len: checked_u32(part_frame.len())?,
      };
      partitions.push(part_frame);
      top_entries.push(IndexEntry {
        sep_key: last_sep.to_vec(),
        handle,
      });
    }

    let top_bytes = Self::encode_slice(&top_entries, INDEX_FLAG_PARTITIONED, self.entry_li.len())?;
    Ok(EncodedIndex {
      top_bytes,
      partitions,
    })
  }

  /// Verifies CRC32C and decodes a flat [`SstIndex`] via [`SstIndexRef`].
  pub fn decode_checked(raw: &[u8]) -> FormatResult<Self> {
    Self::decode_checked_with_limit(raw, DEFAULT_MAX_INDEX_ENTRIES, DEFAULT_MAX_INDEX_BYTES)
  }

  /// Verifies CRC32C and decodes a flat [`SstIndex`] enforcing `max_entries` and `max_bytes`.
  pub fn decode_checked_with_limit(
    raw: &[u8],
    max_entries: usize,
    max_bytes: usize,
  ) -> FormatResult<Self> {
    SstIndexRef::decode_checked_with_limit(raw, max_entries, max_bytes)?.to_owned_index()
  }

  /// Binary-searches for the first block handle whose `sep_key >= target`.
  pub fn find_handle(&self, target: &[u8]) -> Option<BlockHandle> {
    let idx = self
      .entry_li
      .partition_point(|entry| entry.sep_key.as_slice() < target);
    self.entry_li.get(idx).map(|entry| entry.handle)
  }
}
