//! Prefix-compressed two-level SST block index backed by `prefix_block` and varint `BlockHandle`s.

use core::{cmp::Ordering, mem};

use icode::varint::{decode_var_u64, push_var_u64, varint_len};
use prefix_block::{
  BlockBuilder as PrefixBuilder, BlockRef, Cursor as PrefixCursor, DEFAULT_RESTART_INTERVAL,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32},
};

use crate::{
  codec::{checked_u32, crc32c},
  error::{FormatErr, FormatResult},
  filter::FilterKeyDomain,
  sst::FORMAT_VER,
};

/// Explicit SST index frame magic bytes (`AIDX`).
pub const INDEX_MAGIC: [u8; 4] = *b"AIDX";
/// Fixed index header length (`magic(4) + ver(2) + flags(1) + entry_cnt(4) + payload_len(4)`).
pub const INDEX_HEADER_LEN: usize = 15;
/// Default maximum number of index entries accepted during decoding.
pub const DEFAULT_MAX_INDEX_ENTRIES: usize = 1_048_576;
/// Default maximum byte length accepted for an encoded index frame (64 MiB).
pub const DEFAULT_MAX_INDEX_BYTES: usize = 64 * 1024 * 1024;
/// Inline flat index threshold (`16 KiB`); larger indexes split into two-level partitions.
pub const DEFAULT_INDEX_INLINE_THRESHOLD: usize = 16 * 1024;
/// Target encoded size (`4 KiB`) for each second-level index partition block.
pub const DEFAULT_INDEX_PARTITION_BYTES: usize = 4 * 1024;
const PREFIX_BLOCK_FOOTER_LEN: usize = 24;

const INDEX_FLAG_PARTITIONED: u8 = 1 << 0;

/// Byte range pointer to one block inside an immutable SST object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
  /// Shortest separator key strictly below the next block's first key (`last_key` on final block).
  pub sep_key: Vec<u8>,
  /// Exact byte range for `ObjStore::range_read`.
  pub handle: BlockHandle,
}

impl IndexEntry {
  /// Worst-case unshared `prefix_block` entry bytes for `(sep_len, handle)`.
  #[inline]
  pub fn worst_case_encoded_len(sep_len: usize, handle: BlockHandle) -> u64 {
    Self::worst_case_encoded_len_for_bounds(sep_len, handle.off, u64::from(handle.len))
  }

  /// Worst-case unshared `prefix_block` entry bytes for `sep_len` and handle bounds.
  #[inline]
  pub fn worst_case_encoded_len_for_bounds(sep_len: usize, max_off: u64, max_len: u64) -> u64 {
    let sep_u64 = sep_len as u64;
    let val_len = (varint_len(max_off) + varint_len(max_len)) as u64;
    1_u64
      .saturating_add(varint_len(sep_u64) as u64)
      .saturating_add(varint_len(val_len) as u64)
      .saturating_add(sep_u64)
      .saturating_add(val_len)
  }
}

/// Summary bounds used to compute an O(1) worst-case encoded index size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexSizeBound {
  /// Total number of leaf index entries.
  pub entry_cnt: usize,
  /// Worst-case unshared entry payload bytes across all leaf entries.
  pub raw_data_bytes: u64,
  /// Sum of separator key lengths across all leaf entries.
  pub sep_len_sum: u64,
  /// Maximum separator key length across all leaf entries.
  pub max_sep_len: usize,
}

fn eliasfano_upper_bytes(len: u64, max_val: u64) -> u64 {
  if len == 0 {
    return 32;
  }
  let max_low_bit = if max_val == 0 {
    0_u64
  } else {
    u64::from(63 - max_val.leading_zeros())
  };
  let lower_words = len.saturating_mul(max_low_bit).div_ceil(64);
  let upper_words = if max_low_bit == 0 {
    len.saturating_add(max_val).div_ceil(64)
  } else {
    len.saturating_mul(3).div_ceil(64)
  };
  let select_len = len.div_ceil(256);
  32_u64.saturating_add(
    lower_words
      .saturating_add(upper_words)
      .saturating_add(select_len)
      .saturating_mul(8),
  )
}

fn ef_partition_sum_upper(big_parts: u64, total_restarts: u64, max_data_bytes: u64) -> u64 {
  if big_parts == 0 || total_restarts == 0 {
    return 0;
  }
  let max_low_bit = if max_data_bytes == 0 {
    0_u64
  } else {
    u64::from(63 - max_data_bytes.leading_zeros())
  };
  let slack = big_parts.saturating_sub(1);
  let lower_words = total_restarts
    .saturating_mul(max_low_bit)
    .div_ceil(64)
    .saturating_add(slack);
  let upper_words = total_restarts
    .saturating_mul(3)
    .div_ceil(64)
    .saturating_add(slack);
  let select_words = total_restarts.div_ceil(256).saturating_add(slack);
  big_parts.saturating_mul(32).saturating_add(
    lower_words
      .saturating_add(upper_words)
      .saturating_add(select_words)
      .saturating_mul(8),
  )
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

/// Computes a separator key `sep` satisfying `prev_last <= sep < next_first` under `domain`.
///
/// For `FilterKeyDomain::UserKeyPrefix`, when `prev_uk < next_uk`, appends a 13-byte max trailer
/// (`[0xFF; 13]`) after `prev_uk` so `split_key` still isolates the user key cleanly.
pub fn shortest_separator_for_domain(
  domain: FilterKeyDomain,
  prev_last: &[u8],
  next_first: &[u8],
) -> Vec<u8> {
  match domain {
    FilterKeyDomain::FullKey => shortest_separator(prev_last, next_first),
    FilterKeyDomain::UserKeyPrefix => {
      let prev_uk = domain.split_key(prev_last);
      let next_uk = domain.split_key(next_first);
      if prev_uk < next_uk {
        let mut sep = Vec::with_capacity(prev_uk.len() + 13);
        sep.extend_from_slice(prev_uk);
        sep.extend_from_slice(&[0xFF_u8; 13]);
        sep
      } else {
        prev_last.to_vec()
      }
    }
  }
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
    let val_len = varint_len(entry.handle.off) + varint_len(u64::from(entry.handle.len));
    data_len = data_len
      .saturating_add(varint_len(shared as u64))
      .saturating_add(varint_len(suffix as u64))
      .saturating_add(varint_len(val_len as u64))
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

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct IndexHeader {
  magic: [u8; 4],
  ver: U16,
  flags: u8,
  entry_cnt: U32,
  payload_len: U32,
}

const _: () = assert!(mem::size_of::<IndexHeader>() == INDEX_HEADER_LEN);

fn encode_frame(flags: u8, total_entry_cnt: usize, payload: &[u8]) -> FormatResult<Vec<u8>> {
  let cnt_u32 = checked_u32(total_entry_cnt)?;
  let payload_len = checked_u32(payload.len())?;
  let hdr = IndexHeader {
    magic: INDEX_MAGIC,
    ver: U16::new(FORMAT_VER),
    flags,
    entry_cnt: U32::new(cnt_u32),
    payload_len: U32::new(payload_len),
  };
  let mut out = Vec::with_capacity(INDEX_HEADER_LEN + payload.len() + 4);
  out.extend_from_slice(hdr.as_bytes());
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
    let (body, crc_b) = raw.split_last_chunk::<4>().ok_or(FormatErr::Truncated)?;
    let expected = u32::from_le_bytes(*crc_b);
    let actual = crc32c(body);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    Self::parse_body_with_limit(raw.len(), body, max_entries, max_bytes)
  }

  /// Parses an index frame whose CRC32C was already validated upon cache admission.
  pub fn from_verified(raw: &'a [u8]) -> FormatResult<Self> {
    if raw.len() < INDEX_HEADER_LEN + 4 {
      return Err(FormatErr::Truncated);
    }
    let (body, _) = raw.split_last_chunk::<4>().ok_or(FormatErr::Truncated)?;
    Self::parse_body_with_limit(
      raw.len(),
      body,
      DEFAULT_MAX_INDEX_ENTRIES,
      DEFAULT_MAX_INDEX_BYTES,
    )
  }

  fn parse_body_with_limit(
    frame_len: usize,
    body: &'a [u8],
    max_entries: usize,
    max_bytes: usize,
  ) -> FormatResult<Self> {
    let Ok((hdr, cur)) = IndexHeader::ref_from_prefix(body) else {
      return Err(FormatErr::Truncated);
    };
    if hdr.magic != INDEX_MAGIC {
      return Err(FormatErr::BadMagic);
    }
    let ver = hdr.ver.get();
    if ver != FORMAT_VER {
      return Err(FormatErr::UnsupportedVer(ver));
    }
    if hdr.flags & !INDEX_FLAG_PARTITIONED != 0 {
      return Err(FormatErr::InvalidBlock(
        format!("unknown index flags {:#x}", hdr.flags).into(),
      ));
    }
    if frame_len > max_bytes {
      return Err(FormatErr::PayloadTooLarge {
        len: frame_len,
        limit: max_bytes,
      });
    }
    let entry_cnt = hdr.entry_cnt.get() as usize;
    if entry_cnt > max_entries {
      return Err(FormatErr::PayloadTooLarge {
        len: entry_cnt,
        limit: max_entries,
      });
    }
    let payload_len = hdr.payload_len.get() as usize;
    if payload_len != cur.len() {
      return Err(FormatErr::InvalidBlock(Box::from(
        "index payload length does not match frame size",
      )));
    }
    let block = BlockRef::from_bytes(cur)
      .map_err(|e| FormatErr::InvalidBlock(format!("invalid index prefix block: {e}").into()))?;
    let partitioned = hdr.flags & INDEX_FLAG_PARTITIONED != 0;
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
    self.find_handle_with_cmp(target, Ord::cmp)
  }

  /// Zero-allocation binary search returning the first block handle whose `sep_key >= target` under `cmp`.
  pub fn find_handle_with_cmp<F>(&self, target: &[u8], cmp: F) -> FormatResult<Option<BlockHandle>>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    let Some(val) = self.block.lower_bound_with_cmp(target, cmp) else {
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

  /// Returns a borrowed cursor positioned at the first entry with `sep_key >= target` under `cmp`.
  #[inline]
  pub fn seek_with_cmp<F>(&self, target: &[u8], cmp: F) -> SstIndexCursor<'a>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    SstIndexCursor {
      inner: self.block.seek_with_cmp(target, cmp),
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
  fn validate_entries_with_domain(&self, domain: FilterKeyDomain) -> FormatResult<()> {
    let mut prev_sep: Option<&[u8]> = None;
    for entry in &self.entry_li {
      if prev_sep
        .is_some_and(|prev| domain.cmp_keys(prev, entry.sep_key.as_slice()) != Ordering::Less)
      {
        return Err(FormatErr::InvalidBlock(Box::from(
          "index separator keys are not strictly ascending",
        )));
      }
      prev_sep = Some(entry.sep_key.as_slice());
    }
    Ok(())
  }

  fn encode_slice_with_domain(
    domain: FilterKeyDomain,
    entries: &[IndexEntry],
    flags: u8,
    total_cnt: usize,
  ) -> FormatResult<Vec<u8>> {
    let mut builder = PrefixBuilder::with_restart_interval(DEFAULT_RESTART_INTERVAL);
    let mut val_buf = Vec::with_capacity(16);
    for entry in entries {
      encode_handle_val(&mut val_buf, entry.handle);
      builder
        .push_with_cmp(&entry.sep_key, &val_buf, |a, b| domain.cmp_keys(a, b))
        .map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?;
    }
    let payload = builder
      .finish()
      .map_err(|e| FormatErr::InvalidBlock(e.to_string().into()))?;
    encode_frame(flags, total_cnt, &payload)
  }

  /// Encodes as a flat single-level `AIDX` frame validated by CRC32C under `FullKey` ordering.
  pub fn encode_checked(&self) -> FormatResult<Vec<u8>> {
    self.encode_checked_with_domain(FilterKeyDomain::FullKey)
  }

  /// Encodes as a flat single-level `AIDX` frame validated by CRC32C under `domain` ordering.
  pub fn encode_checked_with_domain(&self, domain: FilterKeyDomain) -> FormatResult<Vec<u8>> {
    self.validate_entries_with_domain(domain)?;
    Self::encode_slice_with_domain(domain, &self.entry_li, 0, self.entry_li.len())
  }

  /// Encodes inline when small (`<= inline_threshold_bytes`), otherwise emits ~`partition_target_bytes`
  /// second-level leaf partition frames positioned starting at `partitions_base_off` plus a compact
  /// top-level partitioned `AIDX` frame under `FullKey` ordering.
  pub fn encode_partitioned_at(
    &self,
    partitions_base_off: u64,
    partition_target_bytes: usize,
    inline_threshold_bytes: usize,
  ) -> FormatResult<EncodedIndex> {
    self.encode_partitioned_at_with_domain(
      FilterKeyDomain::FullKey,
      partitions_base_off,
      partition_target_bytes,
      inline_threshold_bytes,
    )
  }

  /// Encodes inline or two-level partitioned `AIDX` frames validating separator ordering under `domain`.
  pub fn encode_partitioned_at_with_domain(
    &self,
    domain: FilterKeyDomain,
    partitions_base_off: u64,
    partition_target_bytes: usize,
    inline_threshold_bytes: usize,
  ) -> FormatResult<EncodedIndex> {
    self.validate_entries_with_domain(domain)?;
    if self.entry_li.len() <= 1
      || estimate_flat_index_bytes(&self.entry_li) <= inline_threshold_bytes
    {
      let flat = Self::encode_slice_with_domain(domain, &self.entry_li, 0, self.entry_li.len())?;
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
        .finish()
        .map_err(|e| FormatErr::InvalidBlock(e.to_string().into()))?;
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
        .push_with_cmp(&entry.sep_key, &val_buf, |a, b| domain.cmp_keys(a, b))
        .map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?;
      last_sep = &entry.sep_key;
      cur_count += 1;
    }

    if cur_count > 0 {
      let part_payload = part_builder
        .finish()
        .map_err(|e| FormatErr::InvalidBlock(e.to_string().into()))?;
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

    let top_bytes = Self::encode_slice_with_domain(
      domain,
      &top_entries,
      INDEX_FLAG_PARTITIONED,
      self.entry_li.len(),
    )?;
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
    self.find_handle_with_domain(FilterKeyDomain::FullKey, target)
  }

  /// Binary-searches for the first block handle whose `sep_key >= target` under `domain`.
  pub fn find_handle_with_domain(
    &self,
    domain: FilterKeyDomain,
    target: &[u8],
  ) -> Option<BlockHandle> {
    let idx = self
      .entry_li
      .partition_point(|entry| domain.cmp_keys(entry.sep_key.as_slice(), target) == Ordering::Less);
    self.entry_li.get(idx).map(|entry| entry.handle)
  }

  /// Returns an O(1), never-underestimating upper bound on total encoded `AIDX`
  /// bytes (leaf partitions plus top-level frame) from accumulated [`IndexSizeBound`].
  pub fn worst_case_partitioned_bytes(
    bound: IndexSizeBound,
    partitions_base_off: u64,
    partition_target_bytes: usize,
    inline_threshold_bytes: usize,
  ) -> u64 {
    let restarts = bound.entry_cnt.div_ceil(DEFAULT_RESTART_INTERVAL as usize) as u64;
    let frame_base = (INDEX_HEADER_LEN + 4 + PREFIX_BLOCK_FOOTER_LEN) as u64;
    let flat_restarts = if bound.raw_data_bytes <= u64::from(u16::MAX) {
      restarts.saturating_mul(2)
    } else {
      restarts
        .saturating_mul(2)
        .max(eliasfano_upper_bytes(restarts, bound.raw_data_bytes))
    };
    let flat_upper = frame_base
      .saturating_add(bound.raw_data_bytes)
      .saturating_add(flat_restarts);
    // `estimate_flat_index_bytes` uses 28 instead of 24 for the prefix footer.
    let est_flat_upper = (INDEX_HEADER_LEN as u64 + 4 + 28)
      .saturating_add(bound.raw_data_bytes)
      .saturating_add(restarts.saturating_mul(2));

    if bound.entry_cnt <= 1 || est_flat_upper <= inline_threshold_bytes as u64 {
      return flat_upper;
    }

    let n = bound.entry_cnt as u64;
    let l = bound.raw_data_bytes;
    let part_limit = partition_target_bytes.max(256) as u64;
    let p_max = 1_u64
      .saturating_add(l.saturating_add(n.saturating_sub(1) / 4) / (part_limit - 47))
      .min(n);
    let r_tot = p_max.saturating_add(n.saturating_sub(p_max) / 16);
    let mut parts_restarts = r_tot.saturating_mul(2);
    if l > u64::from(u16::MAX) {
      let big_parts = (l / (u64::from(u16::MAX) + 1)).min(p_max);
      parts_restarts = parts_restarts.saturating_add(ef_partition_sum_upper(big_parts, r_tot, l));
    }
    let parts_total = p_max
      .saturating_mul(frame_base)
      .saturating_add(l)
      .saturating_add(parts_restarts);

    let top_sep_sum = bound
      .sep_len_sum
      .min(p_max.saturating_mul(bound.max_sep_len as u64));
    let max_part_off = partitions_base_off.saturating_add(parts_total);
    let per_top_meta = 2_u64
      .saturating_add(varint_len(bound.max_sep_len as u64) as u64)
      .saturating_add(varint_len(max_part_off) as u64)
      .saturating_add(varint_len(parts_total) as u64);
    let top_data = top_sep_sum.saturating_add(p_max.saturating_mul(per_top_meta));
    let top_restarts = p_max.div_ceil(u64::from(DEFAULT_RESTART_INTERVAL));
    let top_restart_bytes = if top_data <= u64::from(u16::MAX) {
      top_restarts.saturating_mul(2)
    } else {
      top_restarts
        .saturating_mul(2)
        .max(eliasfano_upper_bytes(top_restarts, top_data))
    };
    let top_upper = frame_base
      .saturating_add(top_data)
      .saturating_add(top_restart_bytes);
    flat_upper.max(parts_total.saturating_add(top_upper))
  }
}
