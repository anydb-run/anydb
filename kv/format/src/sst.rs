//! Streaming SST builder, incremental filter/index assembly, and fixed 64-byte footer.

use core::mem;

use crate::{
  block::{BlockBuilder, DEFAULT_BLOCK_SIZE, EntryKind, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE},
  codec::{CompressionKind, checked_u32, crc32c},
  error::{FormatErr, FormatResult},
  filter::{FilterKeyDomain, FilterPolicy, KeySplitFn, SstFilterBuilder},
  index::{
    BlockHandle, DEFAULT_INDEX_INLINE_THRESHOLD, DEFAULT_INDEX_PARTITION_BYTES, EncodedIndex,
    IndexEntry, SstIndex, shortest_separator,
  },
};

/// Explicit SST file magic bytes (`ASST`).
pub const SST_MAGIC: [u8; 4] = *b"ASST";
/// Current SST, WAL, block, filter, index, and Manifest format version.
pub const FORMAT_VER: u16 = 3;
/// Exact fixed byte length of [`SstFooter`].
pub const FOOTER_LEN: usize = 64;
/// Checksum type tag indicating Castagnoli CRC32C (`1`).
pub const CHECKSUM_TYPE_CRC32C: u8 = 1;
/// Recommended single-tail `range_read` window (64 KiB) covering footer + top index + small filter.
pub const SST_TAIL_PREFETCH_BYTES: usize = 64 * 1024;

/// Fixed 64-byte SST trailer enabling single-range-read discovery of filter, index, and metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SstFooter {
  /// Format version tag.
  pub ver: u16,
  /// Checksum algorithm identifier (`CHECKSUM_TYPE_CRC32C`).
  pub checksum_type: u8,
  /// Incompatible feature bitflags (unknown non-zero bits reject decoding).
  pub incompat_flags: u32,
  /// Compatible feature bitflags (`0` in phase 1).
  pub compat_flags: u32,
  /// Byte offset of the uncompressed `AFLT` filter block.
  pub filter_off: u64,
  /// Byte length of the filter block.
  pub filter_len: u32,
  /// Byte offset of the top-level `AIDX` index block (immediately follows filter).
  pub index_off: u64,
  /// Byte length of the top-level index block.
  pub index_len: u32,
  /// Total entries across all data blocks.
  pub entry_cnt: u64,
  /// Minimum MVCC timestamp across entries (`0` if unrecorded).
  pub min_ts: u64,
  /// Maximum MVCC timestamp across entries (`0` if unrecorded).
  pub max_ts: u64,
}

#[repr(C, packed)]
struct SstFooterWire {
  magic: [u8; 4],
  ver: [u8; 2],
  checksum_type: u8,
  reserved: u8,
  incompat_flags: [u8; 4],
  compat_flags: [u8; 4],
  filter_off: [u8; 8],
  entry_cnt: [u8; 8],
  min_ts: [u8; 8],
  max_ts: [u8; 8],
  filter_len: [u8; 4],
  index_len: [u8; 4],
  reserved_tail: [u8; 4],
  crc32c: [u8; 4],
}

const _: () = assert!(mem::size_of::<SstFooterWire>() == FOOTER_LEN);

#[inline]
fn take_bytes<const N: usize>(src: &mut &[u8]) -> FormatResult<[u8; N]> {
  let (head, rest) = src.split_first_chunk::<N>().ok_or(FormatErr::Truncated)?;
  *src = rest;
  Ok(*head)
}

#[inline]
fn take_u8(src: &mut &[u8]) -> FormatResult<u8> {
  let (&b, rest) = src.split_first().ok_or(FormatErr::Truncated)?;
  *src = rest;
  Ok(b)
}

#[inline]
fn put_bytes<const N: usize>(dst: &mut &mut [u8], val: &[u8; N]) {
  let slice = mem::take(dst);
  if let Some((head, rest)) = slice.split_first_chunk_mut::<N>() {
    *head = *val;
    *dst = rest;
  }
}

#[inline]
fn put_u8(dst: &mut &mut [u8], val: u8) {
  let slice = mem::take(dst);
  if let Some((head, rest)) = slice.split_first_mut() {
    *head = val;
    *dst = rest;
  }
}

impl SstFooterWire {
  fn from_footer(footer: &SstFooter) -> Self {
    Self {
      magic: SST_MAGIC,
      ver: footer.ver.to_le_bytes(),
      checksum_type: footer.checksum_type,
      reserved: 0,
      incompat_flags: footer.incompat_flags.to_le_bytes(),
      compat_flags: footer.compat_flags.to_le_bytes(),
      filter_off: footer.filter_off.to_le_bytes(),
      entry_cnt: footer.entry_cnt.to_le_bytes(),
      min_ts: footer.min_ts.to_le_bytes(),
      max_ts: footer.max_ts.to_le_bytes(),
      filter_len: footer.filter_len.to_le_bytes(),
      index_len: footer.index_len.to_le_bytes(),
      reserved_tail: [0; 4],
      crc32c: [0; 4],
    }
  }

  fn encode_array(&self) -> [u8; FOOTER_LEN] {
    let mut out = [0_u8; FOOTER_LEN];
    let (body, crc_b) = out.split_at_mut(FOOTER_LEN - 4);
    let mut cur: &mut [u8] = body;
    put_bytes(&mut cur, &self.magic);
    put_bytes(&mut cur, &self.ver);
    put_u8(&mut cur, self.checksum_type);
    put_u8(&mut cur, self.reserved);
    put_bytes(&mut cur, &self.incompat_flags);
    put_bytes(&mut cur, &self.compat_flags);
    put_bytes(&mut cur, &self.filter_off);
    put_bytes(&mut cur, &self.entry_cnt);
    put_bytes(&mut cur, &self.min_ts);
    put_bytes(&mut cur, &self.max_ts);
    put_bytes(&mut cur, &self.filter_len);
    put_bytes(&mut cur, &self.index_len);
    put_bytes(&mut cur, &self.reserved_tail);
    let sum = crc32c(body);
    crc_b.copy_from_slice(&sum.to_le_bytes());
    out
  }

  fn read_body(src: &mut &[u8]) -> FormatResult<Self> {
    Ok(Self {
      magic: take_bytes::<4>(src)?,
      ver: take_bytes::<2>(src)?,
      checksum_type: take_u8(src)?,
      reserved: take_u8(src)?,
      incompat_flags: take_bytes::<4>(src)?,
      compat_flags: take_bytes::<4>(src)?,
      filter_off: take_bytes::<8>(src)?,
      entry_cnt: take_bytes::<8>(src)?,
      min_ts: take_bytes::<8>(src)?,
      max_ts: take_bytes::<8>(src)?,
      filter_len: take_bytes::<4>(src)?,
      index_len: take_bytes::<4>(src)?,
      reserved_tail: take_bytes::<4>(src)?,
      crc32c: [0; 4],
    })
  }
}

impl SstFooter {
  /// Serializes into an exact contiguous 64-byte array protected by CRC32C.
  pub fn encode(&self) -> [u8; FOOTER_LEN] {
    SstFooterWire::from_footer(self).encode_array()
  }

  /// Validates length, magic, version, CRC32C, `incompat_flags`, section bounds, and timestamp order.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    if raw.len() != FOOTER_LEN {
      return Err(FormatErr::Truncated);
    }
    let (body, crc_b) = raw.split_last_chunk::<4>().ok_or(FormatErr::Truncated)?;
    let mut cur = body;
    let wire = SstFooterWire::read_body(&mut cur)?;
    if wire.magic != SST_MAGIC {
      return Err(FormatErr::BadMagic);
    }
    let ver = u16::from_le_bytes(wire.ver);
    if ver != FORMAT_VER {
      return Err(FormatErr::UnsupportedVer(ver));
    }
    let expected = u32::from_le_bytes(*crc_b);
    let actual = crc32c(body);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    if wire.checksum_type != CHECKSUM_TYPE_CRC32C {
      return Err(FormatErr::UnsupportedCodec(wire.checksum_type));
    }
    if wire.reserved != 0 {
      return Err(FormatErr::InvalidBlock(Box::from(
        "footer reserved byte must be zero",
      )));
    }
    let incompat_flags = u32::from_le_bytes(wire.incompat_flags);
    if incompat_flags != 0 {
      return Err(FormatErr::InvalidBlock(
        format!("unsupported SST incompat_flags {incompat_flags:#x}").into(),
      ));
    }
    let compat_flags = u32::from_le_bytes(wire.compat_flags);
    let filter_off = u64::from_le_bytes(wire.filter_off);
    let entry_cnt = u64::from_le_bytes(wire.entry_cnt);
    let min_ts = u64::from_le_bytes(wire.min_ts);
    let max_ts = u64::from_le_bytes(wire.max_ts);
    let filter_len = u32::from_le_bytes(wire.filter_len);
    let index_len = u32::from_le_bytes(wire.index_len);
    if wire.reserved_tail != [0; 4] {
      return Err(FormatErr::InvalidBlock(Box::from(
        "footer trailing reserved bytes must be zero",
      )));
    }

    if index_len == 0 {
      return Err(FormatErr::InvalidBlock(Box::from(
        "sst footer index_len must be non-zero",
      )));
    }
    if min_ts != 0 && max_ts != 0 && min_ts > max_ts {
      return Err(FormatErr::InvalidBlock(Box::from(
        "sst footer min_ts exceeds max_ts",
      )));
    }

    let index_off = filter_off
      .checked_add(u64::from(filter_len))
      .ok_or(FormatErr::Truncated)?;
    let _ = index_off
      .checked_add(u64::from(index_len))
      .ok_or(FormatErr::Truncated)?;

    Ok(Self {
      ver,
      checksum_type: wire.checksum_type,
      incompat_flags,
      compat_flags,
      filter_off,
      filter_len,
      index_off,
      index_len,
      entry_cnt,
      min_ts,
      max_ts,
    })
  }
}

/// Returns the borrowed slice inside a prefetched tail `window` covering `[off, off + len)`, if fully contained.
#[inline]
pub fn slice_in_window(window: &[u8], window_off: u64, off: u64, len: u32) -> Option<&[u8]> {
  let rel_off = usize::try_from(off.checked_sub(window_off)?).ok()?;
  let end = rel_off.checked_add(len as usize)?;
  window.get(rel_off..end)
}

/// Completed SST tail emitted by [`SstStreamBuilder::finish`].
#[derive(Debug, Clone)]
pub struct SstTail {
  /// Final flushed data block (if any entries remained buffered).
  pub last_block: Option<Vec<u8>>,
  /// Second-level leaf `AIDX` partition blocks written before the filter (empty when flat).
  pub index_partitions: Vec<Vec<u8>>,
  /// Encoded uncompressed `AFLT` filter frame.
  pub filter_bytes: Vec<u8>,
  /// Encoded top-level `AIDX` index frame (flat or partitioned).
  pub index_bytes: Vec<u8>,
  /// Encoded fixed 64-byte footer.
  pub footer_bytes: [u8; FOOTER_LEN],
  /// Smallest key contained in this SST.
  pub min_key: Vec<u8>,
  /// Largest key contained in this SST.
  pub max_key: Vec<u8>,
  /// Total entries written.
  pub entry_cnt: u64,
  /// Total data blocks emitted.
  pub block_cnt: usize,
  /// Decoded footer descriptor.
  pub footer: SstFooter,
}

/// Completed SST payload paired with summary metadata for the manifest.
#[derive(Debug, Clone)]
pub struct BuiltSst {
  /// Full encoded SST object bytes.
  pub bytes: Vec<u8>,
  /// Smallest key contained in this SST.
  pub min_key: Vec<u8>,
  /// Largest key contained in this SST.
  pub max_key: Vec<u8>,
  /// Total entries written.
  pub entry_cnt: u64,
  /// Total data blocks emitted.
  pub block_cnt: usize,
  /// Encoded footer descriptor.
  pub footer: SstFooter,
}

/// Streaming SST builder emitting finished data blocks incrementally without retaining all keys.
#[derive(Debug)]
pub struct SstStreamBuilder {
  target_block_byte: usize,
  index_inline_threshold: usize,
  index_partition_bytes: usize,
  compression: CompressionKind,
  filter_builder: SstFilterBuilder,
  written_off: u64,
  cur_block: BlockBuilder,
  cur_first: Vec<u8>,
  cur_last: Vec<u8>,
  pending_index: Option<(Vec<u8>, BlockHandle)>,
  index: SstIndex,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
  entry_cnt: u64,
  min_ts: u64,
  max_ts: u64,
  compat_flags: u32,
}

impl Default for SstStreamBuilder {
  fn default() -> Self {
    Self::new(DEFAULT_BLOCK_SIZE)
  }
}

impl SstStreamBuilder {
  /// Creates a streaming builder clamping `block_size_byte` into `[4 KiB, 64 KiB]`.
  pub fn new(block_size_byte: usize) -> Self {
    Self {
      target_block_byte: block_size_byte.clamp(MIN_BLOCK_SIZE, MAX_BLOCK_SIZE),
      index_inline_threshold: DEFAULT_INDEX_INLINE_THRESHOLD,
      index_partition_bytes: DEFAULT_INDEX_PARTITION_BYTES,
      compression: CompressionKind::Lz4Frame,
      filter_builder: SstFilterBuilder::new_default(),
      written_off: 0,
      cur_block: BlockBuilder::new(),
      cur_first: Vec::new(),
      cur_last: Vec::new(),
      pending_index: None,
      index: SstIndex::default(),
      min_key: Vec::new(),
      max_key: Vec::new(),
      entry_cnt: 0,
      min_ts: 0,
      max_ts: 0,
      compat_flags: 0,
    }
  }

  /// Sets the block compression codec (`Raw`, `Lz4Frame`, or `Mzstd`).
  #[inline]
  pub const fn with_compression(mut self, compression: CompressionKind) -> Self {
    self.compression = compression;
    self
  }

  /// Configures compression and filter policy according to LSM `level`.
  pub fn with_level(mut self, level: u8) -> FormatResult<Self> {
    self.compression = if level >= 2 {
      CompressionKind::Mzstd
    } else {
      CompressionKind::Lz4Frame
    };
    self.filter_builder = SstFilterBuilder::new(FilterPolicy::for_level(level))?;
    Ok(self)
  }

  /// Overrides the static filter policy.
  pub fn with_filter_policy(mut self, policy: FilterPolicy) -> FormatResult<Self> {
    self.filter_builder = SstFilterBuilder::new(policy)?;
    Ok(self)
  }

  /// Configures the filter chunk key count (`1..=64 Ki`).
  #[inline]
  pub fn with_filter_chunk_keys(mut self, chunk_keys: usize) -> Self {
    self.filter_builder = self.filter_builder.with_chunk_keys(chunk_keys);
    self
  }

  /// Configures whether SSTs with fewer than 128 keys omit their filter frame.
  #[inline]
  pub fn with_small_sst_omit_filter(mut self, omit: bool) -> Self {
    self.filter_builder = self.filter_builder.with_small_sst_omit(omit);
    self
  }

  /// Configures the `RangeDigest` prefix cap (`0` disables range digests).
  #[inline]
  pub fn with_range_digest_max_len(mut self, max_len: u8) -> Self {
    self.filter_builder = self.filter_builder.with_range_max_len(max_len);
    self
  }

  /// Configures both the wire `FilterKeyDomain` tag and matching point-filter key splitter.
  #[inline]
  pub fn with_key_domain(mut self, domain: FilterKeyDomain) -> Self {
    self.filter_builder = self.filter_builder.with_key_domain(domain);
    self
  }

  /// Sets the prefix splitter mapping sorted internal keys to their hashed point-filter slice.
  #[inline]
  pub fn with_key_split(mut self, key_split: KeySplitFn) -> Self {
    self.filter_builder = self.filter_builder.with_key_split(key_split);
    self
  }

  /// Configures inline threshold and leaf partition target size for two-level index partitioning.
  #[inline]
  pub const fn with_index_partition_cfg(
    mut self,
    inline_threshold: usize,
    partition_bytes: usize,
  ) -> Self {
    self.index_inline_threshold = inline_threshold;
    self.index_partition_bytes = partition_bytes;
    self
  }

  /// Records MVCC timestamp bounds and optional compatible flags in the 64-byte footer.
  #[inline]
  pub const fn with_ts_and_flags(mut self, min_ts: u64, max_ts: u64, compat_flags: u32) -> Self {
    self.min_ts = min_ts;
    self.max_ts = max_ts;
    self.compat_flags = compat_flags;
    self
  }

  /// Current retained capacity of the filter builder's reusable `Scratch`.
  #[inline]
  pub fn scratch_bytes(&self) -> usize {
    self.filter_builder.scratch_bytes()
  }

  /// Appends one strictly sorted `(key, kind, val)` entry, emitting a block when full.
  pub fn push(&mut self, key: &[u8], kind: EntryKind, val: &[u8]) -> FormatResult<Option<Vec<u8>>> {
    if self.entry_cnt == 0 {
      self.min_key = key.to_vec();
    }
    self.max_key.clear();
    self.max_key.extend_from_slice(key);

    // Hash the configured key prefix once and feed the incremental chunked filter builder.
    self.filter_builder.push_key(key)?;

    if self.cur_block.is_empty() {
      self.cur_first.clear();
      self.cur_first.extend_from_slice(key);
    }
    self.cur_last.clear();
    self.cur_last.extend_from_slice(key);
    self.cur_block.push(key, kind, val)?;
    self.entry_cnt = self.entry_cnt.saturating_add(1);

    if self.cur_block.estimated_size() >= self.target_block_byte {
      return self.flush_block();
    }
    Ok(None)
  }

  fn flush_block(&mut self) -> FormatResult<Option<Vec<u8>>> {
    if self.cur_block.is_empty() {
      return Ok(None);
    }
    let finished = mem::take(&mut self.cur_block).finish_with(self.compression)?;
    let off = usize::try_from(self.written_off)
      .map_err(|_| FormatErr::InvalidBlock(Box::from("sst offset exceeds usize")))?;
    let handle = BlockHandle::new(off, finished.len())?;
    self.written_off = self
      .written_off
      .checked_add(finished.len() as u64)
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("sst byte length overflow")))?;

    let first_key = mem::take(&mut self.cur_first);
    let last_key = mem::take(&mut self.cur_last);
    if let Some((prev_last, prev_handle)) = self.pending_index.replace((last_key, handle)) {
      let sep_key = shortest_separator(&prev_last, &first_key);
      self.index.entry_li.push(IndexEntry {
        sep_key,
        handle: prev_handle,
      });
    }

    Ok(Some(finished))
  }

  /// Finalizes the trailing data block, optional partition blocks, filter, index, and 64-byte footer.
  pub fn finish(mut self) -> FormatResult<SstTail> {
    if self.entry_cnt == 0 {
      return Err(FormatErr::InvalidBlock(Box::from("cannot build empty SST")));
    }
    let last_block = self.flush_block()?;
    if let Some((last_key, last_handle)) = self.pending_index.take() {
      self.index.entry_li.push(IndexEntry {
        sep_key: last_key,
        handle: last_handle,
      });
    }

    let EncodedIndex {
      top_bytes: index_bytes,
      partitions: index_partitions,
    } = self.index.encode_partitioned_at(
      self.written_off,
      self.index_partition_bytes,
      self.index_inline_threshold,
    )?;

    let mut filter_off = self.written_off;
    for part in &index_partitions {
      filter_off = filter_off
        .checked_add(part.len() as u64)
        .ok_or_else(|| FormatErr::InvalidBlock(Box::from("sst byte length overflow")))?;
    }

    let filter_bytes = self.filter_builder.finish()?.try_encode()?;
    let filter_len = checked_u32(filter_bytes.len())?;
    let index_off = filter_off
      .checked_add(filter_bytes.len() as u64)
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("sst byte length overflow")))?;
    let index_len = checked_u32(index_bytes.len())?;

    let footer = SstFooter {
      ver: FORMAT_VER,
      checksum_type: CHECKSUM_TYPE_CRC32C,
      incompat_flags: 0,
      compat_flags: self.compat_flags,
      filter_off,
      filter_len,
      index_off,
      index_len,
      entry_cnt: self.entry_cnt,
      min_ts: self.min_ts,
      max_ts: self.max_ts,
    };
    let footer_bytes = footer.encode();

    Ok(SstTail {
      last_block,
      index_partitions,
      filter_bytes,
      index_bytes,
      footer_bytes,
      min_key: self.min_key,
      max_key: self.max_key,
      entry_cnt: self.entry_cnt,
      block_cnt: self.index.entry_li.len(),
      footer,
    })
  }
}

/// Convenience SST builder collecting streamed blocks into one contiguous buffer.
#[derive(Debug)]
pub struct SstBuilder {
  inner: SstStreamBuilder,
  buf: Vec<u8>,
}

impl Default for SstBuilder {
  fn default() -> Self {
    Self::new(DEFAULT_BLOCK_SIZE)
  }
}

impl SstBuilder {
  /// Creates an SST builder clamping `block_size_byte` into `[4 KiB, 64 KiB]`.
  pub fn new(block_size_byte: usize) -> Self {
    Self {
      inner: SstStreamBuilder::new(block_size_byte),
      buf: Vec::new(),
    }
  }

  /// Sets the block compression codec (`Raw`, `Lz4Frame`, or `Mzstd`).
  #[inline]
  pub fn with_compression(mut self, compression: CompressionKind) -> Self {
    self.inner = self.inner.with_compression(compression);
    self
  }

  /// Configures compression and filter policy according to LSM `level`.
  pub fn with_level(mut self, level: u8) -> FormatResult<Self> {
    self.inner = self.inner.with_level(level)?;
    Ok(self)
  }

  /// Overrides the static filter policy.
  pub fn with_filter_policy(mut self, policy: FilterPolicy) -> FormatResult<Self> {
    self.inner = self.inner.with_filter_policy(policy)?;
    Ok(self)
  }

  /// Configures the filter chunk key count (`1..=64 Ki`).
  #[inline]
  pub fn with_filter_chunk_keys(mut self, chunk_keys: usize) -> Self {
    self.inner = self.inner.with_filter_chunk_keys(chunk_keys);
    self
  }

  /// Configures whether SSTs with fewer than 128 keys omit their filter frame.
  #[inline]
  pub fn with_small_sst_omit_filter(mut self, omit: bool) -> Self {
    self.inner = self.inner.with_small_sst_omit_filter(omit);
    self
  }

  /// Configures the `RangeDigest` prefix cap (`0` disables range digests).
  #[inline]
  pub fn with_range_digest_max_len(mut self, max_len: u8) -> Self {
    self.inner = self.inner.with_range_digest_max_len(max_len);
    self
  }

  /// Configures both the wire `FilterKeyDomain` tag and matching point-filter key splitter.
  #[inline]
  pub fn with_key_domain(mut self, domain: FilterKeyDomain) -> Self {
    self.inner = self.inner.with_key_domain(domain);
    self
  }

  /// Sets the prefix splitter mapping sorted internal keys to their hashed point-filter slice.
  #[inline]
  pub fn with_key_split(mut self, key_split: KeySplitFn) -> Self {
    self.inner = self.inner.with_key_split(key_split);
    self
  }

  /// Configures inline threshold and leaf partition target size for two-level index partitioning.
  #[inline]
  pub fn with_index_partition_cfg(
    mut self,
    inline_threshold: usize,
    partition_bytes: usize,
  ) -> Self {
    self.inner = self
      .inner
      .with_index_partition_cfg(inline_threshold, partition_bytes);
    self
  }

  /// Current retained capacity of the filter builder's reusable `Scratch`.
  #[inline]
  pub fn scratch_bytes(&self) -> usize {
    self.inner.scratch_bytes()
  }

  /// Appends one strictly sorted `(key, kind, val)` entry.
  pub fn push(&mut self, key: &[u8], kind: EntryKind, val: &[u8]) -> FormatResult<()> {
    if let Some(block) = self.inner.push(key, kind, val)? {
      self.buf.extend_from_slice(&block);
    }
    Ok(())
  }

  /// Finalizes data blocks, optional index partitions, filter, index, and 64-byte footer.
  pub fn finish(mut self) -> FormatResult<BuiltSst> {
    let tail = self.inner.finish()?;
    if let Some(block) = tail.last_block {
      self.buf.extend_from_slice(&block);
    }
    for part in tail.index_partitions {
      self.buf.extend_from_slice(&part);
    }
    self.buf.extend_from_slice(&tail.filter_bytes);
    self.buf.extend_from_slice(&tail.index_bytes);
    self.buf.extend_from_slice(&tail.footer_bytes);

    Ok(BuiltSst {
      bytes: self.buf,
      min_key: tail.min_key,
      max_key: tail.max_key,
      entry_cnt: tail.entry_cnt,
      block_cnt: tail.block_cnt,
      footer: tail.footer,
    })
  }
}
