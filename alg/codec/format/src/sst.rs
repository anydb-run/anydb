//! Streaming SST builder, incremental filter/index assembly, and fixed 64-byte footer.

use core::mem;

use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32, U64},
  transmute,
};

use crate::{
  block::{BlockBuilder, DEFAULT_BLOCK_SIZE, EntryKind, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE},
  codec::{COMPRESS_MIN_BYTES, CodecKind, FormatCodec, checked_u32, crc32c},
  error::{FormatErr, FormatResult},
  filter::{FilterKeyDomain, FilterPolicy, KeySplitFn, SstFilterBuilder},
  index::{
    BlockHandle, DEFAULT_INDEX_INLINE_THRESHOLD, DEFAULT_INDEX_PARTITION_BYTES, EncodedIndex,
    IndexEntry, IndexSizeBound, SstIndex, shortest_separator_for_domain,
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

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct SstFooterWire {
  magic: [u8; 4],
  ver: U16,
  checksum_type: u8,
  reserved: u8,
  incompat_flags: U32,
  compat_flags: U32,
  filter_off: U64,
  entry_cnt: U64,
  min_ts: U64,
  max_ts: U64,
  filter_len: U32,
  index_len: U32,
  reserved_tail: [u8; 4],
  crc32c: U32,
}

const _: () = assert!(mem::size_of::<SstFooterWire>() == FOOTER_LEN);

#[inline]
fn validate_ts_bounds(min_ts: u64, max_ts: u64) -> FormatResult<()> {
  if (min_ts != 0 && max_ts == 0) || (min_ts != 0 && min_ts > max_ts) {
    return Err(FormatErr::InvalidBlock(Box::from(
      "sst footer has contradictory min_ts/max_ts bounds",
    )));
  }
  Ok(())
}

impl SstFooter {
  /// Serializes into an exact contiguous 64-byte array protected by CRC32C.
  pub fn encode(&self) -> [u8; FOOTER_LEN] {
    let mut wire = SstFooterWire {
      magic: SST_MAGIC,
      ver: U16::new(self.ver),
      checksum_type: self.checksum_type,
      reserved: 0,
      incompat_flags: U32::new(self.incompat_flags),
      compat_flags: U32::new(self.compat_flags),
      filter_off: U64::new(self.filter_off),
      entry_cnt: U64::new(self.entry_cnt),
      min_ts: U64::new(self.min_ts),
      max_ts: U64::new(self.max_ts),
      filter_len: U32::new(self.filter_len),
      index_len: U32::new(self.index_len),
      reserved_tail: [0; 4],
      crc32c: U32::ZERO,
    };
    let sum = crc32c(&wire.as_bytes()[..FOOTER_LEN - 4]);
    wire.crc32c = U32::new(sum);
    transmute!(wire)
  }

  /// Validates length, magic, version, CRC32C, `incompat_flags`, section bounds, and timestamp order.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    let Ok(wire) = SstFooterWire::ref_from_bytes(raw) else {
      return Err(FormatErr::Truncated);
    };
    if wire.magic != SST_MAGIC {
      return Err(FormatErr::BadMagic);
    }
    let ver = wire.ver.get();
    if ver != FORMAT_VER {
      return Err(FormatErr::UnsupportedVer(ver));
    }
    let expected = wire.crc32c.get();
    let actual = crc32c(&raw[..FOOTER_LEN - 4]);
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
    let incompat_flags = wire.incompat_flags.get();
    if incompat_flags != 0 {
      return Err(FormatErr::InvalidBlock(
        format!("unsupported SST incompat_flags {incompat_flags:#x}").into(),
      ));
    }
    let min_ts = wire.min_ts.get();
    let max_ts = wire.max_ts.get();
    let filter_off = wire.filter_off.get();
    let filter_len = wire.filter_len.get();
    let index_len = wire.index_len.get();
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
    validate_ts_bounds(min_ts, max_ts)?;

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
      compat_flags: wire.compat_flags.get(),
      filter_off,
      filter_len,
      index_off,
      index_len,
      entry_cnt: wire.entry_cnt.get(),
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
  compression: CodecKind,
  key_domain: FilterKeyDomain,
  filter_builder: SstFilterBuilder,
  written_off: u64,
  cur_block: BlockBuilder,
  cur_first: Vec<u8>,
  cur_last: Vec<u8>,
  pending_index: Option<(Vec<u8>, BlockHandle)>,
  index: SstIndex,
  index_raw_data_sum: u64,
  index_sep_len_sum: u64,
  index_max_sep_len: usize,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
  entry_cnt: u64,
  min_ts: u64,
  max_ts: u64,
  compat_flags: u32,
  codec_ctx: Option<FormatCodec>,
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
      compression: CodecKind::Lz4Fast,
      key_domain: FilterKeyDomain::FullKey,
      filter_builder: SstFilterBuilder::new_default(),
      written_off: 0,
      cur_block: BlockBuilder::new(),
      cur_first: Vec::new(),
      cur_last: Vec::new(),
      pending_index: None,
      index: SstIndex::default(),
      index_raw_data_sum: 0,
      index_sep_len_sum: 0,
      index_max_sep_len: 0,
      min_key: Vec::new(),
      max_key: Vec::new(),
      entry_cnt: 0,
      min_ts: 0,
      max_ts: 0,
      compat_flags: 0,
      codec_ctx: None,
    }
  }

  /// Sets the block compression codec (`Raw`, `Lz4Fast`, or `MzstdFrame`).
  #[inline]
  pub const fn with_compression(mut self, compression: CodecKind) -> Self {
    self.compression = compression;
    self
  }

  /// Configures compression and filter policy according to LSM `level`.
  pub fn with_level(mut self, level: u8) -> FormatResult<Self> {
    self.compression = if level >= 2 {
      CodecKind::MzstdFrame
    } else {
      CodecKind::Lz4Fast
    };
    self
      .filter_builder
      .set_policy(FilterPolicy::for_level(level))?;
    Ok(self)
  }

  /// Overrides the static filter policy.
  pub fn with_filter_policy(mut self, policy: FilterPolicy) -> FormatResult<Self> {
    self.filter_builder.set_policy(policy)?;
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
    self.key_domain = domain;
    self.filter_builder = self.filter_builder.with_key_domain(domain);
    self
  }

  /// Sets an MVCC prefix splitter. Pushing a key rejects a noncanonical split offset.
  #[inline]
  pub fn with_key_split(mut self, key_split: KeySplitFn) -> Self {
    self.key_domain = FilterKeyDomain::UserKeyPrefix;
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

  /// Returns an O(1), never-underestimating upper bound on total finished SST bytes
  /// after appending one entry of `(key_len, kind, val_len)` and calling [`Self::finish`].
  pub fn projected_sst_bytes(&self, key_len: usize, kind: EntryKind, val_len: usize) -> u64 {
    let cur_empty = self.cur_block.is_empty();
    let will_cut = !cur_empty
      && (self.cur_block.estimated_size() >= self.target_block_byte
        || self
          .cur_block
          .would_exceed_max_raw_len(key_len, kind, val_len));
    let single_block = BlockBuilder::single_entry_worst_case_block_bytes(key_len, kind, val_len);

    let mut entry_cnt = self.index.entry_li.len();
    let mut raw_data_bytes = self.index_raw_data_sum;
    let mut sep_len_sum = self.index_sep_len_sum;
    let mut max_sep_len = self.index_max_sep_len;
    let mut add_idx = |sep_len: usize, off: u64, len: u64| {
      entry_cnt = entry_cnt.saturating_add(1);
      raw_data_bytes = raw_data_bytes.saturating_add(
        IndexEntry::worst_case_encoded_len_for_bounds(sep_len, off, len),
      );
      sep_len_sum = sep_len_sum.saturating_add(sep_len as u64);
      max_sep_len = max_sep_len.max(sep_len);
    };

    if let Some((prev_last, prev_handle)) = &self.pending_index {
      let sep_len = max_separator_len(self.key_domain, prev_last.len());
      add_idx(sep_len, prev_handle.off, u64::from(prev_handle.len));
    }

    let data_blocks_upper = if cur_empty {
      let off = self.written_off;
      add_idx(key_len, off, single_block);
      off.saturating_add(single_block)
    } else if will_cut {
      let cur_bytes = self.cur_block.estimated_size() as u64;
      let cur_sep_len = max_separator_len(self.key_domain, self.cur_last.len());
      let cur_off = self.written_off;
      add_idx(cur_sep_len, cur_off, cur_bytes);

      let next_off = cur_off.saturating_add(cur_bytes);
      add_idx(key_len, next_off, single_block);
      next_off.saturating_add(single_block)
    } else {
      let cur_plus_new = self
        .cur_block
        .projected_encoded_bytes(key_len, kind, val_len);
      let cur_off = self.written_off;
      add_idx(key_len, cur_off, cur_plus_new);
      cur_off.saturating_add(cur_plus_new)
    };

    let filter_upper = self.filter_builder.projected_encoded_bytes(key_len);
    let index_upper = SstIndex::worst_case_partitioned_bytes(
      IndexSizeBound {
        entry_cnt,
        raw_data_bytes,
        sep_len_sum,
        max_sep_len,
      },
      data_blocks_upper,
      self.index_partition_bytes,
      self.index_inline_threshold,
    );

    data_blocks_upper
      .saturating_add(filter_upper)
      .saturating_add(index_upper)
      .saturating_add(FOOTER_LEN as u64)
  }

  /// Appends one strictly sorted `(key, kind, val)` entry, emitting a block when full.
  pub fn push(&mut self, key: &[u8], kind: EntryKind, val: &[u8]) -> FormatResult<Option<Vec<u8>>> {
    BlockBuilder::validate_single_entry(key.len(), kind, val.len())?;
    // Reject incompatible splits and non-increasing keys before changing any SST bounds.
    self.filter_builder.push_sst_key(key)?;
    let pre_flushed = self.cut_if_needed(key.len(), kind, val.len())?;
    if self.entry_cnt == 0 {
      self.min_key = key.to_vec();
    }
    self.max_key.clear();
    self.max_key.extend_from_slice(key);

    if self.cur_block.is_empty() {
      self.cur_first.clear();
      self.cur_first.extend_from_slice(key);
    }
    self.cur_last.clear();
    self.cur_last.extend_from_slice(key);
    let domain = self.key_domain;
    self
      .cur_block
      .push_with_cmp(key, kind, val, |a, b| domain.cmp_keys(a, b))?;
    self.entry_cnt = self.entry_cnt.saturating_add(1);

    if pre_flushed.is_some() {
      return Ok(pre_flushed);
    }
    if self.cur_block.estimated_size() >= self.target_block_byte {
      return self.flush_block();
    }
    Ok(None)
  }

  /// Flushes the current block before appending an entry that would overflow the raw limit.
  pub fn cut_if_needed(
    &mut self,
    key_len: usize,
    kind: EntryKind,
    val_len: usize,
  ) -> FormatResult<Option<Vec<u8>>> {
    if !self.cur_block.is_empty()
      && (self.cur_block.estimated_size() >= self.target_block_byte
        || self
          .cur_block
          .would_exceed_max_raw_len(key_len, kind, val_len))
    {
      return self.flush_block();
    }
    Ok(None)
  }

  /// Compresses one finished block through the lazily created reusable codec context.
  fn finish_compressed_block(&mut self, block: BlockBuilder) -> FormatResult<Vec<u8>> {
    let mut ctx = match self.codec_ctx.take() {
      Some(ctx) => ctx,
      None => FormatCodec::new()?,
    };
    let res = block.finish_with_codec(self.compression, &mut ctx);
    self.codec_ctx = Some(ctx);
    res
  }

  fn flush_block(&mut self) -> FormatResult<Option<Vec<u8>>> {
    if self.cur_block.is_empty() {
      return Ok(None);
    }
    let block = mem::take(&mut self.cur_block);
    let finished = if self.compression != CodecKind::Raw && block.raw_len() >= COMPRESS_MIN_BYTES {
      self.finish_compressed_block(block)?
    } else {
      block.finish_with(self.compression)?
    };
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
      let sep_key = shortest_separator_for_domain(self.key_domain, &prev_last, &first_key);
      let entry_bytes = IndexEntry::worst_case_encoded_len(sep_key.len(), prev_handle);
      self.index_raw_data_sum = self.index_raw_data_sum.saturating_add(entry_bytes);
      self.index_sep_len_sum = self.index_sep_len_sum.saturating_add(sep_key.len() as u64);
      self.index_max_sep_len = self.index_max_sep_len.max(sep_key.len());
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
    validate_ts_bounds(self.min_ts, self.max_ts)?;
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
    } = self.index.encode_partitioned_at_with_domain(
      self.key_domain,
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

  /// Sets the block compression codec (`Raw`, `Lz4Fast`, or `MzstdFrame`).
  #[inline]
  pub fn with_compression(mut self, compression: CodecKind) -> Self {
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

  /// Sets an MVCC prefix splitter. Pushing a key rejects a noncanonical split offset.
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

  /// Returns an O(1), never-underestimating upper bound on total finished SST bytes
  /// after appending one entry of `(key_len, kind, val_len)` and calling [`Self::finish`].
  #[inline]
  pub fn projected_sst_bytes(&self, key_len: usize, kind: EntryKind, val_len: usize) -> u64 {
    self.inner.projected_sst_bytes(key_len, kind, val_len)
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

#[inline]
const fn max_separator_len(domain: FilterKeyDomain, prev_last_len: usize) -> usize {
  if matches!(domain, FilterKeyDomain::UserKeyPrefix) && prev_last_len < 13 {
    13
  } else {
    prev_last_len
  }
}
