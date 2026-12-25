//! Streaming SST builder, incremental filter/index assembly, and fixed 48-byte footer.

use core::mem;

use ihash::hash64;

use crate::{
  block::{BlockBuilder, DEFAULT_BLOCK_SIZE, EntryKind, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE},
  codec::{CompressionKind, checked_u32, crc32c, read_u16_le, read_u32_le, read_u64_le},
  error::{FormatErr, FormatResult},
  filter::{FilterPolicy, SstFilterBuilder},
  index::{BlockHandle, IndexEntry, SstIndex},
};

/// Explicit SST file magic bytes (`ASST`).
pub const SST_MAGIC: [u8; 4] = *b"ASST";
/// Current SST, WAL, block, filter, index, and Manifest format version.
pub const FORMAT_VER: u16 = 2;
/// Exact fixed byte length of [`SstFooter`].
pub const FOOTER_LEN: usize = 48;

/// Fixed 48-byte SST trailer enabling single-range-read discovery of filter and index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SstFooter {
  /// Format version tag.
  pub ver: u16,
  /// Reserved feature bit flags.
  pub flags: u16,
  /// Byte offset of the uncompressed `AFLT` filter block.
  pub filter_off: u64,
  /// Byte length of the filter block.
  pub filter_len: u32,
  /// Byte offset of the flat `AIDX` index block.
  pub index_off: u64,
  /// Byte length of the index block.
  pub index_len: u32,
  /// Total entries across all data blocks.
  pub entry_cnt: u64,
}

impl SstFooter {
  /// Serializes into an exact 48-byte array protected by CRC32C.
  pub fn encode(&self) -> [u8; FOOTER_LEN] {
    let mut out = [0_u8; FOOTER_LEN];
    out[0..4].copy_from_slice(&SST_MAGIC);
    out[4..6].copy_from_slice(&self.ver.to_le_bytes());
    out[6..8].copy_from_slice(&self.flags.to_le_bytes());
    out[8..16].copy_from_slice(&self.filter_off.to_le_bytes());
    out[16..20].copy_from_slice(&self.filter_len.to_le_bytes());
    out[20..28].copy_from_slice(&self.index_off.to_le_bytes());
    out[28..32].copy_from_slice(&self.index_len.to_le_bytes());
    out[32..40].copy_from_slice(&self.entry_cnt.to_le_bytes());
    // bytes 40..44 reserved (zero).
    let sum = crc32c(&out[..44]);
    out[44..48].copy_from_slice(&sum.to_le_bytes());
    out
  }

  /// Validates length, magic, version, and CRC32C and decodes the footer.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    if raw.len() != FOOTER_LEN {
      return Err(FormatErr::Truncated);
    }
    if raw[0..4] != SST_MAGIC {
      return Err(FormatErr::BadMagic);
    }
    let ver = read_u16_le(raw, 4)?;
    if ver != FORMAT_VER {
      return Err(FormatErr::UnsupportedVer(ver));
    }
    let expected = read_u32_le(raw, 44)?;
    let actual = crc32c(&raw[..44]);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    Ok(Self {
      ver,
      flags: read_u16_le(raw, 6)?,
      filter_off: read_u64_le(raw, 8)?,
      filter_len: read_u32_le(raw, 16)?,
      index_off: read_u64_le(raw, 20)?,
      index_len: read_u32_le(raw, 28)?,
      entry_cnt: read_u64_le(raw, 32)?,
    })
  }
}

/// Completed SST tail emitted by [`SstStreamBuilder::finish`].
#[derive(Debug, Clone)]
pub struct SstTail {
  /// Final flushed data block (if any entries remained buffered).
  pub last_block: Option<Vec<u8>>,
  /// Encoded uncompressed `AFLT` filter frame.
  pub filter_bytes: Vec<u8>,
  /// Encoded flat `eliasfano` `AIDX` index frame.
  pub index_bytes: Vec<u8>,
  /// Encoded fixed 48-byte footer.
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
  compression: CompressionKind,
  filter_builder: SstFilterBuilder,
  written_off: u64,
  cur_block: BlockBuilder,
  cur_first: Vec<u8>,
  cur_last: Vec<u8>,
  index: SstIndex,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
  entry_cnt: u64,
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
      compression: CompressionKind::Lz4Frame,
      filter_builder: SstFilterBuilder::new_default(),
      written_off: 0,
      cur_block: BlockBuilder::new(),
      cur_first: Vec::new(),
      cur_last: Vec::new(),
      index: SstIndex::default(),
      min_key: Vec::new(),
      max_key: Vec::new(),
      entry_cnt: 0,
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

    // Hash each key once and feed the incremental chunked filter builder.
    let h = hash64(key);
    self.filter_builder.push(key, h)?;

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
    self.index.entry_li.push(IndexEntry {
      first_key: mem::take(&mut self.cur_first),
      last_key: mem::take(&mut self.cur_last),
      handle,
    });
    Ok(Some(finished))
  }

  /// Finalizes the trailing data block, uncompressed filter, flat index, and 48-byte footer.
  pub fn finish(mut self) -> FormatResult<SstTail> {
    if self.entry_cnt == 0 {
      return Err(FormatErr::InvalidBlock(Box::from("cannot build empty SST")));
    }
    let last_block = self.flush_block()?;
    let filter_bytes = self.filter_builder.finish()?.try_encode()?;
    let filter_off = self.written_off;
    let filter_len = checked_u32(filter_bytes.len())?;
    let index_off = filter_off
      .checked_add(filter_bytes.len() as u64)
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("sst byte length overflow")))?;

    let index_bytes = self.index.encode_checked()?;
    let index_len = checked_u32(index_bytes.len())?;

    let footer = SstFooter {
      ver: FORMAT_VER,
      flags: 0,
      filter_off,
      filter_len,
      index_off,
      index_len,
      entry_cnt: self.entry_cnt,
    };
    let footer_bytes = footer.encode();

    Ok(SstTail {
      last_block,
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

  /// Finalizes data blocks, uncompressed filter, flat `eliasfano` index, and 48-byte footer.
  pub fn finish(mut self) -> FormatResult<BuiltSst> {
    let tail = self.inner.finish()?;
    if let Some(block) = tail.last_block {
      self.buf.extend_from_slice(&block);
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
