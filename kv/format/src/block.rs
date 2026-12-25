//! Prefix-compressed SST data block backed by `prefix_block` with explicit compression framing.

use prefix_block::{
  Block, BlockBuilder as PrefixBuilder, Cursor as PrefixCursor, DEFAULT_RESTART_INTERVAL,
};

use crate::{
  codec::{
    CompressionKind, checked_u32, crc32c, decode_payload, encode_payload, read_u16_le, read_u32_le,
  },
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Minimum recommended data block size (4 KiB).
pub const MIN_BLOCK_SIZE: usize = 4 * 1024;
/// Default data block size (16 KiB) avoiding 4 MiB chunk read amplification.
pub const DEFAULT_BLOCK_SIZE: usize = 16 * 1024;
/// Maximum recommended data block size (64 KiB).
pub const MAX_BLOCK_SIZE: usize = 64 * 1024;
/// Fixed block frame header length (`ver: u16 + codec: u8 + reserved: u8 + raw_len: u32`).
pub const BLOCK_HEADER_LEN: usize = 8;
/// Default ceiling on decoded uncompressed data block size (16 MiB).
pub const DEFAULT_MAX_BLOCK_RAW_LEN: usize = 16 * 1024 * 1024;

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

/// Builds a CRC32C-protected SST data block backed by [`prefix_block::BlockBuilder`].
#[derive(Debug)]
pub struct BlockBuilder {
  inner: PrefixBuilder,
  val_scratch: Vec<u8>,
}

impl Default for BlockBuilder {
  fn default() -> Self {
    Self::new()
  }
}

impl BlockBuilder {
  /// Creates an empty block builder using `prefix_block::DEFAULT_RESTART_INTERVAL` (16 keys).
  pub fn new() -> Self {
    Self {
      inner: PrefixBuilder::with_restart_interval(DEFAULT_RESTART_INTERVAL),
      val_scratch: Vec::new(),
    }
  }

  /// Appends one strictly sorted entry `(key, kind, val)` to the block.
  pub fn push(&mut self, key: &[u8], kind: EntryKind, val: &[u8]) -> FormatResult<()> {
    let val_bytes = if kind == EntryKind::Delete {
      &[][..]
    } else {
      val
    };
    self.val_scratch.clear();
    self.val_scratch.reserve(1 + val_bytes.len());
    self.val_scratch.push(kind as u8);
    self.val_scratch.extend_from_slice(val_bytes);
    self
      .inner
      .push(key, &self.val_scratch)
      .map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?;
    Ok(())
  }

  /// Exact uncompressed encoded byte size including restart index, prefix footer, block header, and CRC32C trailer.
  #[inline]
  pub fn estimated_size(&self) -> usize {
    self.inner.estimated_size() + BLOCK_HEADER_LEN + 4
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

  /// Finalizes the block using `CompressionKind::Raw` framing.
  pub fn finish(self) -> FormatResult<Vec<u8>> {
    self.finish_with(CompressionKind::Raw)
  }

  /// Finalizes the block with explicit adaptive compression and outer CRC32C over stored bytes.
  pub fn finish_with(self, codec: CompressionKind) -> FormatResult<Vec<u8>> {
    let raw = self.inner.finish();
    let raw_len = checked_u32(raw.len())?;
    let (actual_codec, payload) = encode_payload(codec, &raw)?;
    let _ = checked_u32(payload.len())?;
    let mut out = Vec::with_capacity(BLOCK_HEADER_LEN + payload.len() + 4);
    out.extend_from_slice(&FORMAT_VER.to_le_bytes());
    out.push(actual_codec as u8);
    out.push(0);
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(&payload);
    let sum = crc32c(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(out)
  }
}

/// Value payload decoded for a single entry lookup.
pub type BlockLookup = (EntryKind, Vec<u8>);

/// Verified immutable SST data block supporting binary search without re-validation.
#[derive(Debug, Clone)]
pub struct DataBlock {
  block: Block,
  codec: CompressionKind,
}

fn verify_block_header(raw: &[u8]) -> FormatResult<(CompressionKind, usize, usize)> {
  if raw.len() < BLOCK_HEADER_LEN + 4 {
    return Err(FormatErr::Truncated);
  }
  let crc_off = raw.len() - 4;
  let expected = read_u32_le(raw, crc_off)?;
  let actual = crc32c(&raw[..crc_off]);
  if expected != actual {
    return Err(FormatErr::CorruptCrc { expected, actual });
  }
  let ver = read_u16_le(raw, 0)?;
  if ver != FORMAT_VER {
    return Err(FormatErr::UnsupportedVer(ver));
  }
  if raw[3] != 0 {
    return Err(FormatErr::InvalidBlock(Box::from(
      "block header reserved byte must be zero",
    )));
  }
  let codec = CompressionKind::from_tag(raw[2])?;
  let raw_len = read_u32_le(raw, 4)? as usize;
  Ok((codec, raw_len, crc_off))
}

/// Verifies CRC32C and header invariants and returns the stored [`CompressionKind`].
pub fn peek_block_codec(raw: &[u8]) -> FormatResult<CompressionKind> {
  let (codec, ..) = verify_block_header(raw)?;
  Ok(codec)
}

impl DataBlock {
  /// Validates trailing CRC32C, decompresses up to [`DEFAULT_MAX_BLOCK_RAW_LEN`], and checks
  /// `prefix_block` structural invariants once.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    Self::decode_with_limit(raw, DEFAULT_MAX_BLOCK_RAW_LEN)
  }

  /// Validates trailing CRC32C over on-disk bytes first, then decodes with `max_raw_len` ceiling.
  pub fn decode_with_limit(raw: &[u8], max_raw_len: usize) -> FormatResult<Self> {
    let (codec, raw_len, crc_off) = verify_block_header(raw)?;
    let decoded = decode_payload(codec, &raw[BLOCK_HEADER_LEN..crc_off], raw_len, max_raw_len)?;
    let block = Block::from_bytes(decoded.into())
      .map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?;
    Ok(Self { block, codec })
  }

  /// Returns the on-disk compression tag used for this block.
  #[inline]
  pub const fn codec(&self) -> CompressionKind {
    self.codec
  }

  /// Binary-searches restart points and scans at most one group to find `target`.
  pub fn get(&self, target: &[u8]) -> FormatResult<Option<BlockLookup>> {
    let Some(val) = self.block.get(target) else {
      return Ok(None);
    };
    decode_val(val).map(Some)
  }

  /// Returns a borrowed zero-allocation cursor starting at the first entry.
  #[inline]
  pub fn cursor(&self) -> DataBlockCursor<'_> {
    DataBlockCursor {
      inner: self.block.iter(),
    }
  }

  /// Returns a borrowed zero-allocation cursor positioned at the first key `>= target`.
  #[inline]
  pub fn seek(&self, target: &[u8]) -> DataBlockCursor<'_> {
    DataBlockCursor {
      inner: self.block.seek(target),
    }
  }

  /// Initializes `state` at entry `0` for `O(1)` sequential scanning via [`Self::next_from`].
  pub fn start_scan(&self, state: &mut DataBlockScanState) -> FormatResult<()> {
    let raw = self.block.as_bytes();
    if raw.len() < PBLK_FOOTER_LEN {
      return Err(FormatErr::Truncated);
    }
    let body_end = raw.len() - PBLK_FOOTER_LEN;
    let data_end = read_u32_le(raw, body_end + PBLK_DATA_LEN_OFF)? as usize;
    if data_end > body_end {
      return Err(FormatErr::InvalidBlock(Box::from(
        "prefix block data length exceeds body",
      )));
    }
    state.entry_idx = 0;
    state.entry_cnt = self.block.len();
    state.next_off = 0;
    state.data_end = data_end;
    state.key_buf.clear();
    Ok(())
  }

  /// Advances `state` by one entry in amortized `O(1)` without re-seeking restart points.
  pub fn next_from<'a>(
    &'a self,
    state: &'a mut DataBlockScanState,
  ) -> FormatResult<Option<BlockEntryRef<'a>>> {
    if state.entry_idx >= state.entry_cnt {
      return Ok(None);
    }
    let data = self
      .block
      .as_bytes()
      .get(..state.data_end)
      .ok_or(FormatErr::Truncated)?;
    let (shared_len, c1) = decode_varint_u32(data, state.next_off)?;
    let (suffix_len, c2) = decode_varint_u32(data, state.next_off + c1)?;
    let (val_len, c3) = decode_varint_u32(data, state.next_off + c1 + c2)?;
    let header_len = c1
      .checked_add(c2)
      .and_then(|n| n.checked_add(c3))
      .ok_or(FormatErr::Truncated)?;
    let payload_start = state
      .next_off
      .checked_add(header_len)
      .ok_or(FormatErr::Truncated)?;
    let val_start = payload_start
      .checked_add(suffix_len)
      .ok_or(FormatErr::Truncated)?;
    let next_off = val_start.checked_add(val_len).ok_or(FormatErr::Truncated)?;
    if next_off > data.len() || shared_len > state.key_buf.len() {
      return Err(FormatErr::InvalidBlock(Box::from(
        "corrupt prefix entry span",
      )));
    }
    if state.entry_idx == 0 && shared_len != 0 {
      return Err(FormatErr::InvalidBlock(Box::from(
        "first prefix entry must have zero shared prefix",
      )));
    }
    state.key_buf.truncate(shared_len);
    state
      .key_buf
      .extend_from_slice(&data[payload_start..val_start]);
    state.next_off = next_off;
    state.entry_idx += 1;
    state.decode_steps = state.decode_steps.saturating_add(1);
    let (kind, val) = decode_val_ref(&data[val_start..next_off])?;
    Ok(Some((state.key_buf.as_slice(), kind, val)))
  }

  /// Decodes all sorted entries contained in this block.
  pub fn entry_li(&self) -> FormatResult<Vec<BlockEntry>> {
    let mut out = Vec::with_capacity(self.block.len());
    let mut cursor = self.cursor();
    while cursor.valid() {
      let (key, kind, val) = cursor.entry()?;
      out.push(BlockEntry {
        key: key.to_vec(),
        kind,
        val: val.to_vec(),
      });
      if !cursor.advance() {
        break;
      }
    }
    Ok(out)
  }
}

/// Borrowed `(key, kind, val)` triple yielded by [`DataBlockCursor`].
pub type BlockEntryRef<'a> = (&'a [u8], EntryKind, &'a [u8]);

/// Borrowed cursor over entries inside a decoded [`DataBlock`] without heap cloning the whole block.
pub struct DataBlockCursor<'a> {
  inner: PrefixCursor<'a>,
}

impl<'a> DataBlockCursor<'a> {
  /// Returns `true` while positioned at a valid entry.
  #[inline]
  pub fn valid(&self) -> bool {
    self.inner.valid()
  }

  /// Advances to the next entry inside the block.
  #[inline]
  pub fn advance(&mut self) -> bool {
    self.inner.advance()
  }

  /// Returns borrowed `(key, kind, val)` at the current cursor position.
  #[inline]
  pub fn entry(&self) -> FormatResult<BlockEntryRef<'_>> {
    let key = self
      .inner
      .key()
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("missing block key")))?;
    let raw_val = self
      .inner
      .val()
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("missing block value")))?;
    let (kind, val) = decode_val_ref(raw_val)?;
    Ok((key, kind, val))
  }
}

fn decode_val_ref(raw: &[u8]) -> FormatResult<(EntryKind, &[u8])> {
  let (&tag, payload) = raw
    .split_first()
    .ok_or_else(|| FormatErr::InvalidBlock(Box::from("empty entry value")))?;
  let kind = EntryKind::from_byte(tag)?;
  let val = if kind == EntryKind::Delete {
    &[][..]
  } else {
    payload
  };
  Ok((kind, val))
}

const PBLK_FOOTER_LEN: usize = 24;
const PBLK_DATA_LEN_OFF: usize = 12;

/// Separable sequential scan state for [`DataBlock::next_from`].
///
/// Holds no lifetime reference into [`DataBlock`], allowing streaming readers
/// to keep the block and its scan cursor side by side and advance in amortized
/// `O(1)` per entry without re-seeking on every step.
#[derive(Debug, Clone, Default)]
pub struct DataBlockScanState {
  entry_idx: usize,
  entry_cnt: usize,
  next_off: usize,
  data_end: usize,
  key_buf: Vec<u8>,
  decode_steps: u64,
}

impl DataBlockScanState {
  /// Returns total entries decoded across calls to [`DataBlock::next_from`].
  #[inline]
  pub const fn decode_steps(&self) -> u64 {
    self.decode_steps
  }
}

fn decode_varint_u32(buf: &[u8], offset: usize) -> FormatResult<(usize, usize)> {
  let rem = buf.get(offset..).ok_or(FormatErr::Truncated)?;
  let mut result = 0_u32;
  let mut shift = 0_u32;
  for (idx, &byte) in rem.iter().enumerate() {
    if idx == 4 {
      if byte == 0 || byte >= 0x10 {
        return Err(FormatErr::InvalidBlock(Box::from("corrupt entry varint")));
      }
      result |= u32::from(byte) << 28;
      return Ok((result as usize, 5));
    }
    let low = u32::from(byte & 0x7f);
    if byte < 0x80 {
      if shift > 0 && byte == 0 {
        return Err(FormatErr::InvalidBlock(Box::from(
          "non-canonical entry varint",
        )));
      }
      result |= low << shift;
      return Ok((result as usize, idx + 1));
    }
    result |= low << shift;
    shift += 7;
  }
  Err(FormatErr::Truncated)
}

fn decode_val(raw: &[u8]) -> FormatResult<BlockLookup> {
  let (kind, val) = decode_val_ref(raw)?;
  Ok((kind, val.to_vec()))
}
