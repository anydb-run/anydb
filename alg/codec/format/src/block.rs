//! Prefix-compressed SST data block backed by `prefix_block` with explicit compression framing.

use core::{cmp::Ordering, mem};
use std::borrow::Cow;

use eliasfano::estimate_bytes;
use icode::varint::varint_len;
use prefix_block::{
  Block, BlockBuilder as PrefixBuilder, Cursor as PrefixCursor, DEFAULT_RESTART_INTERVAL,
  ScanState as PrefixScanState,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32},
};

use crate::{
  codec::{
    CodecKind, FormatCodec, block_codec_from_tag, checked_u32, crc32c, decode_payload,
    encode_payload,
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
/// Fixed block frame header length (`ver: u16 + codec: u8 + raw_len: u32`).
pub const BLOCK_HEADER_LEN: usize = 7;
/// Fixed `prefix_block` footer length matching `prefix_block::FOOTER_LEN`.
const PREFIX_BLOCK_FOOTER_LEN: usize = 24;
/// Default ceiling on decoded uncompressed data block size (16 MiB).
pub const DEFAULT_MAX_BLOCK_RAW_LEN: usize = 16 * 1024 * 1024;

/// Returns the canonical LEB128 varint byte length of `val`.
///
/// Delegates to `byte_varint` so the u32 length formula stays single-sourced
/// across block bounds, `prefix_block` and `icode` without duplicating the
/// loop here.
#[inline]
const fn varint_len_u32(val: u32) -> usize {
  byte_varint::varint_len_u32(val)
}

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
  last_restart_off: usize,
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
      last_restart_off: 0,
    }
  }

  /// Maximum `Put` value length for a 1-byte key that still fits one SST data block.
  pub const MAX_SINGLE_ENTRY_VAL_LEN: usize = DEFAULT_MAX_BLOCK_RAW_LEN - 80;

  /// Recovers the accumulated entry-data byte length from `prefix_block` estimates.
  fn prefix_data_len(&self) -> usize {
    let est = self.inner.estimated_size();
    let restart_cnt = self.inner.len().div_ceil(DEFAULT_RESTART_INTERVAL as usize);
    let u16_candidate = est.saturating_sub(PREFIX_BLOCK_FOOTER_LEN + restart_cnt * 2);
    if u16_candidate <= u16::MAX as usize {
      u16_candidate
    } else {
      est.saturating_sub(PREFIX_BLOCK_FOOTER_LEN + restart_cnt * 4)
    }
  }

  /// Exact serialized `prefix_block` raw byte length including restarts and footer.
  pub fn raw_len(&self) -> usize {
    let data_len = self.prefix_data_len();
    let restart_cnt = self.inner.len().div_ceil(DEFAULT_RESTART_INTERVAL as usize);
    let restart_bytes = if data_len <= u16::MAX as usize {
      restart_cnt * 2
    } else {
      estimate_bytes(restart_cnt, self.last_restart_off as u64)
    };
    data_len + restart_bytes + PREFIX_BLOCK_FOOTER_LEN
  }

  /// Worst-case encoded entry-data bytes for one appended entry without cloning payloads.
  pub fn worst_case_entry_data_len(
    key_len: usize,
    kind: EntryKind,
    val_len: usize,
  ) -> Option<usize> {
    let key_u32 = u32::try_from(key_len).ok()?;
    let block_val_len = match kind {
      EntryKind::Delete => 1,
      EntryKind::Put => 1usize.checked_add(val_len)?,
    };
    let val_u32 = u32::try_from(block_val_len).ok()?;
    varint_len_u32(0)
      .checked_add(varint_len_u32(key_u32))?
      .checked_add(varint_len_u32(val_u32))?
      .checked_add(key_len)?
      .checked_add(block_val_len)
  }

  /// Worst-case serialized raw block length for a single entry as the only entry.
  pub fn single_entry_worst_case_raw_len(
    key_len: usize,
    kind: EntryKind,
    val_len: usize,
  ) -> Option<usize> {
    let data_len = Self::worst_case_entry_data_len(key_len, kind, val_len)?;
    let restart_bytes = if data_len <= u16::MAX as usize {
      2
    } else {
      estimate_bytes(1, 0)
    };
    data_len
      .checked_add(restart_bytes)?
      .checked_add(PREFIX_BLOCK_FOOTER_LEN)
  }

  /// Rejects a single entry whose worst-case raw block would exceed the block limit.
  pub fn validate_single_entry(
    key_len: usize,
    kind: EntryKind,
    val_len: usize,
  ) -> FormatResult<()> {
    let Some(len) = Self::single_entry_worst_case_raw_len(key_len, kind, val_len) else {
      return Err(FormatErr::PayloadTooLarge {
        len: usize::MAX,
        limit: DEFAULT_MAX_BLOCK_RAW_LEN,
      });
    };
    if len > DEFAULT_MAX_BLOCK_RAW_LEN {
      return Err(FormatErr::PayloadTooLarge {
        len,
        limit: DEFAULT_MAX_BLOCK_RAW_LEN,
      });
    }
    Ok(())
  }

  /// Worst-case raw block length after appending one entry to the current block.
  pub fn projected_raw_len(
    &self,
    key_len: usize,
    kind: EntryKind,
    val_len: usize,
  ) -> Option<usize> {
    let added = Self::worst_case_entry_data_len(key_len, kind, val_len)?;
    let data_len = self.prefix_data_len();
    let new_data_len = data_len.checked_add(added)?;
    let entry_n = self.inner.len();
    let new_restart_cnt = entry_n
      .checked_add(1)?
      .div_ceil(DEFAULT_RESTART_INTERVAL as usize);
    let u16_restarts = new_restart_cnt.checked_mul(2)?;
    let restart_bytes = if new_data_len <= u16::MAX as usize {
      u16_restarts
    } else {
      let is_restart = entry_n.is_multiple_of(DEFAULT_RESTART_INTERVAL as usize);
      let max_off = if is_restart {
        data_len
      } else {
        self.last_restart_off
      };
      let ef_restarts = estimate_bytes(new_restart_cnt, max_off as u64);
      if data_len <= u16::MAX as usize {
        // Prefix sharing can still keep actual entry data within `u16::MAX`.
        ef_restarts.max(u16_restarts)
      } else {
        ef_restarts
      }
    };
    new_data_len
      .checked_add(restart_bytes)?
      .checked_add(PREFIX_BLOCK_FOOTER_LEN)
  }

  /// Worst-case encoded SST data block bytes (including `BlockHeader` and CRC32C)
  /// for a single-entry block, using saturating `u64` arithmetic.
  pub fn single_entry_worst_case_block_bytes(
    key_len: usize,
    kind: EntryKind,
    val_len: usize,
  ) -> u64 {
    let key_u64 = key_len as u64;
    let block_val_len = match kind {
      EntryKind::Delete => 1_u64,
      EntryKind::Put => 1_u64.saturating_add(val_len as u64),
    };
    let data_len = 1_u64
      .saturating_add(varint_len(key_u64) as u64)
      .saturating_add(varint_len(block_val_len) as u64)
      .saturating_add(key_u64)
      .saturating_add(block_val_len);
    let restart_bytes = if data_len <= u64::from(u16::MAX) {
      2_u64
    } else {
      estimate_bytes(1, 0) as u64
    };
    data_len
      .saturating_add(restart_bytes)
      .saturating_add(PREFIX_BLOCK_FOOTER_LEN as u64)
      .saturating_add(BLOCK_HEADER_LEN as u64 + 4)
  }

  /// Worst-case uncompressed encoded block bytes (including `BlockHeader` and CRC32C)
  /// after appending one entry to the current block.
  pub fn projected_encoded_bytes(&self, key_len: usize, kind: EntryKind, val_len: usize) -> u64 {
    if self.is_empty() {
      return Self::single_entry_worst_case_block_bytes(key_len, kind, val_len);
    }
    match self.projected_raw_len(key_len, kind, val_len) {
      Some(raw_len) => (raw_len as u64).saturating_add(BLOCK_HEADER_LEN as u64 + 4),
      None => (self.estimated_size() as u64).saturating_add(
        Self::single_entry_worst_case_block_bytes(key_len, kind, val_len),
      ),
    }
  }

  /// Returns `true` when appending the entry would exceed the raw block limit.
  pub fn would_exceed_max_raw_len(&self, key_len: usize, kind: EntryKind, val_len: usize) -> bool {
    match self.projected_raw_len(key_len, kind, val_len) {
      Some(len) => len > DEFAULT_MAX_BLOCK_RAW_LEN,
      None => true,
    }
  }

  /// Appends one strictly sorted entry `(key, kind, val)` to the block.
  pub fn push(&mut self, key: &[u8], kind: EntryKind, val: &[u8]) -> FormatResult<()> {
    self.push_with_cmp(key, kind, val, Ord::cmp)
  }

  /// Appends one entry strictly ordered according to `cmp` to the block.
  pub fn push_with_cmp<F>(
    &mut self,
    key: &[u8],
    kind: EntryKind,
    val: &[u8],
    cmp: F,
  ) -> FormatResult<()>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    let entry_n = self.inner.len();
    let cur_data_len = self.prefix_data_len();
    match self.projected_raw_len(key.len(), kind, val.len()) {
      Some(len) if len <= DEFAULT_MAX_BLOCK_RAW_LEN => {}
      Some(len) => {
        return Err(FormatErr::PayloadTooLarge {
          len,
          limit: DEFAULT_MAX_BLOCK_RAW_LEN,
        });
      }
      None => {
        return Err(FormatErr::PayloadTooLarge {
          len: usize::MAX,
          limit: DEFAULT_MAX_BLOCK_RAW_LEN,
        });
      }
    }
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
      .push_with_cmp(key, &self.val_scratch, cmp)
      .map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?;
    if entry_n.is_multiple_of(DEFAULT_RESTART_INTERVAL as usize) {
      self.last_restart_off = cur_data_len;
    }
    Ok(())
  }

  /// Exact uncompressed encoded byte size including restart index, prefix footer, block header, and CRC32C trailer.
  #[inline]
  pub fn estimated_size(&self) -> usize {
    self.raw_len() + BLOCK_HEADER_LEN + 4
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

  /// Finalizes the block using `CodecKind::Raw` framing.
  pub fn finish(self) -> FormatResult<Vec<u8>> {
    self.finish_with(CodecKind::Raw)
  }

  /// Finalizes the block with explicit adaptive compression and outer CRC32C over stored bytes.
  pub fn finish_with(self, codec: CodecKind) -> FormatResult<Vec<u8>> {
    finish_raw(self.inner, codec, None)
  }

  /// Finalizes the block reusing a caller-owned [`FormatCodec`] without temporary payload copies.
  pub fn finish_with_codec(self, codec: CodecKind, ctx: &mut FormatCodec) -> FormatResult<Vec<u8>> {
    finish_raw(self.inner, codec, Some(ctx))
  }
}

fn finish_raw(
  inner: PrefixBuilder,
  codec: CodecKind,
  ctx: Option<&mut FormatCodec>,
) -> FormatResult<Vec<u8>> {
  let raw = inner
    .finish()
    .map_err(|e| FormatErr::InvalidBlock(e.to_string().into()))?;
  if raw.len() > DEFAULT_MAX_BLOCK_RAW_LEN {
    return Err(FormatErr::PayloadTooLarge {
      len: raw.len(),
      limit: DEFAULT_MAX_BLOCK_RAW_LEN,
    });
  }
  let raw_len = checked_u32(raw.len())?;
  match ctx {
    Some(ctx) => {
      let (actual_codec, payload) = ctx.encode_payload_ref(codec, &raw)?;
      finish_block_bytes(actual_codec, raw_len, payload)
    }
    None => {
      let (actual_codec, payload) = encode_payload(codec, &raw)?;
      finish_block_bytes(actual_codec, raw_len, payload.as_ref())
    }
  }
}

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct BlockHeader {
  ver: U16,
  codec: u8,
  raw_len: U32,
}

const _: () = assert!(mem::size_of::<BlockHeader>() == BLOCK_HEADER_LEN);

fn finish_block_bytes(
  actual_codec: CodecKind,
  raw_len: u32,
  payload: &[u8],
) -> FormatResult<Vec<u8>> {
  let _ = checked_u32(payload.len())?;
  let hdr = BlockHeader {
    ver: U16::new(FORMAT_VER),
    codec: actual_codec.tag(),
    raw_len: U32::new(raw_len),
  };
  let mut out = Vec::with_capacity(BLOCK_HEADER_LEN + payload.len() + 4);
  out.extend_from_slice(hdr.as_bytes());
  out.extend_from_slice(payload);
  let sum = crc32c(&out);
  out.extend_from_slice(&sum.to_le_bytes());
  Ok(out)
}

/// Value payload decoded for a single entry lookup.
pub type BlockLookup = (EntryKind, Vec<u8>);

/// Verified immutable SST data block supporting binary search without re-validation.
#[derive(Debug, Clone)]
pub struct DataBlock {
  block: Block,
  codec: CodecKind,
}

/// Parses the fixed block header and returns `(codec, raw_len, crc_off)` without checking CRC32C.
fn parse_block_header(raw: &[u8]) -> FormatResult<(CodecKind, usize, usize)> {
  if raw.len() < BLOCK_HEADER_LEN + 4 {
    return Err(FormatErr::Truncated);
  }
  let crc_off = raw.len() - 4;
  let (body, _) = raw.split_last_chunk::<4>().ok_or(FormatErr::Truncated)?;
  let Ok((hdr, _)) = BlockHeader::ref_from_prefix(body) else {
    return Err(FormatErr::Truncated);
  };
  let ver = hdr.ver.get();
  if ver != FORMAT_VER {
    return Err(FormatErr::UnsupportedVer(ver));
  }
  let codec = block_codec_from_tag(hdr.codec)?;
  let raw_len = hdr.raw_len.get() as usize;
  Ok((codec, raw_len, crc_off))
}

fn verify_block_header(raw: &[u8]) -> FormatResult<(CodecKind, usize, usize)> {
  if raw.len() < BLOCK_HEADER_LEN + 4 {
    return Err(FormatErr::Truncated);
  }
  let (body, crc_b) = raw.split_last_chunk::<4>().ok_or(FormatErr::Truncated)?;
  let expected = u32::from_le_bytes(*crc_b);
  let actual = crc32c(body);
  if expected != actual {
    return Err(FormatErr::CorruptCrc { expected, actual });
  }
  parse_block_header(raw)
}

/// Verifies CRC32C and header invariants and returns the stored [`CodecKind`].
pub fn peek_block_codec(raw: &[u8]) -> FormatResult<CodecKind> {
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
    Self::decode_verified_parts(raw, codec, raw_len, crc_off, max_raw_len)
  }

  /// Decodes a block whose CRC32C was already validated at cache admission.
  ///
  /// Mirrors [`SstFilterRef::from_verified`](crate::SstFilterRef::from_verified) and
  /// [`SstIndexRef::from_verified`](crate::SstIndexRef::from_verified) by skipping the CRC32C
  /// recomputation while keeping header, version, codec tag, and decompression limits enforced.
  pub fn from_verified(raw: &[u8]) -> FormatResult<Self> {
    Self::from_verified_with_limit(raw, DEFAULT_MAX_BLOCK_RAW_LEN)
  }

  /// Decodes an already-verified block enforcing the `max_raw_len` decompression ceiling.
  pub fn from_verified_with_limit(raw: &[u8], max_raw_len: usize) -> FormatResult<Self> {
    let (codec, raw_len, crc_off) = parse_block_header(raw)?;
    Self::decode_verified_parts(raw, codec, raw_len, crc_off, max_raw_len)
  }

  fn decode_verified_parts(
    raw: &[u8],
    codec: CodecKind,
    raw_len: usize,
    crc_off: usize,
    max_raw_len: usize,
  ) -> FormatResult<Self> {
    let decoded = decode_payload(codec, &raw[BLOCK_HEADER_LEN..crc_off], raw_len, max_raw_len)?;
    let boxed = match decoded {
      Cow::Borrowed(slice) => Box::from(slice),
      Cow::Owned(vec) => vec.into_boxed_slice(),
    };
    let block =
      Block::from_bytes(boxed).map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?;
    Ok(Self { block, codec })
  }

  /// Returns the on-disk compression tag used for this block.
  #[inline]
  pub const fn codec(&self) -> CodecKind {
    self.codec
  }

  /// Binary-searches restart points and scans at most one group to find `target`.
  pub fn get(&self, target: &[u8]) -> FormatResult<Option<BlockLookup>> {
    self.get_with_cmp(target, Ord::cmp)
  }

  /// Binary-searches restart points and scans one group under custom key order `cmp`.
  pub fn get_with_cmp<F>(&self, target: &[u8], cmp: F) -> FormatResult<Option<BlockLookup>>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    let Some(val) = self.block.get_with_cmp(target, cmp) else {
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

  /// Returns a borrowed zero-allocation cursor positioned at the first key `>= target` under `cmp`.
  #[inline]
  pub fn seek_with_cmp<F>(&self, target: &[u8], cmp: F) -> DataBlockCursor<'_>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    DataBlockCursor {
      inner: self.block.seek_with_cmp(target, cmp),
    }
  }

  /// Initializes `state` at entry `0` for `O(1)` sequential scanning via [`Self::next_from`].
  pub fn start_scan(&self, state: &mut DataBlockScanState) -> FormatResult<()> {
    self.block.start_scan(&mut state.inner);
    Ok(())
  }

  /// Advances `state` by one entry in amortized `O(1)` without re-seeking restart points.
  pub fn next_from<'a>(
    &'a self,
    state: &'a mut DataBlockScanState,
  ) -> FormatResult<Option<BlockEntryRef<'a>>> {
    let Some((key, raw_val)) = self
      .block
      .next_from(&mut state.inner)
      .map_err(|e| FormatErr::InvalidBlock(format!("{e}").into()))?
    else {
      return Ok(None);
    };
    state.decode_steps = state.decode_steps.saturating_add(1);
    let (kind, val) = decode_val_ref(raw_val)?;
    Ok(Some((key, kind, val)))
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

/// Separable sequential scan state for [`DataBlock::next_from`].
///
/// Holds no lifetime reference into [`DataBlock`], allowing streaming readers
/// to keep the block and its scan cursor side by side and advance in amortized
/// `O(1)` per entry without re-seeking on every step.
#[derive(Debug, Clone, Default)]
pub struct DataBlockScanState {
  inner: PrefixScanState,
  decode_steps: u64,
}

impl DataBlockScanState {
  /// Returns total entries decoded across calls to [`DataBlock::next_from`].
  #[inline]
  pub const fn decode_steps(&self) -> u64 {
    self.decode_steps
  }
}

fn decode_val(raw: &[u8]) -> FormatResult<BlockLookup> {
  let (kind, val) = decode_val_ref(raw)?;
  Ok((kind, val.to_vec()))
}
