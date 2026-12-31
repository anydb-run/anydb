//! Per-column short-text block coding backed by FSST static symbol tables.

use fsst_str::{Compressor, Decompressor};

use crate::{error::CodecError, policy::CodecPolicy};

const TEXT_BLOCK_VERSION: u8 = 1;
const MODE_RAW: u8 = 0;
const MODE_FSST: u8 = 1;
const HEADER_AFTER_MAGIC_LEN: usize = 14;
const MAX_SYMBOL_TABLE_BYTES: usize = 6 + 255 + 255 * 8;

/// Column value domain used to select a cold per-column block codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
  /// Short repeated text values such as URLs, paths, and tenant keys.
  Text,
  /// Fixed-width numeric, temporal, binary, or document columns.
  Other,
}

/// Per-column cold block codec choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnBlockCodec {
  /// FSST static symbol table short-text block.
  FsstText,
  /// Generic tier codec applied to the whole block.
  GenericBlock,
}

impl ColumnKind {
  /// Selects the per-column block codec for this column value domain.
  #[inline]
  pub const fn block_codec(self) -> ColumnBlockCodec {
    match self {
      Self::Text => ColumnBlockCodec::FsstText,
      Self::Other => ColumnBlockCodec::GenericBlock,
    }
  }
}

/// Decoded short-text column block with zero-based row offsets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextColumnBlock {
  row_cnt: usize,
  raw_len: usize,
  off_li: Vec<u32>,
  payload: Vec<u8>,
}

impl TextColumnBlock {
  /// Number of rows stored in the block.
  #[inline]
  pub const fn row_cnt(&self) -> usize {
    self.row_cnt
  }

  /// Total uncompressed byte length of all rows.
  #[inline]
  pub const fn raw_len(&self) -> usize {
    self.raw_len
  }

  /// Zero-based offsets of each row, with a trailing end offset.
  #[inline]
  pub fn offsets(&self) -> &[u32] {
    &self.off_li
  }

  /// Contiguous uncompressed row payload.
  #[inline]
  pub fn payload(&self) -> &[u8] {
    &self.payload
  }

  /// Returns the uncompressed bytes of `row`, or `None` when out of range.
  #[inline]
  pub fn row(&self, row: usize) -> Option<&[u8]> {
    if row >= self.row_cnt {
      return None;
    }
    let start = *self.off_li.get(row)? as usize;
    let end = *self.off_li.get(row + 1)? as usize;
    self.payload.get(start..end)
  }

  /// Consumes the block and returns its offset table and contiguous payload.
  #[inline]
  pub fn into_parts(self) -> (Vec<u32>, Vec<u8>) {
    (self.off_li, self.payload)
  }
}

/// Encodes row slices into one CRC-verified FSST short-text column frame.
///
/// The symbol table is trained once from all rows and serialized into the frame
/// header, so one frame carries both the table and independently decodable rows.
/// The frame falls back to a raw row layout when the policy rejects the savings.
pub fn pack_text_column_frame<P: CodecPolicy, C: FnOnce(&[u8]) -> u32>(
  magic: &[u8],
  rows: &[&[u8]],
  policy: &P,
  crc: C,
) -> Result<Vec<u8>, CodecError> {
  let row_cnt = rows.len();
  let _ = u32::try_from(row_cnt).map_err(|_| CodecError::OutputTooSmall)?;
  let mut raw_len = 0usize;
  for row in rows {
    raw_len = raw_len
      .checked_add(row.len())
      .ok_or(CodecError::OutputTooSmall)?;
  }
  let raw_len_u32 = u32::try_from(raw_len).map_err(|_| CodecError::OutputTooSmall)?;
  let max_raw = policy.max_frame_raw_bytes();
  if raw_len > max_raw {
    return Err(CodecError::RawLenExceeded {
      raw_len,
      max_raw_bytes: max_raw,
    });
  }

  let raw_frame_len = frame_size(magic.len(), 0, row_cnt, raw_len)?;
  let mut body = if raw_len >= policy.min_compress_bytes() {
    let fsst_body = build_fsst_body(magic, rows, raw_len_u32)?;
    let fsst_len = fsst_body.len().saturating_add(4);
    if policy.accepts_compressed(raw_len, fsst_len) && fsst_len < raw_frame_len {
      fsst_body
    } else {
      build_raw_body(magic, rows, raw_len_u32, raw_len)?
    }
  } else {
    build_raw_body(magic, rows, raw_len_u32, raw_len)?
  };
  let sum = crc(&body);
  body.extend_from_slice(&sum.to_le_bytes());
  Ok(body)
}

/// Verifies CRC, format headers, and bomb limits before decoding every row.
pub fn unpack_text_column_frame<C: FnOnce(&[u8]) -> u32>(
  magic: &[u8],
  raw: &[u8],
  max_raw_bytes: usize,
  crc: C,
) -> Result<TextColumnBlock, CodecError> {
  let view = parse_frame(magic, raw, max_raw_bytes, crc)?;
  let mut off_li = Vec::with_capacity(view.row_cnt.saturating_add(1));
  if view.mode == MODE_RAW {
    if view.payload.len() != view.raw_len {
      return Err(CodecError::DecompressLenMismatch {
        expected: view.raw_len,
        actual: view.payload.len(),
      });
    }
    for idx in 0..view.row_cnt.saturating_add(1) {
      let off = offset_at(view.offsets, idx)?;
      let off = u32::try_from(off).map_err(|_| CodecError::CorruptInput)?;
      off_li.push(off);
    }
    return Ok(TextColumnBlock {
      row_cnt: view.row_cnt,
      raw_len: view.raw_len,
      off_li,
      payload: view.payload.to_vec(),
    });
  }

  let decomp = Decompressor::from_bytes(view.table).map_err(|_| CodecError::CorruptInput)?;
  let mut payload = Vec::with_capacity(view.raw_len);
  let mut scratch = Vec::new();
  off_li.push(0u32);
  for row in 0..view.row_cnt {
    let start = offset_at(view.offsets, row)?;
    let next = row.checked_add(1).ok_or(CodecError::CorruptInput)?;
    let end = offset_at(view.offsets, next)?;
    let slice = view
      .payload
      .get(start..end)
      .ok_or(CodecError::CorruptInput)?;
    decomp
      .decompress(slice, &mut scratch)
      .map_err(|_| CodecError::CorruptInput)?;
    let produced = payload
      .len()
      .checked_add(scratch.len())
      .ok_or(CodecError::CorruptInput)?;
    if produced > view.raw_len {
      return Err(CodecError::DecompressLenMismatch {
        expected: view.raw_len,
        actual: produced,
      });
    }
    payload.extend_from_slice(&scratch);
    let off = u32::try_from(payload.len()).map_err(|_| CodecError::CorruptInput)?;
    off_li.push(off);
  }
  if payload.len() != view.raw_len {
    return Err(CodecError::DecompressLenMismatch {
      expected: view.raw_len,
      actual: payload.len(),
    });
  }
  Ok(TextColumnBlock {
    row_cnt: view.row_cnt,
    raw_len: view.raw_len,
    off_li,
    payload,
  })
}

fn build_raw_body(
  magic: &[u8],
  rows: &[&[u8]],
  raw_len_u32: u32,
  raw_len: usize,
) -> Result<Vec<u8>, CodecError> {
  let mut payload = Vec::with_capacity(raw_len);
  let mut off_li = Vec::with_capacity(rows.len().saturating_add(1));
  off_li.push(0u32);
  for row in rows {
    payload.extend_from_slice(row);
    let off = u32::try_from(payload.len()).map_err(|_| CodecError::OutputTooSmall)?;
    off_li.push(off);
  }
  build_body(
    magic,
    BodyParts {
      mode: MODE_RAW,
      raw_len_u32,
      table: &[],
      off_li: &off_li,
      payload: &payload,
    },
  )
}

fn build_fsst_body(magic: &[u8], rows: &[&[u8]], raw_len_u32: u32) -> Result<Vec<u8>, CodecError> {
  let comp = Compressor::train(rows);
  let table = comp.decompressor().to_bytes();
  if table.len() > MAX_SYMBOL_TABLE_BYTES {
    return Err(CodecError::OutputTooSmall);
  }
  let mut payload = Vec::new();
  let mut off_li = Vec::with_capacity(rows.len().saturating_add(1));
  off_li.push(0u32);
  let mut row_buf = Vec::new();
  for row in rows {
    comp.compress(row, &mut row_buf);
    payload.extend_from_slice(&row_buf);
    let off = u32::try_from(payload.len()).map_err(|_| CodecError::OutputTooSmall)?;
    off_li.push(off);
  }
  build_body(
    magic,
    BodyParts {
      mode: MODE_FSST,
      raw_len_u32,
      table: &table,
      off_li: &off_li,
      payload: &payload,
    },
  )
}

struct BodyParts<'a> {
  mode: u8,
  raw_len_u32: u32,
  table: &'a [u8],
  off_li: &'a [u32],
  payload: &'a [u8],
}

fn build_body(magic: &[u8], parts: BodyParts<'_>) -> Result<Vec<u8>, CodecError> {
  let BodyParts {
    mode,
    raw_len_u32,
    table,
    off_li,
    payload,
  } = parts;
  let row_cnt = off_li
    .len()
    .checked_sub(1)
    .ok_or(CodecError::OutputTooSmall)?;
  let row_cnt_u32 = u32::try_from(row_cnt).map_err(|_| CodecError::OutputTooSmall)?;
  let total = frame_size(magic.len(), table.len(), row_cnt, payload.len())?;
  let body_len = total.checked_sub(4).ok_or(CodecError::OutputTooSmall)?;
  let table_len_u32 = u32::try_from(table.len()).map_err(|_| CodecError::OutputTooSmall)?;
  let mut out = Vec::with_capacity(body_len);
  out.extend_from_slice(magic);
  out.push(TEXT_BLOCK_VERSION);
  out.push(mode);
  out.extend_from_slice(&row_cnt_u32.to_le_bytes());
  out.extend_from_slice(&raw_len_u32.to_le_bytes());
  out.extend_from_slice(&table_len_u32.to_le_bytes());
  out.extend_from_slice(table);
  for &off in off_li {
    out.extend_from_slice(&off.to_le_bytes());
  }
  out.extend_from_slice(payload);
  Ok(out)
}

fn frame_size(
  magic_len: usize,
  table_len: usize,
  row_cnt: usize,
  payload_len: usize,
) -> Result<usize, CodecError> {
  let offsets_len = row_cnt
    .checked_add(1)
    .and_then(|n| n.checked_mul(4))
    .ok_or(CodecError::OutputTooSmall)?;
  magic_len
    .checked_add(HEADER_AFTER_MAGIC_LEN)
    .and_then(|n| n.checked_add(table_len))
    .and_then(|n| n.checked_add(offsets_len))
    .and_then(|n| n.checked_add(payload_len))
    .and_then(|n| n.checked_add(4))
    .ok_or(CodecError::OutputTooSmall)
}

struct FrameView<'a> {
  mode: u8,
  row_cnt: usize,
  raw_len: usize,
  table: &'a [u8],
  offsets: &'a [u8],
  payload: &'a [u8],
}

fn parse_frame<'a, C: FnOnce(&[u8]) -> u32>(
  magic: &[u8],
  raw: &'a [u8],
  max_raw_bytes: usize,
  crc: C,
) -> Result<FrameView<'a>, CodecError> {
  let min_len = magic
    .len()
    .checked_add(HEADER_AFTER_MAGIC_LEN)
    .and_then(|n| n.checked_add(4))
    .and_then(|n| n.checked_add(4))
    .ok_or(CodecError::CorruptInput)?;
  if raw.len() < min_len || !raw.starts_with(magic) {
    return Err(CodecError::CorruptInput);
  }
  let body_end = raw.len().saturating_sub(4);
  let crc_slice = raw.get(body_end..).ok_or(CodecError::CorruptInput)?;
  let crc_arr = <[u8; 4]>::try_from(crc_slice).map_err(|_| CodecError::CorruptInput)?;
  let stored_crc = u32::from_le_bytes(crc_arr);
  let body = raw.get(..body_end).ok_or(CodecError::CorruptInput)?;
  if crc(body) != stored_crc {
    return Err(CodecError::CorruptInput);
  }

  let mut pos = magic.len();
  let version = take_u8(body, &mut pos)?;
  if version != TEXT_BLOCK_VERSION {
    return Err(CodecError::CorruptInput);
  }
  let mode = take_u8(body, &mut pos)?;
  let row_cnt = take_u32(body, &mut pos)? as usize;
  let raw_len = take_u32(body, &mut pos)? as usize;
  let table_len = take_u32(body, &mut pos)? as usize;
  if raw_len > max_raw_bytes {
    return Err(CodecError::RawLenExceeded {
      raw_len,
      max_raw_bytes,
    });
  }
  match mode {
    MODE_RAW if table_len != 0 => return Err(CodecError::CorruptInput),
    MODE_FSST if table_len == 0 || table_len > MAX_SYMBOL_TABLE_BYTES => {
      return Err(CodecError::CorruptInput);
    }
    MODE_RAW | MODE_FSST => {}
    _ => return Err(CodecError::CorruptInput),
  }
  let table = take_slice(body, &mut pos, table_len)?;
  let offsets_len = row_cnt
    .checked_add(1)
    .and_then(|n| n.checked_mul(4))
    .ok_or(CodecError::CorruptInput)?;
  let offsets = take_slice(body, &mut pos, offsets_len)?;
  let payload = body.get(pos..).ok_or(CodecError::CorruptInput)?;
  validate_offsets(offsets, row_cnt, payload.len())?;
  Ok(FrameView {
    mode,
    row_cnt,
    raw_len,
    table,
    offsets,
    payload,
  })
}

fn validate_offsets(offsets: &[u8], row_cnt: usize, payload_len: usize) -> Result<(), CodecError> {
  let mut prev = 0usize;
  for idx in 0..row_cnt.saturating_add(1) {
    let cur = offset_at(offsets, idx)?;
    if idx == 0 && cur != 0 {
      return Err(CodecError::CorruptInput);
    }
    if cur < prev || cur > payload_len {
      return Err(CodecError::CorruptInput);
    }
    prev = cur;
  }
  if prev != payload_len {
    return Err(CodecError::CorruptInput);
  }
  Ok(())
}

fn offset_at(offsets: &[u8], idx: usize) -> Result<usize, CodecError> {
  let start = idx.checked_mul(4).ok_or(CodecError::CorruptInput)?;
  let end = start.checked_add(4).ok_or(CodecError::CorruptInput)?;
  let chunk = offsets.get(start..end).ok_or(CodecError::CorruptInput)?;
  let arr = <[u8; 4]>::try_from(chunk).map_err(|_| CodecError::CorruptInput)?;
  Ok(u32::from_le_bytes(arr) as usize)
}

fn take_u8(src: &[u8], pos: &mut usize) -> Result<u8, CodecError> {
  let byte = *src.get(*pos).ok_or(CodecError::CorruptInput)?;
  *pos = (*pos).checked_add(1).ok_or(CodecError::CorruptInput)?;
  Ok(byte)
}

fn take_u32(src: &[u8], pos: &mut usize) -> Result<u32, CodecError> {
  let start = *pos;
  let end = start.checked_add(4).ok_or(CodecError::CorruptInput)?;
  let chunk = src.get(start..end).ok_or(CodecError::CorruptInput)?;
  let arr = <[u8; 4]>::try_from(chunk).map_err(|_| CodecError::CorruptInput)?;
  *pos = end;
  Ok(u32::from_le_bytes(arr))
}

fn take_slice<'a>(src: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8], CodecError> {
  let start = *pos;
  let end = start.checked_add(len).ok_or(CodecError::CorruptInput)?;
  let slice = src.get(start..end).ok_or(CodecError::CorruptInput)?;
  *pos = end;
  Ok(slice)
}
