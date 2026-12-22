//! Castagnoli CRC32C checksums, adaptive compression framing, and LE read helpers.

use core::cell::RefCell;

use lz4_frame::Frame;
use mzstd::{Compressor, DecodeLimits, DecoderConfig, Decompressor, EncoderConfig};

use crate::error::{FormatErr, FormatResult};

/// Reflected Castagnoli polynomial for CRC32C (`"123456789"` -> `0xe306_9283`).
const CRC32C_POLY: u32 = 0x82F6_3B78;

/// Compile-time slicing-by-8 lookup tables for pure-Rust CRC32C computation.
const CRC32C_TABLE: [[u32; 256]; 8] = build_crc32c_tables();

/// Payloads strictly shorter than this stay uncompressed.
pub const COMPRESS_MIN_BYTES: usize = 256;
/// Minimum net space saving in basis points (`1_000` = 10.00%).
pub const MIN_SAVING_BPS: u16 = 1_000;
/// Default upper bound on uncompressed payload length (64 MiB).
pub const DEFAULT_MAX_RAW_LEN: usize = 64 * 1024 * 1024;

const EXCEEDS_U32: &str = "section exceeds u32 length";

thread_local! {
  static ZSTD_ENC: RefCell<Option<Compressor>> = const { RefCell::new(None) };
  static ZSTD_DEC: RefCell<Option<Decompressor>> = const { RefCell::new(None) };
}

const fn build_crc32c_tables() -> [[u32; 256]; 8] {
  let mut table = [[0_u32; 256]; 8];
  let mut i = 0;
  while i < 256 {
    let mut crc = i as u32;
    let mut bit = 0;
    while bit < 8 {
      if crc & 1 != 0 {
        crc = (crc >> 1) ^ CRC32C_POLY;
      } else {
        crc >>= 1;
      }
      bit += 1;
    }
    table[0][i] = crc;
    i += 1;
  }
  let mut t = 1;
  while t < 8 {
    let mut j = 0;
    while j < 256 {
      let prev = table[t - 1][j];
      table[t][j] = (prev >> 8) ^ table[0][(prev & 0xff) as usize];
      j += 1;
    }
    t += 1;
  }
  table
}

fn crc32c_update(mut state: u32, data: &[u8]) -> u32 {
  let (chunks, remainder) = data.as_chunks::<8>();
  for chunk in chunks {
    let lo = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) ^ state;
    let hi = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
    state = CRC32C_TABLE[7][(lo & 0xff) as usize]
      ^ CRC32C_TABLE[6][((lo >> 8) & 0xff) as usize]
      ^ CRC32C_TABLE[5][((lo >> 16) & 0xff) as usize]
      ^ CRC32C_TABLE[4][((lo >> 24) & 0xff) as usize]
      ^ CRC32C_TABLE[3][(hi & 0xff) as usize]
      ^ CRC32C_TABLE[2][((hi >> 8) & 0xff) as usize]
      ^ CRC32C_TABLE[1][((hi >> 16) & 0xff) as usize]
      ^ CRC32C_TABLE[0][((hi >> 24) & 0xff) as usize];
  }
  for &b in remainder {
    state = (state >> 8) ^ CRC32C_TABLE[0][((state ^ u32::from(b)) & 0xff) as usize];
  }
  state
}

/// Computes the Castagnoli CRC32C digest of `data`.
#[inline]
pub fn crc32c(data: &[u8]) -> u32 {
  !crc32c_update(!0_u32, data)
}

/// Incremental Castagnoli CRC32C hasher avoiding intermediate concatenation buffers.
#[derive(Debug, Clone, Copy)]
pub struct Crc32cHasher {
  state: u32,
}

impl Default for Crc32cHasher {
  fn default() -> Self {
    Self::new()
  }
}

impl Crc32cHasher {
  /// Creates a new incremental CRC32C hasher.
  #[inline]
  pub const fn new() -> Self {
    Self { state: !0_u32 }
  }

  /// Feeds additional bytes into the running digest.
  #[inline]
  pub fn update(&mut self, data: &[u8]) {
    self.state = crc32c_update(self.state, data);
  }

  /// Finalizes and returns the 32-bit CRC32C digest.
  #[inline]
  pub const fn finalize(self) -> u32 {
    !self.state
  }
}

/// Explicit on-disk compression algorithm tag for data blocks and WAL frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CompressionKind {
  /// Uncompressed payload bytes.
  Raw = 0,
  /// Adaptive `lz4_frame` payload bytes.
  Lz4Frame = 1,
  /// Zstandard (`mzstd`) payload bytes.
  Mzstd = 2,
}

impl CompressionKind {
  /// Decodes a wire tag byte into a [`CompressionKind`], rejecting unknown tags.
  #[inline]
  pub fn from_tag(tag: u8) -> FormatResult<Self> {
    match tag {
      0 => Ok(Self::Raw),
      1 => Ok(Self::Lz4Frame),
      2 => Ok(Self::Mzstd),
      other => Err(FormatErr::UnsupportedCodec(other)),
    }
  }
}

/// Returns `true` when `raw_len >= 256` and `stored_len` saves at least 10% (`MIN_SAVING_BPS`).
#[inline]
pub const fn meets_saving_threshold(raw_len: usize, stored_len: usize) -> bool {
  if raw_len < COMPRESS_MIN_BYTES || stored_len >= raw_len {
    return false;
  }
  ((raw_len - stored_len) as u128) * 10_000 >= (raw_len as u128) * (MIN_SAVING_BPS as u128)
}

/// Encodes `raw` using `requested`, falling back to [`CompressionKind::Raw`] when shorter than
/// 256 bytes or saving less than 10%.
pub fn encode_payload(
  requested: CompressionKind,
  raw: &[u8],
) -> FormatResult<(CompressionKind, Vec<u8>)> {
  if requested == CompressionKind::Raw || raw.len() < COMPRESS_MIN_BYTES {
    return Ok((CompressionKind::Raw, raw.to_vec()));
  }
  match requested {
    CompressionKind::Raw => Ok((CompressionKind::Raw, raw.to_vec())),
    CompressionKind::Lz4Frame => {
      let packed = Frame::pack_adaptive(raw).map_err(|e| FormatErr::Codec(format!("{e}").into()))?;
      if Frame::is_frame(&packed) && meets_saving_threshold(raw.len(), packed.len()) {
        Ok((CompressionKind::Lz4Frame, packed))
      } else {
        Ok((CompressionKind::Raw, raw.to_vec()))
      }
    }
    CompressionKind::Mzstd => {
      let packed = compress_mzstd(raw)?;
      if meets_saving_threshold(raw.len(), packed.len()) {
        Ok((CompressionKind::Mzstd, packed))
      } else {
        Ok((CompressionKind::Raw, raw.to_vec()))
      }
    }
  }
}

fn compress_mzstd(raw: &[u8]) -> FormatResult<Vec<u8>> {
  let cached = ZSTD_ENC.try_with(|cell| {
    let Ok(mut slot) = cell.try_borrow_mut() else {
      return None;
    };
    if slot.is_none() {
      match Compressor::new(EncoderConfig::default()) {
        Ok(enc) => *slot = Some(enc),
        Err(e) => return Some(Err(FormatErr::Codec(format!("{e}").into()))),
      }
    }
    let enc = slot.as_mut()?;
    Some(
      enc
        .compress(raw)
        .map_err(|e| FormatErr::Codec(format!("{e}").into())),
    )
  });
  if let Ok(Some(res)) = cached {
    return res;
  }
  let mut enc =
    Compressor::new(EncoderConfig::default()).map_err(|e| FormatErr::Codec(format!("{e}").into()))?;
  enc
    .compress(raw)
    .map_err(|e| FormatErr::Codec(format!("{e}").into()))
}

fn decompress_mzstd(payload: &[u8], raw_len: usize) -> FormatResult<Vec<u8>> {
  let limits = DecodeLimits::default()
    .with_max_output_bytes(Some(raw_len as u64))
    .with_max_input_bytes(Some(payload.len() as u64));
  let cfg = DecoderConfig::default().with_limits(limits);
  let cached = ZSTD_DEC.try_with(|cell| {
    let Ok(mut slot) = cell.try_borrow_mut() else {
      return None;
    };
    let dec = slot.get_or_insert_with(|| Decompressor::new(cfg));
    dec.reconfigure(cfg);
    Some(
      dec
        .decompress(payload)
        .map_err(|e| FormatErr::Codec(format!("{e}").into())),
    )
  });
  if let Ok(Some(res)) = cached {
    return res;
  }
  let mut dec = Decompressor::new(cfg);
  dec
    .decompress(payload)
    .map_err(|e| FormatErr::Codec(format!("{e}").into()))
}

/// Decodes a compressed or raw payload while enforcing `raw_len <= max_raw_len` and exact length.
pub fn decode_payload(
  codec: CompressionKind,
  payload: &[u8],
  raw_len: usize,
  max_raw_len: usize,
) -> FormatResult<Vec<u8>> {
  if raw_len > max_raw_len {
    return Err(FormatErr::PayloadTooLarge {
      len: raw_len,
      limit: max_raw_len,
    });
  }
  match codec {
    CompressionKind::Raw => {
      if payload.len() != raw_len {
        return Err(FormatErr::InvalidBlock(Box::from(
          "raw payload length mismatch",
        )));
      }
      Ok(payload.to_vec())
    }
    CompressionKind::Lz4Frame => {
      if !Frame::is_frame(payload) {
        return Err(FormatErr::Codec(Box::from("invalid lz4_frame payload")));
      }
      let unpacked = Frame::unpack_with_max(payload, raw_len)
        .map_err(|e| FormatErr::Codec(format!("{e}").into()))?;
      let body = unpacked.as_ref();
      if body.len() != raw_len {
        return Err(FormatErr::Codec(Box::from(
          "lz4_frame decoded length mismatch",
        )));
      }
      Ok(body.to_vec())
    }
    CompressionKind::Mzstd => {
      let decoded = decompress_mzstd(payload, raw_len)?;
      if decoded.len() != raw_len {
        return Err(FormatErr::Codec(Box::from("mzstd decoded length mismatch")));
      }
      Ok(decoded)
    }
  }
}

pub(crate) fn checked_u32(len: usize) -> FormatResult<u32> {
  u32::try_from(len).map_err(|_| FormatErr::InvalidBlock(Box::from(EXCEEDS_U32)))
}

pub(crate) fn read_u16_le(buf: &[u8], off: usize) -> FormatResult<u16> {
  let slice = buf
    .get(off..off.checked_add(2).ok_or(FormatErr::Truncated)?)
    .ok_or(FormatErr::Truncated)?;
  Ok(u16::from_le_bytes([slice[0], slice[1]]))
}

pub(crate) fn read_u32_le(buf: &[u8], off: usize) -> FormatResult<u32> {
  let slice = buf
    .get(off..off.checked_add(4).ok_or(FormatErr::Truncated)?)
    .ok_or(FormatErr::Truncated)?;
  Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

pub(crate) fn read_u64_le(buf: &[u8], off: usize) -> FormatResult<u64> {
  let slice = buf
    .get(off..off.checked_add(8).ok_or(FormatErr::Truncated)?)
    .ok_or(FormatErr::Truncated)?;
  Ok(u64::from_le_bytes([
    slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
  ]))
}
