//! Compression frame with CRC32 and adaptive LZ4 selection.

use crc32fast::hash as crc32;
use lz4_flex::block::{compress_into, decompress, get_maximum_output_size};

use crate::error::{Error, Result};

/// Magic prefix of a anydb compression frame.
const FRAME_MAGIC: [u8; 4] = *b"PFRA";
/// Current frame version.
const FRAME_VERSION: u8 = 1;
/// Fixed header size.
const FRAME_HEADER_LEN: usize = 16;
/// Largest uncompressed body accepted by default.
///
/// A crafted compressed payload could otherwise claim a gigabyte from a few
/// megabytes of input.
const FRAME_RAW_MAX: u32 = 64 << 20;
/// Payloads shorter than this are stored raw without a frame.
const COMPRESS_MIN: usize = 512;

/// Compression codec stored in the frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrameCodec {
  /// Bytes are stored verbatim.
  None,
  /// LZ4 block compression.
  Lz4,
}

impl FrameCodec {
  const fn tag(self) -> u8 {
    match self {
      Self::None => 0,
      Self::Lz4 => 1,
    }
  }

  fn from_tag(tag: u8) -> Result<Self> {
    match tag {
      0 => Ok(Self::None),
      1 => Ok(Self::Lz4),
      _ => Err(Error::Frame("compression codec is unknown")),
    }
  }
}

/// Decoded frame body, borrowed when the payload is raw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameBody<'a> {
  /// Uncompressed body borrowed from the input.
  Borrowed(&'a [u8]),
  /// Decompressed body.
  Owned(Vec<u8>),
}

impl AsRef<[u8]> for FrameBody<'_> {
  fn as_ref(&self) -> &[u8] {
    match self {
      Self::Borrowed(raw) => raw,
      Self::Owned(raw) => raw,
    }
  }
}

/// Stateless frame encoder and decoder.
pub struct Frame;

impl Frame {
  /// Whether a value starts with the frame magic.
  fn is_frame(raw: &[u8]) -> bool {
    raw.starts_with(&FRAME_MAGIC)
  }

  /// Packs adaptively into a fresh buffer: short payloads stay raw, LZ4 is
  /// used only when it shrinks the payload, and a raw payload that starts with
  /// the frame magic is always framed to keep the two forms distinguishable.
  pub fn pack_adaptive(raw: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    Self::pack_adaptive_into(raw, &mut out)?;
    Ok(out)
  }

  /// Packs adaptively into `out`, reusing its warmed allocation.
  ///
  /// The buffer is cleared first; repeated calls with the same buffer skip the
  /// allocator and keep the scratch capacity.
  pub fn pack_adaptive_into(raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let raw_len = Self::checked_len(raw)?;
    let ambiguous = Self::is_frame(raw);
    if raw.len() >= COMPRESS_MIN {
      Self::compress_frame_into(raw, raw_len, out)?;
      let limit = if ambiguous {
        raw.len() + FRAME_HEADER_LEN
      } else {
        raw.len()
      };
      if out.len() < limit {
        return Ok(());
      }
    }
    out.clear();
    if ambiguous {
      out.reserve(FRAME_HEADER_LEN + raw.len());
      out.extend_from_slice(&Self::header(raw, raw_len, FrameCodec::None));
      out.extend_from_slice(raw);
    } else {
      out.extend_from_slice(raw);
    }
    Ok(())
  }

  /// Compresses directly into one header-prefixed buffer.
  ///
  /// The payload is written after the fixed header without an intermediate
  /// buffer, then the header is filled in place and the buffer truncated to
  /// the compressed length.
  fn compress_frame_into(raw: &[u8], raw_len: u32, out: &mut Vec<u8>) -> Result<()> {
    out.clear();
    out.reserve(FRAME_HEADER_LEN + get_maximum_output_size(raw.len()));
    out.resize(FRAME_HEADER_LEN, 0);
    let scratch_start = out.len();
    out.resize(scratch_start + get_maximum_output_size(raw.len()), 0);
    let written = compress_into(raw, &mut out[scratch_start..])
      .map_err(|_| Error::Frame("lz4 compression failed"))?;
    out.truncate(scratch_start + written);
    out[..FRAME_HEADER_LEN].copy_from_slice(&Self::header(raw, raw_len, FrameCodec::Lz4));
    Ok(())
  }

  fn checked_len(raw: &[u8]) -> Result<u32> {
    let raw_len = u32::try_from(raw.len()).map_err(|_| Error::Frame("body is too large"))?;
    if raw_len > FRAME_RAW_MAX {
      return Err(Error::Frame("body exceeds the frame limit"));
    }
    Ok(raw_len)
  }

  fn header(raw: &[u8], raw_len: u32, codec: FrameCodec) -> [u8; FRAME_HEADER_LEN] {
    let mut header = [0u8; FRAME_HEADER_LEN];
    header[..FRAME_MAGIC.len()].copy_from_slice(&FRAME_MAGIC);
    header[4] = FRAME_VERSION;
    header[5] = codec.tag();
    header[8..12].copy_from_slice(&raw_len.to_le_bytes());
    header[12..16].copy_from_slice(&crc32(raw).to_le_bytes());
    header
  }

  /// Validates and unwraps a frame, or borrows an unframed payload.
  pub fn unpack(raw: &[u8]) -> Result<FrameBody<'_>> {
    Self::unpack_with_max(raw, FRAME_RAW_MAX as usize)
  }

  /// Unwraps a frame while accepting a caller-chosen uncompressed bound.
  fn unpack_with_max(raw: &[u8], raw_max: usize) -> Result<FrameBody<'_>> {
    if !Self::is_frame(raw) {
      return Ok(FrameBody::Borrowed(raw));
    }
    let header: &[u8; FRAME_HEADER_LEN] = raw
      .get(..FRAME_HEADER_LEN)
      .and_then(|slice| slice.try_into().ok())
      .ok_or(Error::Frame("frame header is truncated"))?;
    if header[4] != FRAME_VERSION {
      return Err(Error::Frame("frame version is unsupported"));
    }
    if header[6] != 0 || header[7] != 0 {
      return Err(Error::Frame("frame reserved flags are set"));
    }
    let codec = FrameCodec::from_tag(header[5])?;
    let raw_len = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
    if raw_len as usize > raw_max {
      return Err(Error::Frame("frame body exceeds the limit"));
    }
    let expected_crc = u32::from_le_bytes([header[12], header[13], header[14], header[15]]);
    // `is_frame` plus the header read guarantee at least the header length.
    let payload = &raw[FRAME_HEADER_LEN..];
    match codec {
      FrameCodec::None => {
        if payload.len() != raw_len as usize {
          return Err(Error::Frame("raw frame length does not match"));
        }
        if crc32(payload) != expected_crc {
          return Err(Error::Frame("frame checksum does not match"));
        }
        Ok(FrameBody::Borrowed(payload))
      }
      FrameCodec::Lz4 => {
        let plausible = payload.len().saturating_mul(255).saturating_add(64);
        if raw_len as usize > plausible {
          return Err(Error::Frame("lz4 frame length is implausible"));
        }
        let decoded = decompress(payload, raw_len as usize)
          .map_err(|_| Error::Frame("lz4 payload is corrupt"))?;
        if decoded.len() != raw_len as usize {
          return Err(Error::Frame("decompressed length does not match"));
        }
        if crc32(&decoded) != expected_crc {
          return Err(Error::Frame("frame checksum does not match"));
        }
        Ok(FrameBody::Owned(decoded))
      }
    }
  }
}
