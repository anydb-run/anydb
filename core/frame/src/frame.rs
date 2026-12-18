//! Compression frame with CRC32 and adaptive LZ4 selection.

use core::mem::size_of;

use crc32fast::hash as crc32;
use lz4_flex::block::{compress_into, decompress, get_maximum_output_size};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::little_endian::U32,
};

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

/// Computes the IEEE CRC-32 of one decoded body.
fn body_crc(raw: &[u8]) -> u32 {
  crc32(raw)
}

/// Fixed little-endian frame header.
///
/// The layout is `PFRA`, the version, the codec tag, two zero flags, the
/// uncompressed length and the IEEE CRC-32 of the uncompressed body.
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct FrameHeader {
  /// Frame magic.
  magic: [u8; 4],
  /// Frame version.
  version: u8,
  /// Compression codec tag.
  codec: u8,
  /// Reserved flags; must be zero.
  reserved: [u8; 2],
  /// Uncompressed body length.
  raw_len: U32,
  /// IEEE CRC-32 of the uncompressed body.
  crc: U32,
}

// The on-wire header length must match the struct without runtime checks.
const _: () = assert!(size_of::<FrameHeader>() == FRAME_HEADER_LEN);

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
    let mut scratch = Vec::new();
    Self::pack_adaptive_into(raw, &mut out, &mut scratch)?;
    Ok(out)
  }

  /// Packs adaptively into `out`, reusing `scratch` for the compression pass.
  ///
  /// The scratch buffer never shrinks, so compressing a second payload of the
  /// same size neither reallocates nor zeroes its initialization tail again.
  pub fn pack_adaptive_into(raw: &[u8], out: &mut Vec<u8>, scratch: &mut Vec<u8>) -> Result<()> {
    let raw_len = Self::checked_len(raw)?;
    let ambiguous = Self::is_frame(raw);
    if raw.len() >= COMPRESS_MIN {
      let written = Self::compress_into(raw, scratch)?;
      let limit = if ambiguous {
        raw.len() + FRAME_HEADER_LEN
      } else {
        raw.len()
      };
      // The body CRC is only paid for once compression is actually adopted.
      if FRAME_HEADER_LEN + written < limit {
        out.clear();
        out.reserve(FRAME_HEADER_LEN + written);
        Self::push_header(out, raw, raw_len, FrameCodec::Lz4);
        out.extend_from_slice(&scratch[..written]);
        return Ok(());
      }
    }
    out.clear();
    if ambiguous {
      out.reserve(FRAME_HEADER_LEN + raw.len());
      Self::push_header(out, raw, raw_len, FrameCodec::None);
      out.extend_from_slice(raw);
    } else {
      out.extend_from_slice(raw);
    }
    Ok(())
  }

  /// Compresses `raw` into `scratch`, returning the compressed length.
  ///
  /// `scratch` keeps its initialized length between calls, so only the first
  /// compression of a given size pays for zero initialization.
  fn compress_into(raw: &[u8], scratch: &mut Vec<u8>) -> Result<usize> {
    let max = get_maximum_output_size(raw.len());
    if scratch.len() < max {
      scratch.resize(max, 0);
    }
    let written = compress_into(raw, &mut scratch[..max])
      .map_err(|_| Error::Frame("lz4 compression failed"))?;
    Ok(written)
  }

  fn checked_len(raw: &[u8]) -> Result<u32> {
    let raw_len = u32::try_from(raw.len()).map_err(|_| Error::Frame("body is too large"))?;
    if raw_len > FRAME_RAW_MAX {
      return Err(Error::Frame("body exceeds the frame limit"));
    }
    Ok(raw_len)
  }

  fn push_header(out: &mut Vec<u8>, raw: &[u8], raw_len: u32, codec: FrameCodec) {
    let header = FrameHeader {
      magic: FRAME_MAGIC,
      version: FRAME_VERSION,
      codec: codec.tag(),
      reserved: [0; 2],
      raw_len: U32::new(raw_len),
      crc: U32::new(body_crc(raw)),
    };
    out.extend_from_slice(header.as_bytes());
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
    let (header, payload) =
      FrameHeader::ref_from_prefix(raw).map_err(|_| Error::Frame("frame header is truncated"))?;
    if header.version != FRAME_VERSION {
      return Err(Error::Frame("frame version is unsupported"));
    }
    if header.reserved != [0, 0] {
      return Err(Error::Frame("frame reserved flags are set"));
    }
    let codec = FrameCodec::from_tag(header.codec)?;
    let raw_len = header.raw_len.get();
    if raw_len as usize > raw_max {
      return Err(Error::Frame("frame body exceeds the limit"));
    }
    let expected_crc = header.crc.get();
    match codec {
      FrameCodec::None => {
        if payload.len() != raw_len as usize {
          return Err(Error::Frame("raw frame length does not match"));
        }
        if body_crc(payload) != expected_crc {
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
        if body_crc(&decoded) != expected_crc {
          return Err(Error::Frame("frame checksum does not match"));
        }
        Ok(FrameBody::Owned(decoded))
      }
    }
  }
}
