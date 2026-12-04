//! Optional compression frame with CRC32 and adaptive LZ4 selection.

use crc32fast::hash as crc32;
use lz4_flex::block::{compress, decompress};

use crate::error::{Error, Result};

/// Magic prefix of a anydb compression frame.
pub const FRAME_MAGIC: [u8; 4] = *b"PFRA";
/// Current frame version.
pub const FRAME_VERSION: u8 = 1;
/// Fixed header size.
pub const FRAME_HEADER_LEN: usize = 16;
/// Largest accepted uncompressed body.
pub const FRAME_RAW_MAX: u32 = 1 << 30;
/// Payloads shorter than this are stored raw without a frame.
pub const COMPRESS_MIN: usize = 512;

/// Compression codec stored in the frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameCodec {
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
      Self::Borrowed(bytes) => bytes,
      Self::Owned(bytes) => bytes,
    }
  }
}

/// Stateless frame encoder and decoder.
pub struct Frame;

impl Frame {
  /// Whether a value starts with the frame magic.
  pub fn is_frame(bytes: &[u8]) -> bool {
    bytes.starts_with(&FRAME_MAGIC)
  }

  /// Wraps `raw` in a frame with the selected codec.
  pub fn pack(raw: &[u8], codec: FrameCodec) -> Result<Vec<u8>> {
    let raw_len = Self::checked_len(raw)?;
    if codec == FrameCodec::Lz4 {
      let payload = compress(raw);
      Ok(Self::frame_bytes(raw, raw_len, codec, &payload))
    } else {
      Ok(Self::frame_bytes(raw, raw_len, codec, raw))
    }
  }

  /// Packs adaptively: short payloads stay raw, LZ4 is used only when it
  /// shrinks the framed value, and a raw payload that starts with the frame
  /// magic is always framed to keep the two forms distinguishable.
  pub fn pack_adaptive(raw: &[u8]) -> Result<Vec<u8>> {
    let raw_len = Self::checked_len(raw)?;
    let ambiguous = Self::is_frame(raw);
    if raw.len() < COMPRESS_MIN && !ambiguous {
      return Ok(raw.to_vec());
    }
    let compressed = compress(raw);
    if compressed.len() + FRAME_HEADER_LEN < raw.len() {
      Ok(Self::frame_bytes(
        raw,
        raw_len,
        FrameCodec::Lz4,
        &compressed,
      ))
    } else {
      Ok(Self::frame_bytes(raw, raw_len, FrameCodec::None, raw))
    }
  }

  fn checked_len(raw: &[u8]) -> Result<u32> {
    let raw_len = u32::try_from(raw.len()).map_err(|_| Error::Frame("body is too large"))?;
    if raw_len > FRAME_RAW_MAX {
      return Err(Error::Frame("body exceeds the frame limit"));
    }
    Ok(raw_len)
  }

  fn frame_bytes(raw: &[u8], raw_len: u32, codec: FrameCodec, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    out.extend_from_slice(&FRAME_MAGIC);
    out.push(FRAME_VERSION);
    out.push(codec.tag());
    out.push(0);
    out.push(0);
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(&crc32(raw).to_le_bytes());
    out.extend_from_slice(payload);
    out
  }

  /// Validates and unwraps a frame, or borrows an unframed payload.
  pub fn unpack(bytes: &[u8]) -> Result<FrameBody<'_>> {
    if !Self::is_frame(bytes) {
      return Ok(FrameBody::Borrowed(bytes));
    }
    let header = bytes
      .get(..FRAME_HEADER_LEN)
      .ok_or(Error::Frame("frame header is truncated"))?;
    let version = *header
      .get(4)
      .ok_or(Error::Frame("frame version is missing"))?;
    if version != FRAME_VERSION {
      return Err(Error::Frame("frame version is unsupported"));
    }
    if header.get(6) != Some(&0) || header.get(7) != Some(&0) {
      return Err(Error::Frame("frame reserved flags are set"));
    }
    let codec = FrameCodec::from_tag(
      *header
        .get(5)
        .ok_or(Error::Frame("frame codec is missing"))?,
    )?;
    let raw_len = u32::from_le_bytes(
      header
        .get(8..12)
        .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
        .ok_or(Error::Frame("frame length is missing"))?,
    );
    if raw_len > FRAME_RAW_MAX {
      return Err(Error::Frame("frame body exceeds the limit"));
    }
    let expected_crc = u32::from_le_bytes(
      header
        .get(12..16)
        .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
        .ok_or(Error::Frame("frame checksum is missing"))?,
    );
    let payload = bytes
      .get(FRAME_HEADER_LEN..)
      .ok_or(Error::Frame("frame payload is truncated"))?;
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
