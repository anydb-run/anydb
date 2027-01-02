//! Minimal `AnyFrame v1`-wire-compatible 24-byte envelope helpers for SPI and base crates.
//!
//! Layout matches `anyframe::AnyFrameHdr` byte-for-byte:
//! `magic[4] | format_ver_le[2] | comp_and_checksum[1] | enc_alg[1] |
//!  compat_flags_le[2] | incompat_flags_le[2] | payload_len_le[4] |
//!  payload_crc_le[4] | hdr_crc_le[4] | payload`.

use core::{error::Error, fmt};

use crc32c_simd::crc32c;

/// Fixed byte width of an `AnyFrame v1` header.
pub const ANYFRAME_V1_HDR_LEN: usize = 24;

/// `incompat_flags` bit 4: payload requires strict canonical decoding.
pub const ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT: u16 = 1 << 4;

/// Bitmask of all defined `AnyFrame v1` `incompat_flags` bits.
pub const ANYFRAME_V1_INCOMPAT_KNOWN_MASK: u16 = 0x003F;

/// Failure returned when encoding or decoding an `AnyFrame v1` envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameV1Error {
  /// Buffer ended before the 24-byte header or declared payload length completed.
  Truncated,
  /// Trailing bytes remained after the declared payload.
  TrailingBytes,
  /// Header CRC32C over bytes `0..20` did not match `hdr_crc`.
  HeaderChecksumMismatch,
  /// Payload CRC32C did not match `payload_crc`.
  PayloadChecksumMismatch,
  /// Domain magic did not match the expected 4-byte tag.
  MagicMismatch,
  /// Format version did not match the expected version.
  UnsupportedVersion(u16),
  /// Unknown or unsupported `incompat_flags` bits were set.
  UnsupportedIncompatFlags(u16),
  /// Compression, encryption, or checksum algorithm nibble is unsupported here.
  UnsupportedAlg,
  /// Payload length exceeded `max_payload_len`.
  PayloadTooLarge {
    /// Declared payload byte length.
    len: u32,
    /// Configured maximum byte length.
    max: usize,
  },
  /// Payload byte length exceeded `u32::MAX` or `usize` bounds.
  LengthOverflow,
}

impl fmt::Display for FrameV1Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Truncated => f.write_str("anyframe buffer is truncated"),
      Self::TrailingBytes => f.write_str("trailing bytes after anyframe payload"),
      Self::HeaderChecksumMismatch => f.write_str("anyframe header crc32c mismatch"),
      Self::PayloadChecksumMismatch => f.write_str("anyframe payload crc32c mismatch"),
      Self::MagicMismatch => f.write_str("anyframe magic mismatch"),
      Self::UnsupportedVersion(ver) => write!(f, "unsupported anyframe format_ver: {ver}"),
      Self::UnsupportedIncompatFlags(bits) => {
        write!(f, "unsupported anyframe incompat_flags: 0x{bits:04x}")
      }
      Self::UnsupportedAlg => f.write_str("unsupported anyframe algorithm flags"),
      Self::PayloadTooLarge { len, max } => {
        write!(f, "anyframe payload_len {len} exceeds limit {max}")
      }
      Self::LengthOverflow => f.write_str("anyframe payload length exceeds u32::MAX"),
    }
  }
}

impl Error for FrameV1Error {}

/// Encodes `payload` inside a canonical raw CRC32C `AnyFrame v1` envelope.
pub fn encode_anyframe_v1(
  magic: [u8; 4],
  format_ver: u16,
  incompat_flags: u16,
  payload: &[u8],
) -> Result<Vec<u8>, FrameV1Error> {
  if (incompat_flags & !ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT) != 0 {
    return Err(FrameV1Error::UnsupportedIncompatFlags(
      incompat_flags & !ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT,
    ));
  }
  let payload_len = u32::try_from(payload.len()).map_err(|_| FrameV1Error::LengthOverflow)?;
  let total_len = ANYFRAME_V1_HDR_LEN
    .checked_add(payload.len())
    .ok_or(FrameV1Error::LengthOverflow)?;
  let payload_crc = crc32c(payload);

  let mut out = Vec::with_capacity(total_len);
  out.extend_from_slice(&magic);
  out.extend_from_slice(&format_ver.to_le_bytes());
  out.push(0); // ChecksumAlg::Crc32c (0) | CompAlg::Raw (0)
  out.push(0); // ext_hdr_words (0) | EncAlg::None (0)
  out.extend_from_slice(&0_u16.to_le_bytes()); // compat_flags
  out.extend_from_slice(&incompat_flags.to_le_bytes());
  out.extend_from_slice(&payload_len.to_le_bytes());
  out.extend_from_slice(&payload_crc.to_le_bytes());
  let hdr_crc = crc32c(&out);
  out.extend_from_slice(&hdr_crc.to_le_bytes());
  out.extend_from_slice(payload);
  Ok(out)
}

/// Decodes and verifies a complete raw CRC32C `AnyFrame v1` envelope.
pub fn decode_anyframe_v1(
  raw: &[u8],
  expected_magic: [u8; 4],
  expected_ver: u16,
  supported_incompat: u16,
  max_payload_len: usize,
) -> Result<&[u8], FrameV1Error> {
  let hdr = raw
    .get(..ANYFRAME_V1_HDR_LEN)
    .ok_or(FrameV1Error::Truncated)?;
  let hdr_crc = u32::from_le_bytes([hdr[20], hdr[21], hdr[22], hdr[23]]);
  if crc32c(&hdr[..20]) != hdr_crc {
    return Err(FrameV1Error::HeaderChecksumMismatch);
  }
  let magic = [hdr[0], hdr[1], hdr[2], hdr[3]];
  if magic != expected_magic {
    return Err(FrameV1Error::MagicMismatch);
  }
  let format_ver = u16::from_le_bytes([hdr[4], hdr[5]]);
  if format_ver != expected_ver {
    return Err(FrameV1Error::UnsupportedVersion(format_ver));
  }
  let incompat_flags = u16::from_le_bytes([hdr[10], hdr[11]]);
  let allowed = supported_incompat & ANYFRAME_V1_INCOMPAT_KNOWN_MASK;
  let unknown = incompat_flags & !allowed;
  if unknown != 0 {
    return Err(FrameV1Error::UnsupportedIncompatFlags(unknown));
  }
  if hdr[6] != 0 || hdr[7] != 0 {
    return Err(FrameV1Error::UnsupportedAlg);
  }
  let payload_len_u32 = u32::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]);
  let payload_len =
    usize::try_from(payload_len_u32).map_err(|_| FrameV1Error::PayloadTooLarge {
      len: payload_len_u32,
      max: max_payload_len,
    })?;
  if payload_len > max_payload_len {
    return Err(FrameV1Error::PayloadTooLarge {
      len: payload_len_u32,
      max: max_payload_len,
    });
  }
  let total_len = ANYFRAME_V1_HDR_LEN
    .checked_add(payload_len)
    .ok_or(FrameV1Error::LengthOverflow)?;
  let payload = raw
    .get(ANYFRAME_V1_HDR_LEN..total_len)
    .ok_or(FrameV1Error::Truncated)?;
  if raw.len() != total_len {
    return Err(FrameV1Error::TrailingBytes);
  }
  let payload_crc = u32::from_le_bytes([hdr[16], hdr[17], hdr[18], hdr[19]]);
  if crc32c(payload) != payload_crc {
    return Err(FrameV1Error::PayloadChecksumMismatch);
  }
  Ok(payload)
}
