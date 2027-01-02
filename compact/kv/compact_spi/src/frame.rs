//! Unified 24-byte `AnyFrame v1` persistence envelope codec for compaction coordination objects.

use core::{
  fmt::{Display, Formatter, Result as FmtResult},
  mem::size_of,
};

use anydb_spi_compact::CompactErr;
use crc32c_simd::crc32c;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32},
};

/// Fixed byte width of an `AnyFrame v1` header.
pub const ANYFRAME_HDR_LEN: usize = 24;

/// `incompat_flags` bit 0: payload is compressed.
pub const INCOMPAT_COMPRESSED: u16 = 1 << 0;
/// `incompat_flags` bit 1: payload is AEAD-encrypted.
pub const INCOMPAT_ENCRYPTED: u16 = 1 << 1;
/// `incompat_flags` bit 2: payload prefix carries an extended header.
pub const INCOMPAT_HAS_EXT_HDR: u16 = 1 << 2;
/// `incompat_flags` bit 3: payload carries a trailing TLV section.
pub const INCOMPAT_HAS_TLV_TAIL: u16 = 1 << 3;
/// `incompat_flags` bit 4: payload requires strict canonical `icode::decode_exact`.
pub const INCOMPAT_CANONICAL_STRICT: u16 = 1 << 4;
/// `incompat_flags` bit 5: payload lives outside this frame.
pub const INCOMPAT_DETACHED_PAYLOAD: u16 = 1 << 5;
/// Bitmask of all defined `AnyFrame v1` `incompat_flags` bits.
pub const INCOMPAT_KNOWN_MASK: u16 = INCOMPAT_COMPRESSED
  | INCOMPAT_ENCRYPTED
  | INCOMPAT_HAS_EXT_HDR
  | INCOMPAT_HAS_TLV_TAIL
  | INCOMPAT_CANONICAL_STRICT
  | INCOMPAT_DETACHED_PAYLOAD;

const HDR_CRC_COVER: usize = 20;

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct RawAnyFrameHdr {
  magic: [u8; 4],
  format_ver: U16,
  comp_and_checksum: u8,
  enc_alg: u8,
  compat_flags: U16,
  incompat_flags: U16,
  payload_len: U32,
  payload_crc: U32,
  hdr_crc: U32,
}

const _: () = assert!(size_of::<RawAnyFrameHdr>() == ANYFRAME_HDR_LEN);

/// Decoded 24-byte `AnyFrame v1` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnyFrameHdr {
  /// Domain-unique 4-byte magic identifier.
  pub magic: [u8; 4],
  /// Domain-local format version (`u16` little-endian).
  pub format_ver: u16,
  /// Packed checksum (high nibble) and compression (low nibble) algorithms.
  pub comp_and_checksum: u8,
  /// Packed ext-header word count (high nibble) and encryption algorithm (low nibble).
  pub enc_alg: u8,
  /// Forward-compatible flags silently ignored by older readers.
  pub compat_flags: u16,
  /// Required feature flags; unknown bits force hard rejection.
  pub incompat_flags: u16,
  /// Byte length of payload following the 24-byte header.
  pub payload_len: u32,
  /// Castagnoli CRC32C checksum covering payload bytes.
  pub payload_crc: u32,
  /// Castagnoli CRC32C checksum covering header bytes `0..20`.
  pub hdr_crc: u32,
}

/// Borrowed validated `AnyFrame v1` frame referencing the input slice zero-copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnyFrameRef<'a> {
  /// Validated 24-byte header.
  pub hdr: AnyFrameHdr,
  /// Verified payload bytes following the header.
  pub payload: &'a [u8],
}

/// Failures detected while encoding or verifying an `AnyFrame v1` envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
  /// Input buffer is shorter than the 24-byte header or declared payload length.
  Truncated,
  /// Trailing bytes remain past the declared `payload_len`.
  TrailingBytes,
  /// Header CRC32C mismatch over bytes `0..20`.
  HeaderChecksumMismatch {
    /// Checksum stored in header bytes `20..24`.
    expected: u32,
    /// Computed CRC32C over bytes `0..20`.
    actual: u32,
  },
  /// Payload CRC32C mismatch.
  PayloadChecksumMismatch {
    /// Checksum stored in header bytes `16..20`.
    expected: u32,
    /// Computed CRC32C over payload bytes.
    actual: u32,
  },
  /// Magic bytes do not match the caller's expected domain magic.
  MagicMismatch,
  /// Format version does not match the caller's expected version.
  UnsupportedVersion {
    /// Expected version.
    expected: u16,
    /// Version recorded in header.
    actual: u16,
  },
  /// Unknown or unsupported `incompat_flags` bits were set.
  UnknownIncompatFlags(u16),
  /// Unsupported header invariants, compression/encryption tag, or detached payload.
  InvalidHeader,
  /// Payload length exceeds `max_payload_len` or `u32::MAX`.
  PayloadTooLarge,
}

impl Display for FrameError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::Truncated => f.write_str("anyframe buffer is truncated"),
      Self::TrailingBytes => f.write_str("trailing bytes after anyframe payload"),
      Self::HeaderChecksumMismatch { expected, actual } => write!(
        f,
        "anyframe header crc32c mismatch: expected {expected:#010x}, got {actual:#010x}"
      ),
      Self::PayloadChecksumMismatch { expected, actual } => write!(
        f,
        "anyframe payload crc32c mismatch: expected {expected:#010x}, got {actual:#010x}"
      ),
      Self::MagicMismatch => f.write_str("anyframe magic mismatch"),
      Self::UnsupportedVersion { expected, actual } => write!(
        f,
        "unsupported anyframe version: expected {expected}, got {actual}"
      ),
      Self::UnknownIncompatFlags(bits) => {
        write!(f, "unsupported anyframe incompat_flags: 0x{bits:04x}")
      }
      Self::InvalidHeader => f.write_str("invalid anyframe header invariants"),
      Self::PayloadTooLarge => f.write_str("anyframe payload exceeds limit"),
    }
  }
}

impl From<FrameError> for CompactErr {
  #[inline]
  fn from(_err: FrameError) -> Self {
    Self::CorruptFormat
  }
}

/// Encodes an uncompressed, unencrypted `AnyFrame v1` frame (`24 B hdr || payload`) with
/// `INCOMPAT_CANONICAL_STRICT` and CRC32C checksums for both payload and header.
pub fn encode_anyframe(
  magic: [u8; 4],
  format_ver: u16,
  payload: &[u8],
) -> Result<Vec<u8>, FrameError> {
  let payload_len = u32::try_from(payload.len()).map_err(|_| FrameError::PayloadTooLarge)?;
  let total_len = ANYFRAME_HDR_LEN
    .checked_add(payload.len())
    .ok_or(FrameError::PayloadTooLarge)?;
  let payload_crc = crc32c(payload);
  let mut raw_hdr = RawAnyFrameHdr {
    magic,
    format_ver: U16::new(format_ver),
    comp_and_checksum: 0,
    enc_alg: 0,
    compat_flags: U16::ZERO,
    incompat_flags: U16::new(INCOMPAT_CANONICAL_STRICT),
    payload_len: U32::new(payload_len),
    payload_crc: U32::new(payload_crc),
    hdr_crc: U32::ZERO,
  };
  let hdr_crc = crc32c(&raw_hdr.as_bytes()[..HDR_CRC_COVER]);
  raw_hdr.hdr_crc = U32::new(hdr_crc);

  let mut out = Vec::with_capacity(total_len);
  out.extend_from_slice(raw_hdr.as_bytes());
  out.extend_from_slice(payload);
  Ok(out)
}

/// Decodes and verifies a complete `AnyFrame v1` frame (`24 B hdr || payload`), enforcing
/// `hdr_crc`, `magic`, `format_ver`, strict `incompat_flags`, `payload_len`, trailing bytes,
/// and `payload_crc`.
pub fn decode_anyframe<'a>(
  raw: &'a [u8],
  expected_magic: [u8; 4],
  expected_ver: u16,
  supported_incompat: u16,
  max_payload_len: usize,
) -> Result<AnyFrameRef<'a>, FrameError> {
  let (raw_hdr, rest) = RawAnyFrameHdr::ref_from_prefix(raw).map_err(|_| FrameError::Truncated)?;
  let expected_hdr_crc = raw_hdr.hdr_crc.get();
  let actual_hdr_crc = crc32c(&raw[..HDR_CRC_COVER]);
  if actual_hdr_crc != expected_hdr_crc {
    return Err(FrameError::HeaderChecksumMismatch {
      expected: expected_hdr_crc,
      actual: actual_hdr_crc,
    });
  }
  let incompat_flags = raw_hdr.incompat_flags.get();
  let allowed = supported_incompat & INCOMPAT_KNOWN_MASK;
  let unknown = incompat_flags & !allowed;
  if unknown != 0 {
    return Err(FrameError::UnknownIncompatFlags(unknown));
  }
  if raw_hdr.comp_and_checksum != 0
    || raw_hdr.enc_alg != 0
    || (incompat_flags
      & (INCOMPAT_COMPRESSED
        | INCOMPAT_ENCRYPTED
        | INCOMPAT_HAS_EXT_HDR
        | INCOMPAT_HAS_TLV_TAIL
        | INCOMPAT_DETACHED_PAYLOAD))
      != 0
  {
    return Err(FrameError::InvalidHeader);
  }
  if raw_hdr.magic != expected_magic {
    return Err(FrameError::MagicMismatch);
  }
  let format_ver = raw_hdr.format_ver.get();
  if format_ver != expected_ver {
    return Err(FrameError::UnsupportedVersion {
      expected: expected_ver,
      actual: format_ver,
    });
  }
  let payload_len =
    usize::try_from(raw_hdr.payload_len.get()).map_err(|_| FrameError::PayloadTooLarge)?;
  if payload_len > max_payload_len {
    return Err(FrameError::PayloadTooLarge);
  }
  if rest.len() < payload_len {
    return Err(FrameError::Truncated);
  }
  if rest.len() > payload_len {
    return Err(FrameError::TrailingBytes);
  }
  let expected_payload_crc = raw_hdr.payload_crc.get();
  let actual_payload_crc = crc32c(rest);
  if actual_payload_crc != expected_payload_crc {
    return Err(FrameError::PayloadChecksumMismatch {
      expected: expected_payload_crc,
      actual: actual_payload_crc,
    });
  }
  let hdr = AnyFrameHdr {
    magic: raw_hdr.magic,
    format_ver,
    comp_and_checksum: raw_hdr.comp_and_checksum,
    enc_alg: raw_hdr.enc_alg,
    compat_flags: raw_hdr.compat_flags.get(),
    incompat_flags,
    payload_len: raw_hdr.payload_len.get(),
    payload_crc: expected_payload_crc,
    hdr_crc: expected_hdr_crc,
  };
  Ok(AnyFrameRef { hdr, payload: rest })
}
