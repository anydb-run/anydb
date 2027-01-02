//! Error types for `AnyFrame v1` encoding and decoding.

use core::{error, fmt, mem::size_of};

/// Errors produced when building, verifying, or decoding an `AnyFrame v1` envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
  /// Input slice is shorter than the 24-byte header or declared `payload_len`.
  Truncated,
  /// Trailing bytes remain after the declared `24 + payload_len` frame boundary.
  TrailingBytes,
  /// Header CRC32C over bytes `0..20` failed O(1) verification.
  HeaderChecksumMismatch,
  /// Payload CRC32C verification failed.
  PayloadChecksumMismatch,
  /// Frame magic bytes did not match the caller's expected domain tag.
  MagicMismatch,
  /// Unknown or unsupported `incompat_flags` bit(s) set in the header.
  UnknownIncompatFlags(u16),
  /// Unsupported checksum algorithm nibble in `comp_and_checksum`.
  UnsupportedChecksumAlg(u8),
  /// Unsupported compression algorithm nibble in `comp_and_checksum`.
  UnsupportedCompAlg(u8),
  /// Unsupported encryption algorithm nibble in `enc_alg`.
  UnsupportedEncAlg(u8),
  /// Header flag and algorithm fields violate structural invariants.
  InvalidHeader,
  /// Declared `payload_len` exceeds caller-configured safety limit.
  PayloadTooLarge {
    /// Declared payload byte length in header.
    len: u32,
    /// Caller-enforced maximum payload byte limit.
    max: usize,
  },
  /// Inline frame decoder encountered a frame marked `DETACHED_PAYLOAD`.
  DetachedPayload,
  /// Caller-supplied output slice is smaller than `24 + payload.len()`.
  OutputTooSmall,
  /// Payload length exceeds `u32::MAX`.
  LengthOverflow,
}

const _: () = assert!(size_of::<Error>() <= 24);

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Truncated => f.write_str("anyframe buffer is truncated"),
      Self::TrailingBytes => f.write_str("trailing bytes after anyframe payload"),
      Self::HeaderChecksumMismatch => f.write_str("anyframe header crc32c mismatch"),
      Self::PayloadChecksumMismatch => f.write_str("anyframe payload crc32c mismatch"),
      Self::MagicMismatch => f.write_str("anyframe magic mismatch"),
      Self::UnknownIncompatFlags(bits) => {
        write!(f, "unsupported anyframe incompat_flags: 0x{bits:04x}")
      }
      Self::UnsupportedChecksumAlg(alg) => {
        write!(f, "unsupported anyframe checksum algorithm: {alg}")
      }
      Self::UnsupportedCompAlg(alg) => {
        write!(f, "unsupported anyframe compression algorithm: {alg}")
      }
      Self::UnsupportedEncAlg(alg) => {
        write!(f, "unsupported anyframe encryption algorithm: {alg}")
      }
      Self::InvalidHeader => f.write_str("invalid anyframe header invariants"),
      Self::PayloadTooLarge { len, max } => {
        write!(f, "anyframe payload_len {len} exceeds limit {max}")
      }
      Self::DetachedPayload => f.write_str("anyframe payload is detached"),
      Self::OutputTooSmall => f.write_str("output slice too small for anyframe"),
      Self::LengthOverflow => f.write_str("anyframe payload length exceeds u32::MAX"),
    }
  }
}

impl error::Error for Error {}
