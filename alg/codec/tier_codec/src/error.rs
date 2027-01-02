//! Error definitions for `tier_codec`.

use core::mem::size_of;

use thiserror::Error;

/// Errors produced during tiered compression, entropy probing, or decompression.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum CodecError {
  /// Frame declared `raw_len` exceeding the configured `max_frame_raw_bytes` limit.
  #[error("raw length {raw_len} exceeds decompression limit {max_raw_bytes}")]
  RawLenExceeded {
    /// Declared uncompressed payload length.
    raw_len: usize,
    /// Configured upper bound preventing decompression bombs.
    max_raw_bytes: usize,
  },
  /// Decompressed byte length did not match the expected `raw_len`.
  #[error("decompressed length mismatch: expected {expected}, actual {actual}")]
  DecompressLenMismatch {
    /// Expected uncompressed byte count.
    expected: usize,
    /// Actual byte count produced by the decoder.
    actual: usize,
  },
  /// Compressed input bytes were malformed, truncated, or failed verification.
  #[error("corrupt or truncated compressed frame")]
  CorruptInput,
  /// Caller-supplied output slice was smaller than required.
  #[error("output buffer too small")]
  OutputTooSmall,
  /// Requested row index was outside the decoded column block.
  #[error("row index {row_idx} out of range for {row_cnt} rows")]
  RowIndexOutOfRange {
    /// Requested zero-based row index.
    row_idx: usize,
    /// Number of rows stored in the column block.
    row_cnt: usize,
  },
  /// Unsupported or out-of-range compression level.
  #[error("invalid compression level: {0}")]
  InvalidLevel(i32),
  /// Unsupported window log setting for Zstandard decoding.
  #[error("invalid window log: {0}")]
  InvalidWindowLog(u8),
  /// Solid sub-block or dictionary-compressed frame requires shared dictionary `dict_id`.
  #[error("missing shared dictionary id {0}")]
  DictRequired(u32),
  /// Dictionary bytes or identifier rejected by Zstandard.
  #[error("invalid or mismatched shared dictionary")]
  InvalidDict,
  /// Unknown wire codec tag byte.
  #[error("unknown codec tag: {0}")]
  UnknownCodecTag(u8),
  /// Thread-local codec is already borrowed re-entrantly or unavailable during teardown.
  #[error("thread-local codec is busy or unavailable")]
  CodecBusy,
  /// Underlying `AnyFrame v1` envelope validation or framing failed.
  #[error(transparent)]
  Frame(#[from] anyframe::Error),
}

const _: () = assert!(size_of::<CodecError>() <= 24);
