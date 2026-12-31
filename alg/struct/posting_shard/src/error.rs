//! Error types for posting shard encoding, decoding, and intersection.

use core::{error, fmt};

/// Failure returned while encoding, decoding, intersecting, or constructing a posting shard set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardErr {
  /// A shard identifier or encoded payload violates the posting format.
  Corrupt(&'static str),

  /// Shard header carries a codec tag not supported by this build.
  UnsupportedCodec(u8),

  /// Decoded shard contains an offset exceeding the caller-specified maximum.
  OffsetOutOfRange { offset: u64, max_offset: u64 },

  /// Requested operation would exceed the configured shard count budget.
  ShardLimitExceeded { chunk_cnt: u64, max_chunks: usize },
}

impl fmt::Display for ShardErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Corrupt(detail) => write!(f, "corrupt posting shard: {detail}"),
      Self::UnsupportedCodec(codec) => write!(f, "unsupported posting shard codec {codec}"),
      Self::OffsetOutOfRange { offset, max_offset } => {
        write!(f, "posting shard offset {offset} exceeds max {max_offset}")
      }
      Self::ShardLimitExceeded {
        chunk_cnt,
        max_chunks,
      } => write!(
        f,
        "posting shard count {chunk_cnt} exceeds limit {max_chunks}"
      ),
    }
  }
}

impl error::Error for ShardErr {}
