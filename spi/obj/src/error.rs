//! Error definitions for the object storage layer.

use core::mem::size_of;
use std::io::Error as StdIoError;

use thiserror::Error;

use crate::{checksum::ChecksumAlg, types::Epoch};

/// Failures produced by object storage operations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ObjErr {
  /// Target object does not exist.
  #[error("object not found")]
  NotFound,
  /// Exclusive insert collided with an existing object.
  #[error("object already exists")]
  AlreadyExists,
  /// Request carried an epoch older than the fenced epoch.
  #[error("stale epoch: expected >= {expected}, actual {actual}")]
  StaleEpoch {
    /// Minimum epoch accepted by the store.
    expected: Epoch,
    /// Epoch presented by the rejected caller.
    actual: Epoch,
  },
  /// Object key violated path validation rules.
  #[error("invalid object key")]
  InvalidKey,
  /// Requested byte range was empty or out of bounds.
  #[error("invalid byte range")]
  InvalidRange,
  /// Request argument violated contract bounds.
  #[error("invalid argument: {0}")]
  InvalidArg(Box<str>),
  /// Small-object unary payload exceeded [`crate::types::MAX_SMALL_OBJ_BYTE`].
  #[error("payload too large: limit {limit} bytes, actual {actual} bytes")]
  PayloadTooLarge {
    /// Maximum allowed unary payload bytes.
    limit: usize,
    /// Actual payload size offered by caller.
    actual: usize,
  },
  /// Wire protocol violation or malformed status encoding.
  #[error("object protocol error: {0}")]
  Protocol(Box<str>),
  /// Streaming operation was cancelled before commit or completion.
  #[error("object operation cancelled")]
  Cancelled,
  /// Stored payload or block failed checksum verification.
  #[error("corrupt object data: expected crc {expected:#x}, actual {actual:#x}")]
  Corrupt {
    /// Checksum recorded in object metadata.
    expected: u32,
    /// Checksum computed from bytes read back.
    actual: u32,
  },
  /// Checksum algorithm tag did not match the expected algorithm.
  #[error("checksum algorithm mismatch: expected {expected}, actual {actual}")]
  ChecksumAlgMismatch {
    /// Algorithm required by the reader or wire contract.
    expected: ChecksumAlg,
    /// Algorithm tag carried by the payload or metadata.
    actual: ChecksumAlg,
  },
  /// Encoded checksum algorithm tag is unknown or reserved.
  #[error("unknown checksum algorithm tag: {tag}")]
  UnknownChecksumAlg {
    /// Unrecognized algorithm tag byte.
    tag: u8,
  },
  /// Underlying filesystem or network I/O error.
  #[error("object io error: {0}")]
  Io(#[from] Box<StdIoError>),
  /// Backend-specific failure message.
  #[error("object backend error: {0}")]
  Backend(Box<str>),
}

/// Convenience result alias for object storage calls.
pub type ObjResult<T> = Result<T, ObjErr>;

const _: () = assert!(size_of::<ObjErr>() <= 24);
