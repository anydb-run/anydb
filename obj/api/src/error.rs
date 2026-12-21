//! Error definitions for the object storage layer.

use std::io::Error as StdIoError;

use thiserror::Error;

use crate::types::Epoch;

/// Failures produced by object storage operations.
#[derive(Debug, Error)]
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
  /// Stored payload or block failed checksum verification.
  #[error("corrupt object data: expected crc {expected:#x}, actual {actual:#x}")]
  Corrupt {
    /// Checksum recorded in object metadata.
    expected: u32,
    /// Checksum computed from bytes read back.
    actual: u32,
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
