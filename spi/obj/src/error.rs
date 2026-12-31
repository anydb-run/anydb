//! Error definitions for the object storage layer.

use core::mem::size_of;
use std::io::Error as StdIoError;

use anydb_spi_type::Epoch;
use thiserror::Error;

use crate::checksum::ChecksumAlg;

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
  /// Optimistic compare-and-swap version precondition failed.
  #[error("version conflict: expected {expected}, actual {actual}")]
  VersionConflict {
    /// Expected object version (`0` when expecting absence).
    expected: u64,
    /// Actual object version observed in the store (`0` when absent).
    actual: u64,
  },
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
  /// Operation was cancelled before completion.
  ///
  /// For durable writes this is an undetermined outcome: the mutation may already have
  /// committed, so callers must not treat it as definitely unapplied or blindly retry
  /// non-idempotent writes.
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
  /// Quorum could not be reached for the replicated operation.
  #[error("quorum unavailable: {0}")]
  QuorumUnavailable(&'static str),
  /// An unresolved prepared write or slot clear retry blocked resolution.
  #[error("unresolved prepare conflict: {0}")]
  UnresolvedPrepare(&'static str),
  /// Remote RPC peer is draining and rejecting new requests.
  #[error("rpc peer draining")]
  PeerDraining,
  /// Remote RPC connection closed or transport failed before completion.
  #[error("rpc transport error: {0}")]
  RpcTransport(Box<str>),
  /// Remote RPC timed out or peer reported overload before completion.
  #[error("rpc transient error: {0}")]
  RpcTransient(&'static str),
  /// Backend-specific failure message.
  #[error("object backend error: {0}")]
  Backend(Box<str>),
}

impl ObjErr {
  /// Returns `true` when this error represents a retryable concurrency conflict,
  /// unresolved prepare state, or temporary quorum unavailability.
  #[inline]
  pub const fn is_transient_conflict(&self) -> bool {
    matches!(
      self,
      Self::AlreadyExists
        | Self::VersionConflict { .. }
        | Self::QuorumUnavailable(_)
        | Self::UnresolvedPrepare(_)
    )
  }

  /// Returns `true` only for transient I/O, transport, or availability error variants.
  ///
  /// Deterministic errors (`Backend`, `StaleEpoch`, `Corrupt`, `InvalidKey`, `InvalidArg`,
  /// `AlreadyExists`, `VersionConflict`, `NotFound`, `Cancelled`, `Protocol`) never retry.
  #[inline]
  pub const fn is_retryable(&self) -> bool {
    matches!(
      self,
      Self::Io(_)
        | Self::PeerDraining
        | Self::RpcTransport(_)
        | Self::RpcTransient(_)
        | Self::QuorumUnavailable(_)
        | Self::UnresolvedPrepare(_)
    )
  }
}

/// Convenience result alias for object storage calls.
pub type ObjResult<T> = Result<T, ObjErr>;

const _: () = assert!(size_of::<ObjErr>() <= 24);

/// Failures produced by asynchronous storage volume I/O and capacity management.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum VolErr {
  /// Offset or transfer length violated the volume's required alignment.
  #[error("unaligned volume access at offset {offset} (align {align})")]
  Unaligned {
    /// Byte offset passed to the volume operation.
    offset: u64,
    /// Required alignment in bytes.
    align: u32,
  },
  /// Byte range `[offset, offset + len)` exceeded current volume capacity.
  #[error("volume out of bounds: end {end} exceeds capacity {capacity}")]
  OutOfBounds {
    /// Exclusive end byte offset of the requested transfer.
    end: u64,
    /// Current usable volume capacity in bytes.
    capacity: u64,
  },
  /// Underlying operating system or block device I/O error.
  #[error("volume io error: {0}")]
  Io(#[from] Box<StdIoError>),
  /// Requested operation is unsupported on this volume backend.
  #[error("unsupported volume operation: {0}")]
  Unsupported(Box<str>),
  /// Backend-specific volume failure message.
  #[error("volume backend error: {0}")]
  Backend(Box<str>),
}

/// Convenience result alias for storage volume calls.
pub type VolResult<T> = Result<T, VolErr>;

const _: () = assert!(size_of::<VolErr>() <= 24);
