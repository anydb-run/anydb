//! Error types for MementoHash and node ring operations.

use core::result::Result as CoreResult;

use thiserror::Error;

use crate::types::NodeId;

/// Error returned by consistent hashing operations.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Cannot build a hash ring with zero buckets or nodes.
  #[error("hash ring cannot be empty")]
  EmptyRing,
  /// Bin count must be strictly positive.
  #[error("bin count must be greater than zero")]
  InvalidBinCount,
  /// Requested bucket is out of range or already removed.
  #[error("bucket {0} is not active")]
  BucketNotFound(u32),
  /// Cannot remove the last remaining active bucket or node.
  #[error("cannot remove last remaining bucket")]
  CannotRemoveLastBucket,
  /// Node already exists in the ring.
  #[error("duplicate node {0}")]
  DuplicateNode(NodeId),
  /// Node does not exist in the ring.
  #[error("node {0} not found in ring")]
  NodeNotFound(NodeId),
  /// Bucket space exhausted `u32::MAX`.
  #[error("bucket index overflow")]
  BucketOverflow,
  /// Snapshot slot table length or active mask does not match the engine state.
  #[error("invalid snapshot slot {0}")]
  InvalidSnapshotSlot(u32),
  /// Snapshot replacement chain is cyclic, orphaned, truncated, or inconsistent.
  #[error("invalid replacement chain at bucket {0}")]
  InvalidReplacementChain(u32),
}

/// Result alias for consistent hashing operations.
pub type Result<T> = CoreResult<T, Error>;
