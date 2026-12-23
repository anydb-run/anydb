//! Error types for cluster routing and retry coordination.

use anydb_cluster_topo::TopoErr;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use memento_hash::Error as HashErr;
use thiserror::Error;

/// Error returned by [`crate::ClusterRouter`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RouteErr {
  /// No active data-ready nodes remain in the topology view to serve default routes.
  #[error("no active node available for routing")]
  NoActiveNode,
  /// Authoritative override points to an unknown, non-active, or unready node.
  #[error("target node {0} is not routable")]
  NotRoutable(NodeId),
  /// Configured virtual shard count must be strictly positive.
  #[error("shard count must be greater than zero")]
  InvalidShardCount,
  /// Colocated shard key header (`b's' || u8(len) || shard`) is malformed or truncated.
  #[error("invalid colocation key")]
  InvalidColocationKey,
  /// Target node rejected the request because its shard ownership epoch changed.
  #[error("stale epoch for {shard}, expected {expected}")]
  StaleEpoch {
    /// Shard whose owner or epoch changed.
    shard: ShardId,
    /// Newer epoch reported by the responder.
    expected: Epoch,
    /// Optional new owner hint returned alongside the error.
    hint_owner: Option<NodeId>,
  },
  /// Retry budget exhausted while chasing concurrent shard ownership changes.
  #[error("route retry exhausted for {shard} after {attempt} attempts")]
  RetryExhausted {
    /// Shard being routed.
    shard: ShardId,
    /// Number of attempts executed.
    attempt: u32,
  },
  /// Underlying topology view error.
  #[error(transparent)]
  Topo(#[from] TopoErr),
  /// Underlying consistent hashing error.
  #[error(transparent)]
  Hash(#[from] HashErr),
  /// Non-retryable RPC or execution failure surfaced by the caller.
  #[error("route execution failed: {0}")]
  Transport(Box<str>),
}

/// Result alias for cluster routing operations.
pub type RouteResult<T> = Result<T, RouteErr>;
