//! Error types for cluster routing and retry coordination.

use core::mem::size_of;

use anydb_cluster_topo::TopoErr;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use memento_hash::Error as HashErr;
use thiserror::Error;

/// Structured transport failure kind carried by [`RouteErr::Transport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
  /// A call or route budget expired.
  Timeout,
  /// No peer client pool is registered for the routed owner.
  PeerMissing,
  /// The registered peer client pool has no open `DATA` path.
  PeerClosed,
  /// The RPC connection closed before completion.
  ConnectionClosed,
  /// The remote server generation is draining.
  Draining,
  /// The peer stream-credit or admission window is saturated.
  Overloaded,
  /// Lower-level or non-canonical transport failure.
  Other,
}

impl TransportKind {
  /// Returns `true` when the kind must refresh topology and retry the call.
  pub const fn is_transient_peer(self) -> bool {
    match self {
      Self::Timeout | Self::Overloaded => false,
      Self::PeerMissing
      | Self::PeerClosed
      | Self::ConnectionClosed
      | Self::Draining
      | Self::Other => true,
    }
  }
}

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
  #[error("route execution failed: {detail}")]
  Transport {
    /// Structured transport failure kind.
    kind: TransportKind,
    /// Human-readable transport failure detail.
    detail: Box<str>,
  },
}

/// Result alias for cluster routing operations.
pub type RouteResult<T> = Result<T, RouteErr>;

const _: () = assert!(size_of::<RouteErr>() <= 96);
