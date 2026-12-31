//! Structured errors for consensus, durable log, lease, topology, and routing contracts.

use core::mem::size_of;

use anydb_spi_type::{Epoch, NodeId, TopoVer};
use thiserror::Error;

/// Error returned by cluster SPI operations, kept within `<= 24` bytes.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum DriverErr {
  /// Driver has self-fenced and refuses further protocol actions.
  #[error("driver fenced")]
  Fenced,
  /// Caller or peer epoch does not match the authoritative monotonic epoch.
  #[error("stale epoch: expected {expected}, actual {actual}")]
  StaleEpoch {
    /// Expected or authoritative fencing epoch.
    expected: Epoch,
    /// Stale epoch supplied by the caller or peer.
    actual: Epoch,
  },
  /// Caller precondition topology version does not match the authoritative version.
  #[error("stale topology version: expected {expected:?}, actual {actual:?}")]
  StaleVer {
    /// Authoritative current topology version.
    expected: TopoVer,
    /// Stale precondition version supplied by the caller.
    actual: TopoVer,
  },
  /// Node is not the active leader or lease owner for the target resource.
  #[error("not leader")]
  NotLeader {
    /// Optional hint pointing at the presumed current leader.
    hint: Option<NodeId>,
  },
  /// Durable WAL contains a truncated or corrupted tail starting at `offset`.
  #[error("torn log at byte offset {offset}")]
  TornLog {
    /// Byte offset where the invalid or truncated frame begins.
    offset: u64,
  },
  /// Required peer or quorum is isolated by a network partition.
  #[error("partitioned from node {0}")]
  Partitioned(NodeId),
  /// Quorum could not be reached for an authoritative operation.
  #[error("quorum unavailable")]
  NoQuorum,
  /// Target node is unknown, not active, or lacks required readiness for routing.
  #[error("node {0} is not routable")]
  NotRoutable(NodeId),
  /// Shard ownership lease has expired past its deadline.
  #[error("lease expired")]
  LeaseExpired,
  /// Shard ownership lease is still active and has not expired yet.
  #[error("active lease not expired")]
  LeaseActive,
  /// Caller supplied an invalid argument, state transition, or malformed key.
  #[error("invalid input: {0}")]
  InvalidInput(Box<str>),
  /// Requested member, lease, route, or snapshot entry does not exist.
  #[error("not found: {0}")]
  NotFound(Box<str>),
  /// Underlying durable storage or simulated power-loss I/O failure.
  #[error("driver io error: {0}")]
  Io(Box<str>),
  /// Unexpected internal failure inside a driver implementation.
  #[error("driver internal error: {0}")]
  Internal(Box<str>),
}

/// Convenience result alias for cluster SPI calls.
pub type DriverResult<T> = Result<T, DriverErr>;

const _: () = assert!(size_of::<DriverErr>() <= 24);
