//! Structured errors for consensus, durable log, lease, topology, and routing contracts.

use core::mem::size_of;

use anydb_spi_type::{Epoch, NodeId};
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
  /// Shard ownership lease has expired past its deadline.
  #[error("lease expired")]
  LeaseExpired,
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
