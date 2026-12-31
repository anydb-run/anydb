//! Structured errors for durable QuePaxa witness driver operations.

use quepaxa_io::ConsensusErr;
use thiserror::Error;

/// Error returned by durable log storage, frame codec, or consensus driver steps.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DriverErr {
  /// Filesystem or simulated storage I/O failure.
  #[error("witness durable io error: {0}")]
  Io(Box<str>),
  /// Wire encoding or decoding failure.
  #[error("witness record codec error: {0}")]
  Codec(Box<str>),
  /// Corrupted frame magic, version, length, or CRC32 checksum.
  #[error("witness corrupt record: {0}")]
  CorruptRecord(Box<str>),
  /// Snapshot CRC32 verification failed.
  #[error("witness corrupt snapshot")]
  CorruptSnapshot,
  /// Error reported by the underlying `quepaxa_io` state machine.
  #[error("witness consensus error: {0}")]
  Consensus(#[from] ConsensusErr),
  /// Driver observed an invalid state transition.
  #[error("witness invalid state: {0}")]
  InvalidState(Box<str>),
  /// RPC transport or protocol failure.
  #[error("witness rpc error: {0}")]
  Rpc(Box<str>),
  /// Peer does not hold a snapshot covering the requested slot.
  #[error("witness peer has no covering snapshot")]
  NoSnapshot,
  /// Snapshot chunk or stream exceeds configured byte budget.
  #[error("witness snapshot chunk exceeds configured byte budget")]
  SnapshotBudgetExceeded,
  /// Witness node has been shut down.
  #[error("witness node closed")]
  Closed,
  /// Quorum did not confirm the requested operation before its deadline.
  #[error("witness quorum not reached")]
  NoQuorum,
}

/// Convenience result alias for witness driver operations.
pub type DriverResult<T> = Result<T, DriverErr>;
