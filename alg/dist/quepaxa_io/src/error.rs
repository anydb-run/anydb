//! Error types for the Sans-IO QuePaxa consensus engine.

use memento_hash::NodeId;
use thiserror::Error;

use crate::proposal::Slot;

/// Error returned by [`crate::Replica`].
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum ConsensusErr {
  /// Member list is empty, exceeds the maximum witness size, contains duplicates, or omits `self_id`.
  #[error("invalid witness member set")]
  InvalidMemberSet,
  /// Configuration parameters such as tick intervals or payload cap are invalid.
  #[error("invalid consensus configuration")]
  InvalidConfig,
  /// Replica is fenced and refuses further state transitions.
  #[error("replica is fenced")]
  Fenced,
  /// Sender or target is not a member of the witness group.
  #[error("node {0} is not a witness member")]
  NotMember(NodeId),
  /// Proposed payload exceeds the configured byte cap.
  #[error("payload length {len} exceeds max {max}")]
  PayloadTooLarge {
    /// Actual payload byte length.
    len: usize,
    /// Maximum allowed payload byte length.
    max: usize,
  },
  /// Snapshot does not advance past the locally committed frontier.
  #[error("snapshot through {snap_slot} is stale relative to local {local_slot}")]
  StaleSnapshot {
    /// Slot covered by the snapshot.
    snap_slot: Slot,
    /// Local next commit slot.
    local_slot: Slot,
  },
  /// Requested compaction slot has not been committed yet.
  #[error("cannot compact uncommitted slot {slot} at frontier {next_commit}")]
  UncommittedCompact {
    /// Requested compaction slot.
    slot: Slot,
    /// Next slot yet to be committed locally.
    next_commit: Slot,
  },
  /// Snapshot Castagnoli CRC32C checksum verification failed.
  #[error("snapshot checksum verification failed")]
  CorruptSnapshot,
  /// Checkpoint metadata snapshot frontier disagrees with embedded snapshot record.
  #[error("checkpoint meta snap_through {meta_through:?} mismatches snapshot {snap_through:?}")]
  SnapshotMetaMismatch {
    /// Snapshot frontier recorded in checkpoint metadata.
    meta_through: Option<Slot>,
    /// Snapshot frontier recorded in snapshot payload.
    snap_through: Option<Slot>,
  },
  /// Persisted witness member set does not match the configured member list.
  #[error("persisted witness member set does not match configuration")]
  MemberMismatch,
  /// Local replica is not a voting member in the active configuration.
  #[error("node {0} is not a voting witness member")]
  NotVoter(NodeId),
  /// Another witness membership reconfiguration is currently in progress.
  #[error("witness reconfiguration already in progress")]
  ReconfigInProgress,
  /// Candidate member has not caught up to the required committed frontier.
  #[error("candidate {0} has not caught up to required frontier")]
  CatchupIncomplete(NodeId),
  /// Requested membership reconfiguration is invalid for the current phase.
  #[error("invalid witness reconfiguration: {0}")]
  InvalidReconfig(&'static str),
  /// Local uncommitted pipeline reached the active slot window cap.
  #[error("proposal pipeline full at slot {slot:?} (next_commit {next_commit:?})")]
  PipelineFull {
    /// Proposed slot exceeding the active pipeline limit.
    slot: Slot,
    /// Local next commit slot at rejection time.
    next_commit: Slot,
  },
  /// Same `ValueKey` observed with conflicting payload bytes.
  #[error("conflicting payload bytes for value key {0:?}")]
  PayloadConflict(crate::proposal::ValueKey),
}

/// Result alias for consensus engine operations.
pub type ConsensusResult<T> = Result<T, ConsensusErr>;
