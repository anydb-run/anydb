//! Per-core QuePaxa consensus state-machine service contract.

use core::future::Future;

use anydb_spi_type::NodeId;

use crate::error::DriverResult;

/// Monotonic consensus log slot index starting at `0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Slot(pub u64);

/// Globally unique identity assigned to a locally admitted proposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ValueKey {
  /// Cluster node that originated the proposal.
  pub origin: NodeId,
  /// Monotonically increasing instance incarnation at `origin`.
  pub incarnation: u64,
  /// Strictly increasing sequence number within `(origin, incarnation)`.
  pub seq: u64,
}

/// Contiguously decided log entry ready to apply to the upper state machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedEntry {
  /// Committed log slot index.
  pub slot: Slot,
  /// Globally unique proposal identity.
  pub key: ValueKey,
  /// Agreed command payload bytes.
  pub payload: Vec<u8>,
}

/// Reason a locally admitted proposal was dropped without local commit emission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DropReason {
  /// Another proposal won contention for the slot.
  Preempted,
  /// A peer snapshot covered the slot before local commit observation.
  SnapshotCovered,
  /// The consensus driver permanently fenced itself (for example on storage failure).
  Fenced,
}

/// Ordered state-machine output produced by a [`ConsensusDriver`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsensusEvent {
  /// Next contiguous slot decided by quorum and durably recorded.
  Commit(CommittedEntry),
  /// Committed cluster configuration slot (non-business metadata slot).
  ConfigChanged {
    /// Committed log slot index of the configuration entry.
    slot: Slot,
  },
  /// Committed internal gap-fill noop slot skipped without upper state-machine payload.
  Skip {
    /// Committed log slot index of the skipped noop entry.
    slot: Slot,
  },
  /// Installed peer snapshot covering log entries through `through` (inclusive).
  Snapshot {
    /// Highest log slot covered by `state_byte`.
    through: Slot,
    /// Full serialized state-machine snapshot bytes.
    state_byte: Vec<u8>,
  },
  /// Locally admitted proposal that did not win a slot or was fenced.
  ProposalDropped {
    /// Unique key returned by [`ConsensusDriver::propose`].
    key: ValueKey,
    /// Slot where the proposal contended, if assigned.
    slot: Option<Slot>,
    /// Why the proposal will not emit a local commit.
    reason: DropReason,
  },
}

/// Result of locally admitting a proposal into the consensus state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProposalTicket {
  /// Globally unique proposal identity.
  pub key: ValueKey,
  /// Initial log slot assigned for contention.
  pub slot: Slot,
}

/// Per-core `!Send` QuePaxa consensus state-machine contract.
pub trait ConsensusDriver {
  /// Admits `payload` locally, returning its [`ProposalTicket`] once persisted.
  ///
  /// Admission does not wait for quorum commit; committed entries, snapshots,
  /// and preemption outcomes are consumed via [`ConsensusDriver::drain_events`].
  fn propose(&mut self, payload: &[u8]) -> impl Future<Output = DriverResult<ProposalTicket>>;

  /// Drains ordered commits, installed snapshots, and dropped-proposal events.
  fn drain_events(&mut self) -> Vec<ConsensusEvent>;

  /// Returns the highest contiguously committed and durably recorded slot, or `None` when empty.
  fn committed_slot(&self) -> Option<Slot>;

  /// Persists a compacted state-machine snapshot through `through` (inclusive).
  fn compact_through(
    &mut self,
    through: Slot,
    state_byte: &[u8],
  ) -> impl Future<Output = DriverResult<()>>;

  /// Permanently transitions the driver into fail-stop fenced mode.
  fn fence(&mut self);

  /// Returns `true` when the driver has permanently self-fenced.
  fn is_fenced(&self) -> bool;
}
