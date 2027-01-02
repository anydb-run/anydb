//! Public configuration, inputs, outputs, and internal persistence buffers for [`crate::Replica`].

use memento_hash::NodeId;

use crate::{
  config::VoterConfig,
  durable::{PersistId, PersistMode, PersistRecord, Snapshot, SnapshotMeta},
  msg::Envelope,
  proposal::{SharedBytes, Slot, ValueKey},
  register::Register,
};

/// Maximum witness group size enforced during configuration validation.
pub const MAX_WITNESS_MEMBER: usize = 15;

/// Maximum slot gap allowed ahead of `next_commit_slot` for pipelined recording.
pub(super) const MAX_PIPELINE_GAP: u64 = 64;

/// Maximum decided entries returned in one `CatchUpReply` batch.
pub(super) const MAX_CATCHUP_REPLY_ENTRIES: usize = 256;

/// Maximum slot gap ahead of `next_commit_slot` accepted from `CatchUpReply`.
pub(super) const MAX_CATCHUP_WINDOW: u64 = MAX_CATCHUP_REPLY_ENTRIES as u64;

/// Fixed reconfiguration activation lag matching the pipeline window (`effective_slot = slot + CFG_LAG`).
pub const CFG_LAG: u64 = MAX_PIPELINE_GAP;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InboundSlotStatus {
  Active,
  Compacted,
  OutOfWindow,
}

/// Configuration for a single witness [`crate::Replica`].
#[derive(Debug, Clone)]
pub struct ConsensusCfg {
  /// Identifier of the local replica.
  pub self_id: NodeId,
  /// Complete witness member list (sorted internally; 1..=15 unique nodes).
  pub member_li: Vec<NodeId>,
  /// Logical ticks between retransmitting unanswered `RecordReq` messages.
  pub retransmit_tick: u64,
  /// Logical ticks between liveness heartbeats.
  pub heartbeat_tick: u64,
  /// Maximum allowed proposal payload length in bytes.
  pub max_payload_byte: usize,
}

/// External event fed into [`crate::Replica::step`].
#[derive(Debug, Clone)]
pub enum Input {
  /// Incoming network envelope from a peer.
  Msg(Envelope),
  /// One discrete scheduler tick.
  Tick,
  /// Local request to replicate an opaque command payload.
  Propose {
    /// Command bytes to replicate.
    payload: Vec<u8>,
  },
  /// Application snapshot fetched from a peer after [`Action::NeedSnapshot`].
  InstallSnapshot(Snapshot),
  /// Pre-verified metadata header for an externally stored snapshot fetched after [`Action::NeedSnapshot`].
  InstallSnapshotMeta(SnapshotMeta),
  /// Durability acknowledgment for an earlier [`Action::Persist`].
  Persisted(PersistId),
  /// Signals that an earlier [`Action::Persist`] failed, permanently fencing the replica.
  StorageFailed,
}

/// Why a locally proposed [`ValueKey`] will not emit a local [`Action::Commit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DropReason {
  /// Another proposal won contention for the target slot.
  Preempted,
  /// A peer snapshot covered the slot before a local decision was observed.
  SnapshotCovered,
  /// The replica fenced itself before completion.
  Fenced,
}

/// External side effect emitted by [`crate::Replica::step`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
  /// Persist `records` according to `mode`, then send `then`, then emit [`Input::Persisted`].
  Persist {
    /// Completion token to report back via [`Input::Persisted`].
    id: PersistId,
    /// Append incremental records or atomically replace prior durable state.
    mode: PersistMode,
    /// Durable records to persist before releasing `then`.
    records: Vec<PersistRecord>,
    /// Outbound envelopes strictly gated on `records` reaching durable storage.
    then: Vec<Envelope>,
  },
  /// Send an addressed message immediately (no new durability required).
  Send(Envelope),
  /// Apply a contiguously decided and persisted slot to the local state machine.
  Commit {
    /// Committed slot index.
    slot: Slot,
    /// Globally unique value key.
    key: ValueKey,
    /// Agreed command payload.
    payload: Vec<u8>,
  },
  /// Advance past an internal gap-fill noop slot without emitting an application payload.
  Skip {
    /// Skipped slot index.
    slot: Slot,
  },
  /// Installed peer snapshot reached durable storage and replaced local state through `through_slot`.
  SnapshotInstalled(Snapshot),
  /// Installed external peer snapshot metadata reached durable storage through `through_slot`.
  SnapshotMetaInstalled(SnapshotMeta),
  /// Committed voter configuration decided at `decided_slot` (`None` when installed via snapshot).
  ConfigChanged {
    /// Log slot where the reconfiguration command was decided, if committed locally via WAL.
    decided_slot: Option<Slot>,
    /// Committed voter configuration taking effect at `effective_slot`.
    cfg: VoterConfig,
  },
  /// Local proposal dropped without emitting [`Action::Commit`].
  Dropped {
    /// Unique key of the local proposal.
    key: ValueKey,
    /// Contended slot, if assigned.
    slot: Option<Slot>,
    /// Reason the proposal will not commit locally.
    reason: DropReason,
  },
  /// Fetch a peer's snapshot covering at least `through` and pass it to [`Input::InstallSnapshot`].
  NeedSnapshot {
    /// Peer holding a newer snapshot.
    peer: NodeId,
    /// Minimum snapshot coverage slot.
    through: Slot,
  },
}

pub(super) struct StepBuf {
  pub(super) dur_rec: Vec<PersistRecord>,
  pub(super) gated_env: Vec<Envelope>,
  pub(super) pre_act: Vec<Action>,
  pub(super) pending_commits: Vec<(Slot, ValueKey, SharedBytes)>,
  pub(super) scheduled_next_commit: u64,
}

impl StepBuf {
  pub(super) fn new(next_commit_slot: u64) -> Self {
    Self {
      dur_rec: Vec::new(),
      gated_env: Vec::new(),
      pre_act: Vec::new(),
      pending_commits: Vec::new(),
      scheduled_next_commit: next_commit_slot,
    }
  }
}

pub(super) enum PersistEffect {
  Incarnation(u64),
  Commits {
    entries: Vec<(Slot, ValueKey, SharedBytes)>,
    new_next_commit: u64,
  },
  Compact {
    through: Slot,
  },
  InstallSnapshot(Snapshot),
  InstallSnapshotMeta(SnapshotMeta),
}

pub(super) struct PendingPersist {
  pub(super) slots: Vec<Slot>,
  pub(super) effects: Vec<PersistEffect>,
  pub(super) parked: Vec<(Slot, Envelope)>,
}

#[derive(Debug, Clone)]
pub(super) struct RegisterEntry {
  pub(super) cfg_epoch: u64,
  pub(super) register: Register,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum DrainState {
  #[default]
  Idle,
  Draining {
    until: u64,
  },
  Cooldown {
    until: u64,
  },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ReconfigStage {
  WaitingCatchup,
  JointInFlight { slot: Slot },
  JointWaitingEffective { effective_slot: Slot },
  JointCommitted,
  FinalizeInFlight { slot: Slot },
  FinalizeWaitingEffective { effective_slot: Slot },
}

#[derive(Debug, Clone)]
pub(super) struct PendingReconfig {
  pub(super) target_li: Vec<NodeId>,
  pub(super) candidate_li: Vec<NodeId>,
  pub(super) auto_finalize: bool,
  pub(super) stage: ReconfigStage,
  pub(super) drain_state: DrainState,
}
