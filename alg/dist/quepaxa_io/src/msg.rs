//! Network messages and envelopes for the Sans-IO consensus engine.

use memento_hash::NodeId;

use crate::{
  proposal::{Proposal, Slot, Step},
  register::Summary,
};

/// Protocol message exchanged between witness replicas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Msg {
  /// Proposer request asking a recorder to apply `(step, proposal)` to `slot`.
  RecordReq {
    /// Target log slot.
    slot: Slot,
    /// Proposer step.
    step: Step,
    /// Voter configuration epoch governing `slot`.
    cfg_epoch: u64,
    /// Local proposer replica incarnation (`UR1_01`).
    req_incarnation: u64,
    /// Proposed value with per-peer priority.
    proposal: Proposal,
  },
  /// Recorder reply carrying `(step, first, prev_agg)`.
  RecordReply {
    /// Target log slot.
    slot: Slot,
    /// Request step this reply answers.
    req_step: Step,
    /// Voter configuration epoch governing `slot`.
    cfg_epoch: u64,
    /// Echoed proposer replica incarnation from `RecordReq` (`UR1_01`).
    req_incarnation: u64,
    /// Recorder summary after applying the request.
    summary: Summary,
  },
  /// Broadcast confirming the agreed proposal for `slot`.
  ///
  /// The payload travels key-only: `proposal.payload` stays empty so one broadcast
  /// performs zero full-payload copies. Receivers resolve the bytes through
  /// [`crate::DecidedKey`] against local state and request catch-up when unknown.
  Decided {
    /// Decided log slot.
    slot: Slot,
    /// Agreed proposal; an empty `payload` marks a key-only notification.
    proposal: Proposal,
  },
  /// Request for decided entries starting at `from_slot`.
  CatchUpReq {
    /// Lowest slot needed by the sender.
    from_slot: Slot,
  },
  /// Response carrying missing decided entries or a snapshot pointer.
  CatchUpReply {
    /// Decided `(slot, proposal)` pairs in ascending slot order.
    entry_li: Vec<(Slot, Proposal)>,
    /// Populated when `from_slot` was already compacted away on the sender.
    snap_slot: Option<Slot>,
  },
  /// Periodic liveness heartbeat advertising the sender's committed frontier.
  Heartbeat {
    /// Sender node id.
    sender: NodeId,
    /// Highest contiguously committed slot, if any.
    committed_slot: Option<Slot>,
  },
  /// Slotless linearizable read-barrier probe broadcast to voter peers.
  ReadReq {
    /// Unique read barrier identifier allocated by the coordinator.
    read_id: u64,
    /// Coordinator's startup incarnation when this read barrier was created.
    reader_incarnation: u64,
    /// Coordinator's current `next_commit_slot` watermark at barrier creation.
    min_committed: Slot,
    /// Coordinator's committed configuration epoch when the barrier started.
    cfg_epoch: u64,
  },
  /// Slotless read-barrier response carrying a voter's high-water slot frontier.
  ReadReply {
    /// Matching read barrier identifier from [`Msg::ReadReq`].
    read_id: u64,
    /// Echoed coordinator startup incarnation from [`Msg::ReadReq`].
    reader_incarnation: u64,
    /// Responder's local high-water mark (`max(next_commit_slot, max_known_slot + 1)`).
    high_water: Slot,
  },
}

/// Addressed consensus message produced or consumed by [`crate::Replica`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
  /// Origin replica.
  pub from: NodeId,
  /// Destination replica.
  pub to: NodeId,
  /// Message payload.
  pub msg: Msg,
}
