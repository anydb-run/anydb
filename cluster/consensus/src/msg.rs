//! Network messages and envelopes for the Sans-IO consensus engine.

use anydb_cluster_hash::NodeId;

use crate::proposal::{Proposal, Slot, Step};
use crate::register::Summary;

/// Protocol message exchanged between witness replicas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Msg {
  /// Proposer request asking a recorder to apply `(step, proposal)` to `slot`.
  RecordReq {
    /// Target log slot.
    slot: Slot,
    /// Proposer step.
    step: Step,
    /// Proposed value with per-peer priority.
    proposal: Proposal,
  },
  /// Recorder reply carrying `(step, first, prev_agg)`.
  RecordReply {
    /// Target log slot.
    slot: Slot,
    /// Request step this reply answers.
    req_step: Step,
    /// Recorder summary after applying the request.
    summary: Summary,
  },
  /// Broadcast confirming the agreed proposal for `slot`.
  Decided {
    /// Decided log slot.
    slot: Slot,
    /// Agreed proposal.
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
