//! `hio_rpc` wire protocol definitions for witness consensus and chunked snapshot streaming.

use std::mem::take;

use memento_hash::NodeId;
use quepaxa_io::{Envelope, Msg, Proposal, Slot, Step, Summary};

use crate::codec::{WireProposal, WireVoterConfig, from_wire_proposal, to_wire_proposal};

/// `hio_rpc` service identifier assigned to witness consensus.
pub const SVC_WITNESS: u32 = 0x30;
/// Unary RPC delivering a serialized `quepaxa_io::Envelope`.
pub const M_ENVELOPE: u32 = 1;
/// Bidirectional flow-controlled RPC streaming a verified snapshot in bounded chunks.
pub const M_SNAP_STREAM: u32 = 2;

/// Status code for malformed or invalid witness RPC requests.
pub const ERR_BAD_REQUEST: u16 = 400;
/// Status code returned when no snapshot satisfies the requested slot.
pub const ERR_NO_SNAPSHOT: u16 = 404;
/// Status code for unexpected witness server errors.
pub const ERR_WITNESS_INTERNAL: u16 = 500;
/// Status code returned when a snapshot request exceeds the configured byte budget.
pub const ERR_SNAPSHOT_BUDGET: u16 = 503;

/// Fixed approximate per-entry framing overhead used when slicing `CatchUpReply` batches.
const CATCHUP_ENTRY_OVERHEAD: usize = 32;

/// Wire representation of `quepaxa_io::Summary`.
#[derive(Debug, Clone, icode::Encode, icode::Decode)]
pub struct WireSummary {
  /// Recorder step after processing the request.
  pub step: u32,
  /// First proposal recorded at `step`.
  pub first: Option<WireProposal>,
  /// Highest proposal recorded at `step - 1`, when adjacent.
  pub prev_agg: Option<WireProposal>,
}

/// Wire representation mirroring all `quepaxa_io::Msg` variants.
#[derive(Debug, Clone, icode::Encode, icode::Decode)]
pub enum WireMsg {
  /// Proposer request asking a recorder to apply `(step, proposal)` to `slot`.
  RecordReq {
    /// Target log slot.
    slot: u64,
    /// Proposer step.
    step: Step,
    /// Voter configuration epoch governing `slot`.
    cfg_epoch: u64,
    /// Proposed value with per-peer priority.
    proposal: WireProposal,
  },
  /// Recorder reply carrying `(step, first, prev_agg)`.
  RecordReply {
    /// Target log slot.
    slot: u64,
    /// Request step this reply answers.
    req_step: Step,
    /// Voter configuration epoch governing `slot`.
    cfg_epoch: u64,
    /// Recorder summary after applying the request.
    summary: WireSummary,
  },
  /// Broadcast confirming the agreed proposal for `slot`.
  Decided {
    /// Decided log slot.
    slot: u64,
    /// Agreed proposal.
    proposal: WireProposal,
  },
  /// Request for decided entries starting at `from_slot`.
  CatchUpReq {
    /// Lowest slot needed by the sender.
    from_slot: u64,
  },
  /// Response carrying missing decided entries or a snapshot pointer.
  CatchUpReply {
    /// Decided `(slot, proposal)` pairs in ascending slot order.
    entry_li: Vec<(u64, WireProposal)>,
    /// Populated when `from_slot` was already compacted away on the sender.
    snap_slot: Option<u64>,
  },
  /// Periodic liveness heartbeat advertising the sender's committed frontier.
  Heartbeat {
    /// Sender node id.
    sender: u64,
    /// Highest contiguously committed slot, if any.
    committed_slot: Option<u64>,
  },
  /// Explicit rejection of a configuration proposal at `rejected_slot` due to active `higher_slot`.
  HigherSlotReject {
    /// Configuration proposal slot rejected by the peer.
    rejected_slot: u64,
    /// Active slot above `rejected_slot` observed on the sender.
    higher_slot: u64,
    /// Voter configuration epoch governing `rejected_slot`.
    cfg_epoch: u64,
  },
}

/// Addressed witness envelope carried by `M_ENVELOPE`.
#[derive(Debug, Clone, icode::Encode, icode::Decode)]
pub struct EnvelopeMsg {
  /// Origin replica identifier.
  pub from: u64,
  /// Destination replica identifier.
  pub to: u64,
  /// Protocol message payload.
  pub msg: WireMsg,
}

/// Acknowledgment returned by `M_ENVELOPE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct EnvelopeAck {
  /// `true` when the envelope was accepted (or safely deduplicated).
  pub ok: bool,
  /// `true` when skipped by RPC or semantic deduplication.
  pub deduplicated: bool,
}

/// Initial request frame opening an `M_SNAP_STREAM` transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct SnapStreamReq {
  /// Requesting replica identifier.
  pub from_node: u64,
  /// Minimum `through_slot` required by the requester.
  pub min_slot: u64,
  /// Preferred maximum chunk payload bytes.
  pub chunk_byte: u32,
  /// Receiver's maximum in-flight snapshot bytes before credit replenishment.
  pub max_inflight_bytes: u32,
}

/// Metadata header sent by the snapshot server before any data chunks.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct SnapStreamMeta {
  /// Inclusive slot covered by this snapshot.
  pub through_slot: u64,
  /// Total snapshot payload size in bytes.
  pub total_bytes: u64,
  /// CRC32 checksum covering the full snapshot payload.
  pub crc32: u32,
  /// Negotiated maximum chunk size in bytes.
  pub chunk_byte: u32,
  /// Committed voter configuration governing slots after `through_slot`, when recorded.
  pub(crate) voter_cfg: Option<WireVoterConfig>,
}

impl SnapStreamMeta {
  /// Creates stream metadata for a single snapshot without a voter reconfiguration header.
  pub const fn new(through_slot: u64, total_bytes: u64, crc32: u32, chunk_byte: u32) -> Self {
    Self {
      through_slot,
      total_bytes,
      crc32,
      chunk_byte,
      voter_cfg: None,
    }
  }
}

/// One sequential snapshot payload chunk.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct SnapChunkMsg {
  /// Zero-based chunk sequence number.
  pub seq: u64,
  /// Byte offset within the snapshot payload.
  pub offset: u64,
  /// Raw chunk payload bytes.
  pub data: Vec<u8>,
}

/// Zero-copy borrowed encoder mirror of [`SnapChunkMsg`].
#[derive(icode::Encode)]
pub(crate) struct SnapChunkSend<'a> {
  pub(crate) seq: u64,
  pub(crate) offset: u64,
  pub(crate) data: &'a [u8],
}

/// Credit grant returning flow-control bytes to the snapshot sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct SnapCreditMsg {
  /// Number of acknowledged bytes freed on the receiver side.
  pub grant_bytes: u32,
}

/// Final integrity trailer confirming snapshot stream completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct SnapEndMsg {
  /// Total bytes transmitted.
  pub total_bytes: u64,
  /// Total chunk frames transmitted.
  pub chunk_cnt: u64,
  /// CRC32 checksum matching `SnapStreamMeta`.
  pub crc32: u32,
}

/// Converts a `quepaxa_io::Envelope` into its `icode` wire representation.
pub fn envelope_to_wire(env: &Envelope) -> EnvelopeMsg {
  let msg = match &env.msg {
    Msg::RecordReq {
      slot,
      step,
      cfg_epoch,
      proposal,
    } => WireMsg::RecordReq {
      slot: slot.0,
      step: *step,
      cfg_epoch: *cfg_epoch,
      proposal: to_wire_proposal(proposal),
    },
    Msg::RecordReply {
      slot,
      req_step,
      cfg_epoch,
      summary,
    } => WireMsg::RecordReply {
      slot: slot.0,
      req_step: *req_step,
      cfg_epoch: *cfg_epoch,
      summary: WireSummary {
        step: summary.step,
        first: summary.first.as_ref().map(to_wire_proposal),
        prev_agg: summary.prev_agg.as_ref().map(to_wire_proposal),
      },
    },
    Msg::Decided { slot, proposal } => WireMsg::Decided {
      slot: slot.0,
      proposal: to_wire_proposal(proposal),
    },
    Msg::CatchUpReq { from_slot } => WireMsg::CatchUpReq {
      from_slot: from_slot.0,
    },
    Msg::CatchUpReply {
      entry_li,
      snap_slot,
    } => WireMsg::CatchUpReply {
      entry_li: entry_li
        .iter()
        .map(|(s, p)| (s.0, to_wire_proposal(p)))
        .collect(),
      snap_slot: snap_slot.map(|s| s.0),
    },
    Msg::Heartbeat {
      sender,
      committed_slot,
    } => WireMsg::Heartbeat {
      sender: sender.0,
      committed_slot: committed_slot.map(|s| s.0),
    },
    Msg::HigherSlotReject {
      rejected_slot,
      higher_slot,
      cfg_epoch,
    } => WireMsg::HigherSlotReject {
      rejected_slot: rejected_slot.0,
      higher_slot: higher_slot.0,
      cfg_epoch: *cfg_epoch,
    },
  };
  EnvelopeMsg {
    from: env.from.0,
    to: env.to.0,
    msg,
  }
}

/// Converts an `icode` wire envelope back into a `quepaxa_io::Envelope`.
pub fn envelope_from_wire(wire: EnvelopeMsg) -> Envelope {
  let msg = match wire.msg {
    WireMsg::RecordReq {
      slot,
      step,
      cfg_epoch,
      proposal,
    } => Msg::RecordReq {
      slot: Slot(slot),
      step,
      cfg_epoch,
      proposal: from_wire_proposal(proposal),
    },
    WireMsg::RecordReply {
      slot,
      req_step,
      cfg_epoch,
      summary,
    } => Msg::RecordReply {
      slot: Slot(slot),
      req_step,
      cfg_epoch,
      summary: Summary {
        step: summary.step,
        first: summary.first.map(from_wire_proposal),
        prev_agg: summary.prev_agg.map(from_wire_proposal),
      },
    },
    WireMsg::Decided { slot, proposal } => Msg::Decided {
      slot: Slot(slot),
      proposal: from_wire_proposal(proposal),
    },
    WireMsg::CatchUpReq { from_slot } => Msg::CatchUpReq {
      from_slot: Slot(from_slot),
    },
    WireMsg::CatchUpReply {
      entry_li,
      snap_slot,
    } => Msg::CatchUpReply {
      entry_li: entry_li
        .into_iter()
        .map(|(s, p)| (Slot(s), from_wire_proposal(p)))
        .collect(),
      snap_slot: snap_slot.map(Slot),
    },
    WireMsg::Heartbeat {
      sender,
      committed_slot,
    } => Msg::Heartbeat {
      sender: NodeId(sender),
      committed_slot: committed_slot.map(Slot),
    },
    WireMsg::HigherSlotReject {
      rejected_slot,
      higher_slot,
      cfg_epoch,
    } => Msg::HigherSlotReject {
      rejected_slot: Slot(rejected_slot),
      higher_slot: Slot(higher_slot),
      cfg_epoch,
    },
  };
  Envelope {
    from: NodeId(wire.from),
    to: NodeId(wire.to),
    msg,
  }
}

/// Estimates serialized byte size of one witness envelope for outbox accounting.
pub(crate) fn approx_envelope_bytes(env: &Envelope) -> usize {
  match &env.msg {
    Msg::RecordReq { proposal, .. } | Msg::Decided { proposal, .. } => {
      CATCHUP_ENTRY_OVERHEAD.saturating_add(proposal.payload.len())
    }
    Msg::RecordReply { summary, .. } => {
      let first = summary.first.as_ref().map_or(0, |p| p.payload.len());
      let prev = summary.prev_agg.as_ref().map_or(0, |p| p.payload.len());
      64_usize.saturating_add(first).saturating_add(prev)
    }
    Msg::CatchUpReply { entry_li, .. } => entry_li.iter().fold(24_usize, |acc, (_, p)| {
      acc
        .saturating_add(CATCHUP_ENTRY_OVERHEAD)
        .saturating_add(p.payload.len())
    }),
    Msg::CatchUpReq { .. } | Msg::Heartbeat { .. } => 24,
    Msg::HigherSlotReject { .. } => CATCHUP_ENTRY_OVERHEAD,
  }
}

/// Splits large `CatchUpReply` envelopes into consecutive batches within `max_batch_bytes`.
///
/// Each emitted batch contains at least one entry so oversized single entries still make progress.
pub fn slice_catchup_envelope(env: Envelope, max_batch_bytes: usize) -> Vec<Envelope> {
  if max_batch_bytes == 0 {
    return vec![env];
  }
  let (from, to, entry_li) = match env.msg {
    Msg::CatchUpReply {
      entry_li,
      snap_slot: None,
    } if !entry_li.is_empty() => (env.from, env.to, entry_li),
    other => {
      return vec![Envelope {
        from: env.from,
        to: env.to,
        msg: other,
      }];
    }
  };

  let mut out = Vec::new();
  let mut cur: Vec<(Slot, Proposal)> = Vec::new();
  let mut cur_bytes = 0_usize;

  for (slot, prop) in entry_li {
    let est = CATCHUP_ENTRY_OVERHEAD.saturating_add(prop.payload.len());
    if !cur.is_empty() && cur_bytes.saturating_add(est) > max_batch_bytes {
      let entry_li = take(&mut cur);
      out.push(Envelope {
        from,
        to,
        msg: Msg::CatchUpReply {
          entry_li,
          snap_slot: None,
        },
      });
      cur_bytes = 0;
    }
    cur_bytes = cur_bytes.saturating_add(est);
    cur.push((slot, prop));
  }

  if !cur.is_empty() {
    out.push(Envelope {
      from,
      to,
      msg: Msg::CatchUpReply {
        entry_li: cur,
        snap_slot: None,
      },
    });
  }
  out
}
