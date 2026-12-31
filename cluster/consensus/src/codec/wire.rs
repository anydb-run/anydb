//! Zero-copy borrowed wire views and `icode` record representations for consensus WAL frames.

use memento_hash::NodeId;
use quepaxa_io::{
  PersistRecord, Proposal, Register, Slot, Snapshot, SnapshotMeta, ValueKey, VoterConfig,
  VoterPhase,
};

use crate::error::{DriverErr, DriverResult};

/// Wire representation of a globally unique consensus value identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireValueKey {
  /// Origin replica identifier.
  pub origin: u64,
  /// Monotonically increasing instance incarnation at `origin`.
  pub incarnation: u64,
  /// Sequence number assigned by the origin replica.
  pub seq: u64,
}

/// Wire representation of a priority-ordered consensus proposal.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireProposal {
  /// Priority assigned for the current consensus step.
  pub priority: u64,
  /// Globally unique value identifier.
  pub key: WireValueKey,
  /// Opaque proposal payload bytes.
  pub payload: Vec<u8>,
}

#[derive(icode::Encode)]
pub(super) struct WireProposalRef<'a> {
  priority: u64,
  key: WireValueKey,
  payload: &'a [u8],
}

impl<'a> From<&'a Proposal> for WireProposalRef<'a> {
  #[inline]
  fn from(p: &'a Proposal) -> Self {
    Self {
      priority: p.priority,
      key: WireValueKey {
        origin: p.key.origin.0,
        incarnation: p.key.incarnation,
        seq: p.key.seq,
      },
      payload: p.payload.as_slice(),
    }
  }
}

#[derive(icode::Encode)]
pub(super) enum WireRegSlotRef<'a> {
  None,
  Value(WireProposalRef<'a>),
  SameAsFirst,
  SameAsAgg,
}

#[derive(Default, icode::Decode)]
pub(super) enum WireRegSlot {
  #[default]
  None,
  Value(WireProposal),
  SameAsFirst,
  SameAsAgg,
}

#[derive(icode::Encode)]
pub(super) struct WireRegisterRef<'a> {
  step: u32,
  first: Option<WireProposalRef<'a>>,
  agg: WireRegSlotRef<'a>,
  prev_agg: WireRegSlotRef<'a>,
}

#[derive(Default, icode::Decode)]
#[icode(default)]
pub(super) struct WireRegister {
  step: u32,
  first: Option<WireProposal>,
  agg: WireRegSlot,
  prev_agg: WireRegSlot,
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(crate) enum WireVoterPhase {
  Single { voter_li: Vec<u64> },
  Joint { old_li: Vec<u64>, new_li: Vec<u64> },
}

impl Default for WireVoterPhase {
  #[inline]
  fn default() -> Self {
    Self::Single {
      voter_li: Vec::new(),
    }
  }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub(crate) struct WireVoterConfig {
  cfg_epoch: u64,
  effective_slot: u64,
  phase: WireVoterPhase,
}

pub(crate) fn to_wire_voter_cfg(vc: &VoterConfig) -> WireVoterConfig {
  let phase = match &vc.phase {
    VoterPhase::Single { voter_li } => WireVoterPhase::Single {
      voter_li: voter_li.iter().map(|n| n.0).collect(),
    },
    VoterPhase::Joint { old_li, new_li } => WireVoterPhase::Joint {
      old_li: old_li.iter().map(|n| n.0).collect(),
      new_li: new_li.iter().map(|n| n.0).collect(),
    },
  };
  WireVoterConfig {
    cfg_epoch: vc.cfg_epoch,
    effective_slot: vc.effective_slot.0,
    phase,
  }
}

pub(crate) fn from_wire_voter_cfg(w: WireVoterConfig) -> DriverResult<VoterConfig> {
  let phase = match w.phase {
    WireVoterPhase::Single { voter_li } => VoterPhase::Single {
      voter_li: voter_li.into_iter().map(NodeId).collect(),
    },
    WireVoterPhase::Joint { old_li, new_li } => VoterPhase::Joint {
      old_li: old_li.into_iter().map(NodeId).collect(),
      new_li: new_li.into_iter().map(NodeId).collect(),
    },
  };
  let vc = VoterConfig {
    cfg_epoch: w.cfg_epoch,
    effective_slot: Slot(w.effective_slot),
    phase,
  };
  vc.validate()
    .map_err(|_| DriverErr::CorruptRecord("invalid voter configuration".into()))?;
  Ok(vc)
}

#[derive(icode::Encode)]
pub(super) struct WireSnapshotRef<'a> {
  through_slot: u64,
  state_byte: &'a [u8],
  crc32: u32,
  voter_cfg: Option<WireVoterConfig>,
  pending_cfg: Option<WireVoterConfig>,
  origin_watermarks: Vec<(u64, u64, u64)>,
}

#[derive(Default, icode::Decode)]
#[icode(default)]
pub(super) struct WireSnapshot {
  through_slot: u64,
  state_byte: Vec<u8>,
  crc32: u32,
  voter_cfg: Option<WireVoterConfig>,
  pending_cfg: Option<WireVoterConfig>,
  origin_watermarks: Vec<(u64, u64, u64)>,
}

#[derive(Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub(super) struct WireSnapshotMeta {
  through_slot: u64,
  total_bytes: u64,
  crc32: u32,
  voter_cfg: Option<WireVoterConfig>,
  pending_cfg: Option<WireVoterConfig>,
  origin_watermarks: Vec<(u64, u64, u64)>,
}

#[derive(icode::Encode)]
pub(super) enum WireRecordRef<'a> {
  Register {
    slot: u64,
    cfg_epoch: u64,
    register: WireRegisterRef<'a>,
  },
  Decided {
    slot: u64,
    proposal: WireProposalRef<'a>,
  },
  CommitFrontier {
    next_commit_slot: u64,
  },
  Seq {
    next_seq: u64,
  },
  Incarnation {
    incarnation: u64,
  },
  Snapshot(WireSnapshotRef<'a>),
  Meta {
    member_li: Vec<u64>,
    tick_now: u64,
    next_seq: u64,
    next_commit_slot: u64,
    snap_through: Option<u64>,
    voter_cfg: Option<WireVoterConfig>,
  },
  SnapshotMeta(WireSnapshotMeta),
}

#[derive(icode::Decode)]
pub(super) enum WireRecord {
  Register {
    slot: u64,
    cfg_epoch: u64,
    register: WireRegister,
  },
  Decided {
    slot: u64,
    proposal: WireProposal,
  },
  CommitFrontier {
    next_commit_slot: u64,
  },
  Seq {
    next_seq: u64,
  },
  Incarnation {
    incarnation: u64,
  },
  Snapshot(WireSnapshot),
  Meta {
    member_li: Vec<u64>,
    tick_now: u64,
    next_seq: u64,
    next_commit_slot: u64,
    snap_through: Option<u64>,
    voter_cfg: Option<WireVoterConfig>,
  },
  SnapshotMeta(WireSnapshotMeta),
}

pub(crate) fn to_wire_proposal(p: &Proposal) -> WireProposal {
  WireProposal {
    priority: p.priority,
    key: WireValueKey {
      origin: p.key.origin.0,
      incarnation: p.key.incarnation,
      seq: p.key.seq,
    },
    payload: p.payload.clone(),
  }
}

pub(crate) fn from_wire_proposal(w: WireProposal) -> Proposal {
  Proposal {
    priority: w.priority,
    key: ValueKey {
      origin: NodeId(w.key.origin),
      incarnation: w.key.incarnation,
      seq: w.key.seq,
    },
    payload: w.payload,
  }
}

fn borrow_register(reg: &Register) -> WireRegisterRef<'_> {
  let agg = if reg.agg_matches_first() {
    WireRegSlotRef::SameAsFirst
  } else {
    match reg.agg.as_ref() {
      Some(p) => WireRegSlotRef::Value(WireProposalRef::from(p)),
      None => WireRegSlotRef::None,
    }
  };
  let prev_agg = if reg.prev_agg_matches_first() {
    WireRegSlotRef::SameAsFirst
  } else if reg.prev_agg_matches_agg() {
    WireRegSlotRef::SameAsAgg
  } else {
    match reg.prev_agg.as_ref() {
      Some(p) => WireRegSlotRef::Value(WireProposalRef::from(p)),
      None => WireRegSlotRef::None,
    }
  };
  WireRegisterRef {
    step: reg.step,
    first: reg.first.as_ref().map(WireProposalRef::from),
    agg,
    prev_agg,
  }
}

pub(super) fn borrow_record(rec: &PersistRecord) -> WireRecordRef<'_> {
  match rec {
    PersistRecord::Register {
      slot,
      cfg_epoch,
      register,
    } => WireRecordRef::Register {
      slot: slot.0,
      cfg_epoch: *cfg_epoch,
      register: borrow_register(register),
    },
    PersistRecord::Decided { slot, proposal } => WireRecordRef::Decided {
      slot: slot.0,
      proposal: WireProposalRef::from(proposal),
    },
    PersistRecord::CommitFrontier { next_commit_slot } => WireRecordRef::CommitFrontier {
      next_commit_slot: *next_commit_slot,
    },
    PersistRecord::Seq { next_seq } => WireRecordRef::Seq {
      next_seq: *next_seq,
    },
    PersistRecord::Incarnation(incarnation) => WireRecordRef::Incarnation {
      incarnation: *incarnation,
    },
    PersistRecord::Snapshot(snap) => WireRecordRef::Snapshot(WireSnapshotRef {
      through_slot: snap.through_slot.0,
      state_byte: snap.state_byte.as_slice(),
      crc32: snap.crc32,
      voter_cfg: snap.voter_cfg.as_ref().map(to_wire_voter_cfg),
      pending_cfg: snap.pending_cfg.as_ref().map(to_wire_voter_cfg),
      origin_watermarks: snap
        .origin_watermarks
        .iter()
        .map(|&(origin, inc, seq)| (origin.0, inc, seq))
        .collect(),
    }),
    PersistRecord::Meta {
      member_li,
      tick_now,
      next_seq,
      next_commit_slot,
      snap_through,
      voter_cfg,
    } => WireRecordRef::Meta {
      member_li: member_li.iter().map(|n| n.0).collect(),
      tick_now: *tick_now,
      next_seq: *next_seq,
      next_commit_slot: *next_commit_slot,
      snap_through: snap_through.map(|s| s.0),
      voter_cfg: voter_cfg.as_ref().map(to_wire_voter_cfg),
    },
    PersistRecord::SnapshotMeta(meta) => WireRecordRef::SnapshotMeta(WireSnapshotMeta {
      through_slot: meta.through_slot.0,
      total_bytes: meta.total_bytes,
      crc32: meta.crc32,
      voter_cfg: meta.voter_cfg.as_ref().map(to_wire_voter_cfg),
      pending_cfg: meta.pending_cfg.as_ref().map(to_wire_voter_cfg),
      origin_watermarks: meta
        .origin_watermarks
        .iter()
        .map(|&(origin, inc, seq)| (origin.0, inc, seq))
        .collect(),
    }),
  }
}

fn from_wire_register(w: WireRegister) -> DriverResult<Register> {
  let first = w.first.map(from_wire_proposal);
  let agg = match w.agg {
    WireRegSlot::None => None,
    WireRegSlot::Value(p) => Some(from_wire_proposal(p)),
    WireRegSlot::SameAsFirst => Some(
      first
        .clone()
        .ok_or_else(|| DriverErr::CorruptRecord("agg SameAsFirst without first".into()))?,
    ),
    WireRegSlot::SameAsAgg => {
      return Err(DriverErr::CorruptRecord(
        "agg cannot reference SameAsAgg".into(),
      ));
    }
  };
  let prev_agg = match w.prev_agg {
    WireRegSlot::None => None,
    WireRegSlot::Value(p) => Some(from_wire_proposal(p)),
    WireRegSlot::SameAsFirst => Some(
      first
        .clone()
        .ok_or_else(|| DriverErr::CorruptRecord("prev_agg SameAsFirst without first".into()))?,
    ),
    WireRegSlot::SameAsAgg => Some(
      agg
        .clone()
        .ok_or_else(|| DriverErr::CorruptRecord("prev_agg SameAsAgg without agg".into()))?,
    ),
  };
  Ok(Register {
    step: w.step,
    first,
    agg,
    prev_agg,
  })
}

pub(super) fn from_wire_record(w: WireRecord) -> DriverResult<PersistRecord> {
  match w {
    WireRecord::Register {
      slot,
      cfg_epoch,
      register,
    } => Ok(PersistRecord::Register {
      slot: Slot(slot),
      cfg_epoch,
      register: from_wire_register(register)?,
    }),
    WireRecord::Decided { slot, proposal } => Ok(PersistRecord::Decided {
      slot: Slot(slot),
      proposal: from_wire_proposal(proposal),
    }),
    WireRecord::CommitFrontier { next_commit_slot } => {
      Ok(PersistRecord::CommitFrontier { next_commit_slot })
    }
    WireRecord::Seq { next_seq } => Ok(PersistRecord::Seq { next_seq }),
    WireRecord::Incarnation { incarnation } => Ok(PersistRecord::Incarnation(incarnation)),
    WireRecord::Snapshot(s) => {
      let voter_cfg = s.voter_cfg.map(from_wire_voter_cfg).transpose()?;
      let pending_cfg = s.pending_cfg.map(from_wire_voter_cfg).transpose()?;
      let origin_watermarks = s
        .origin_watermarks
        .into_iter()
        .map(|(origin, inc, seq)| (NodeId(origin), inc, seq))
        .collect();
      let snap = Snapshot {
        through_slot: Slot(s.through_slot),
        state_byte: s.state_byte,
        crc32: s.crc32,
        voter_cfg,
        pending_cfg,
        origin_watermarks,
      };
      if !snap.verify() {
        return Err(DriverErr::CorruptSnapshot);
      }
      Ok(PersistRecord::Snapshot(snap))
    }
    WireRecord::Meta {
      member_li,
      tick_now,
      next_seq,
      next_commit_slot,
      snap_through,
      voter_cfg,
    } => Ok(PersistRecord::Meta {
      member_li: member_li.into_iter().map(NodeId).collect(),
      tick_now,
      next_seq,
      next_commit_slot,
      snap_through: snap_through.map(Slot),
      voter_cfg: voter_cfg.map(from_wire_voter_cfg).transpose()?,
    }),
    WireRecord::SnapshotMeta(m) => {
      let voter_cfg = m.voter_cfg.map(from_wire_voter_cfg).transpose()?;
      let pending_cfg = m.pending_cfg.map(from_wire_voter_cfg).transpose()?;
      let origin_watermarks = m
        .origin_watermarks
        .into_iter()
        .map(|(origin, inc, seq)| (NodeId(origin), inc, seq))
        .collect();
      let meta = SnapshotMeta {
        through_slot: Slot(m.through_slot),
        total_bytes: m.total_bytes,
        crc32: m.crc32,
        voter_cfg,
        pending_cfg,
        origin_watermarks,
      };
      if !meta.verify_meta() {
        return Err(DriverErr::CorruptSnapshot);
      }
      Ok(PersistRecord::SnapshotMeta(meta))
    }
  }
}
