//! Epoch-tagged CRC32-framed binary codec for `quepaxa_io::PersistRecord` batches.

use memento_hash::NodeId;
use quepaxa_io::{
  PersistRecord, Proposal, Register, Slot, Snapshot, ValueKey, VoterConfig, VoterPhase,
  crc32_slices,
};

use crate::error::{DriverErr, DriverResult};

/// Magic prefix identifying a witness durable log frame.
const FRAME_MAGIC: [u8; 4] = *b"QPXW";
/// Wire format version byte.
const FRAME_VER: u8 = 2;
/// Fixed frame header byte length (`magic + ver + epoch + len + crc32`).
const FRAME_HEAD_LEN: usize = 4 + 1 + 8 + 4 + 4;
/// Upper bound rejecting corrupt oversized frame payloads before allocation.
const MAX_FRAME_BYTE: usize = 64 * 1024 * 1024;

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

#[derive(Default, icode::Encode, icode::Decode)]
#[icode(default)]
struct WireRegister {
  step: u32,
  first: Option<WireProposal>,
  agg: Option<WireProposal>,
  prev_agg: Option<WireProposal>,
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

#[derive(Default, icode::Encode, icode::Decode)]
#[icode(default)]
struct WireSnapshot {
  through_slot: u64,
  state_byte: Vec<u8>,
  crc32: u32,
  voter_cfg: Option<WireVoterConfig>,
  pending_cfg: Option<WireVoterConfig>,
  origin_watermarks: Vec<(u64, u64, u64)>,
}

#[derive(icode::Encode, icode::Decode)]
enum WireRecord {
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

fn to_wire_record(rec: &PersistRecord) -> WireRecord {
  match rec {
    PersistRecord::Register {
      slot,
      cfg_epoch,
      register,
    } => WireRecord::Register {
      slot: slot.0,
      cfg_epoch: *cfg_epoch,
      register: WireRegister {
        step: register.step,
        first: register.first.as_ref().map(to_wire_proposal),
        agg: register.agg.as_ref().map(to_wire_proposal),
        prev_agg: register.prev_agg.as_ref().map(to_wire_proposal),
      },
    },
    PersistRecord::Decided { slot, proposal } => WireRecord::Decided {
      slot: slot.0,
      proposal: to_wire_proposal(proposal),
    },
    PersistRecord::CommitFrontier { next_commit_slot } => WireRecord::CommitFrontier {
      next_commit_slot: *next_commit_slot,
    },
    PersistRecord::Seq { next_seq } => WireRecord::Seq {
      next_seq: *next_seq,
    },
    PersistRecord::Incarnation(incarnation) => WireRecord::Incarnation {
      incarnation: *incarnation,
    },
    PersistRecord::Snapshot(snap) => WireRecord::Snapshot(WireSnapshot {
      through_slot: snap.through_slot.0,
      state_byte: snap.state_byte.clone(),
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
    } => WireRecord::Meta {
      member_li: member_li.iter().map(|n| n.0).collect(),
      tick_now: *tick_now,
      next_seq: *next_seq,
      next_commit_slot: *next_commit_slot,
      snap_through: snap_through.map(|s| s.0),
      voter_cfg: voter_cfg.as_ref().map(to_wire_voter_cfg),
    },
  }
}

fn from_wire_record(w: WireRecord) -> DriverResult<PersistRecord> {
  match w {
    WireRecord::Register {
      slot,
      cfg_epoch,
      register,
    } => Ok(PersistRecord::Register {
      slot: Slot(slot),
      cfg_epoch,
      register: Register {
        step: register.step,
        first: register.first.map(from_wire_proposal),
        agg: register.agg.map(from_wire_proposal),
        prev_agg: register.prev_agg.map(from_wire_proposal),
      },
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
  }
}

fn compute_frame_crc(epoch: u64, len: u32, payload: &[u8]) -> u32 {
  let mut head = [0_u8; 13];
  head[0] = FRAME_VER;
  head[1..9].copy_from_slice(&epoch.to_le_bytes());
  head[9..13].copy_from_slice(&len.to_le_bytes());
  crc32_slices(&[&head, payload])
}

/// Encodes one epoch-tagged CRC32-framed batch of [`PersistRecord`] entries.
pub fn encode_frame(epoch: u64, records: &[PersistRecord]) -> DriverResult<Vec<u8>> {
  let wire: Vec<WireRecord> = records.iter().map(to_wire_record).collect();
  let payload = icode::encode(&wire);
  if payload.len() > MAX_FRAME_BYTE {
    return Err(DriverErr::Codec(
      "witness frame exceeds 64 MiB limit".into(),
    ));
  }
  let len = payload.len() as u32;
  let checksum = compute_frame_crc(epoch, len, &payload);
  let mut out = Vec::with_capacity(FRAME_HEAD_LEN + payload.len());
  out.extend_from_slice(&FRAME_MAGIC);
  out.push(FRAME_VER);
  out.extend_from_slice(&epoch.to_le_bytes());
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(&checksum.to_le_bytes());
  out.extend_from_slice(&payload);
  Ok(out)
}

enum DecodeFrameOut {
  Ok {
    epoch: u64,
    records: Vec<PersistRecord>,
    consumed: usize,
  },
  Truncated,
}

fn decode_one_frame(bytes: &[u8]) -> DriverResult<DecodeFrameOut> {
  if bytes.len() < 4 {
    if bytes != &FRAME_MAGIC[..bytes.len()] {
      return Err(DriverErr::CorruptRecord("invalid frame magic".into()));
    }
    return Ok(DecodeFrameOut::Truncated);
  }
  if bytes[0..4] != FRAME_MAGIC {
    return Err(DriverErr::CorruptRecord("invalid frame magic".into()));
  }
  if bytes.len() < FRAME_HEAD_LEN {
    return Ok(DecodeFrameOut::Truncated);
  }
  if bytes[4] != FRAME_VER {
    return Err(DriverErr::CorruptRecord(
      format!("unsupported frame version {}", bytes[4]).into(),
    ));
  }
  let epoch = u64::from_le_bytes([
    bytes[5], bytes[6], bytes[7], bytes[8], bytes[9], bytes[10], bytes[11], bytes[12],
  ]);
  let len = u32::from_le_bytes([bytes[13], bytes[14], bytes[15], bytes[16]]) as usize;
  if len > MAX_FRAME_BYTE {
    return Err(DriverErr::CorruptRecord(
      "frame payload exceeds limit".into(),
    ));
  }
  let want_crc = u32::from_le_bytes([bytes[17], bytes[18], bytes[19], bytes[20]]);
  let end = FRAME_HEAD_LEN
    .checked_add(len)
    .ok_or_else(|| DriverErr::CorruptRecord("frame length overflow".into()))?;
  if bytes.len() < end {
    return Ok(DecodeFrameOut::Truncated);
  }
  let payload = &bytes[FRAME_HEAD_LEN..end];
  let got_crc = crc32_slices(&[&bytes[4..17], payload]);
  if got_crc != want_crc {
    return Err(DriverErr::CorruptRecord(
      format!("frame crc mismatch: expected 0x{want_crc:08x}, got 0x{got_crc:08x}").into(),
    ));
  }
  let wire: Vec<WireRecord> =
    icode::decode(payload).map_err(|e| DriverErr::Codec(e.to_string().into()))?;
  let mut records = Vec::with_capacity(wire.len());
  for item in wire {
    records.push(from_wire_record(item)?);
  }
  Ok(DecodeFrameOut::Ok {
    epoch,
    records,
    consumed: end,
  })
}

/// Strictly decodes a single checkpoint frame, rejecting trailing bytes or truncation.
pub fn decode_checkpoint(bytes: &[u8]) -> DriverResult<(u64, Vec<PersistRecord>)> {
  match decode_one_frame(bytes)? {
    DecodeFrameOut::Truncated => Err(DriverErr::CorruptRecord(
      "truncated checkpoint frame".into(),
    )),
    DecodeFrameOut::Ok {
      epoch,
      records,
      consumed,
    } => {
      if consumed != bytes.len() {
        return Err(DriverErr::CorruptRecord(
          "unexpected trailing bytes in checkpoint".into(),
        ));
      }
      Ok((epoch, records))
    }
  }
}

/// Replays WAL frames with `epoch >= min_epoch`, returning `(records, valid_byte_len)`.
///
/// A torn partial final frame at EOF is treated as crash truncation rather than
/// corruption, while any mid-stream magic/version/CRC mismatch fails explicitly.
pub fn decode_wal_stream(
  bytes: &[u8],
  min_epoch: u64,
) -> DriverResult<(Vec<PersistRecord>, usize)> {
  let mut off = 0_usize;
  let mut out = Vec::new();
  while off < bytes.len() {
    match decode_one_frame(&bytes[off..])? {
      DecodeFrameOut::Truncated => break,
      DecodeFrameOut::Ok {
        epoch,
        records,
        consumed,
      } => {
        if epoch >= min_epoch {
          out.extend(records);
        }
        off += consumed;
      }
    }
  }
  Ok((out, off))
}
