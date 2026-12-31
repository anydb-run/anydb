//! Witness voter configuration, intersecting quorum state, and log-persisted reconfig commands.

use memento_hash::NodeId;

use crate::{
  durable::crc32,
  error::{ConsensusErr, ConsensusResult},
  proposal::Slot,
  replica::MAX_WITNESS_MEMBER,
};

const CFG_MAGIC: [u8; 8] = *b"\0QPXCFG2";
const KIND_JOINT: u8 = 1;
const KIND_FINALIZE: u8 = 2;
const KIND_NOOP: u8 = 3;

/// Committed voting phase of the witness group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VoterPhase {
  /// Stable single voter set (sorted, deduplicated).
  Single {
    /// Active voting witness members.
    voter_li: Vec<NodeId>,
  },
  /// Intersecting joint consensus (`old_li && new_li`).
  Joint {
    /// Outgoing/existing voter set (sorted, deduplicated).
    old_li: Vec<NodeId>,
    /// Target voter set (sorted, deduplicated).
    new_li: Vec<NodeId>,
  },
}

/// Complete committed voter configuration bound to a log epoch and effective slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoterConfig {
  /// Monotonically increasing configuration epoch (`0` at genesis).
  pub cfg_epoch: u64,
  /// Inclusive log slot where this configuration begins governing voting.
  pub effective_slot: Slot,
  /// Active voting phase.
  pub phase: VoterPhase,
}

impl VoterConfig {
  /// Constructs a genesis single-set configuration at `cfg_epoch = 0, effective_slot = Slot(0)`.
  pub fn genesis(member_li: Vec<NodeId>) -> ConsensusResult<Self> {
    let voter_li = normalize_voter_li(member_li)?;
    Ok(Self {
      cfg_epoch: 0,
      effective_slot: Slot(0),
      phase: VoterPhase::Single { voter_li },
    })
  }

  /// Validates that every voter set in this configuration is non-empty, bounded, and unique.
  pub fn validate(&self) -> ConsensusResult<()> {
    match &self.phase {
      VoterPhase::Single { voter_li } => validate_sorted_unique(voter_li),
      VoterPhase::Joint { old_li, new_li } => {
        validate_sorted_unique(old_li)?;
        validate_sorted_unique(new_li)
      }
    }
  }

  /// Returns `true` when `node` holds a vote in this configuration.
  #[must_use]
  pub fn is_voter(&self, node: NodeId) -> bool {
    match &self.phase {
      VoterPhase::Single { voter_li } => voter_li.binary_search(&node).is_ok(),
      VoterPhase::Joint { old_li, new_li } => {
        old_li.binary_search(&node).is_ok() || new_li.binary_search(&node).is_ok()
      }
    }
  }

  /// Returns `true` when this configuration is in the intersecting `Joint` handoff phase.
  #[must_use]
  pub const fn is_joint(&self) -> bool {
    matches!(self.phase, VoterPhase::Joint { .. })
  }

  /// Returns all sorted unique voters governed by this configuration.
  #[must_use]
  pub fn voter_li(&self) -> Vec<NodeId> {
    match &self.phase {
      VoterPhase::Single { voter_li } => voter_li.clone(),
      VoterPhase::Joint { old_li, new_li } => union_node_li(old_li, new_li),
    }
  }

  /// Returns the minimum intersecting vote count (equal to majority in `Single`).
  #[must_use]
  pub fn quorum(&self) -> usize {
    match &self.phase {
      VoterPhase::Single { voter_li } => voter_li.len() / 2 + 1,
      VoterPhase::Joint { old_li, new_li } => (old_li.len() / 2 + 1).max(new_li.len() / 2 + 1),
    }
  }

  /// Deterministic preferred leader for round-1 fast path in this configuration.
  #[must_use]
  pub fn preferred_leader(&self) -> Option<NodeId> {
    match &self.phase {
      VoterPhase::Single { voter_li } => voter_li.first().copied(),
      VoterPhase::Joint { old_li, new_li } => {
        old_li.first().copied().or_else(|| new_li.first().copied())
      }
    }
  }
}

/// Reconfiguration command replicated inside the consensus log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigCmd {
  /// Transitions from `old_li` to `Joint { old_li, new_li }` starting at `slot + CFG_LAG`.
  Joint {
    /// Target configuration epoch (`cur_epoch + 1`).
    cfg_epoch: u64,
    /// Existing voter set.
    old_li: Vec<NodeId>,
    /// Target voter set.
    new_li: Vec<NodeId>,
  },
  /// Finalizes `Joint` into `Single { new_li }` starting at `slot + CFG_LAG`.
  Finalize {
    /// Target configuration epoch (`cur_epoch + 1`).
    cfg_epoch: u64,
    /// Final voter set.
    new_li: Vec<NodeId>,
  },
}

impl ConfigCmd {
  /// Serializes this reconfiguration command with magic prefix and trailing Castagnoli CRC32C.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64);
    buf.extend_from_slice(&CFG_MAGIC);
    match self {
      Self::Joint {
        cfg_epoch,
        old_li,
        new_li,
      } => {
        buf.push(KIND_JOINT);
        buf.extend_from_slice(&cfg_epoch.to_le_bytes());
        write_node_li(&mut buf, old_li);
        write_node_li(&mut buf, new_li);
      }
      Self::Finalize { cfg_epoch, new_li } => {
        buf.push(KIND_FINALIZE);
        buf.extend_from_slice(&cfg_epoch.to_le_bytes());
        write_node_li(&mut buf, new_li);
      }
    }
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    buf
  }

  /// Attempts to decode and verify a log payload as a [`ConfigCmd`].
  #[must_use]
  pub fn decode(raw: &[u8]) -> Option<Self> {
    let (kind, body) = verify_ctrl_frame(raw)?;
    Some(match parse_ctrl_body(kind, body)? {
      ParsedConfigCmd::Joint {
        cfg_epoch,
        old_li,
        new_li,
      } => Self::Joint {
        cfg_epoch,
        old_li: old_li.into_vec(),
        new_li: new_li.into_vec(),
      },
      ParsedConfigCmd::Finalize { cfg_epoch, new_li } => Self::Finalize {
        cfg_epoch,
        new_li: new_li.into_vec(),
      },
    })
  }

  /// Returns `true` when `raw` decodes as a valid CRC32C-verified [`ConfigCmd`].
  #[must_use]
  pub fn is_config_payload(raw: &[u8]) -> bool {
    verify_ctrl_frame(raw).is_some_and(|(kind, body)| parse_ctrl_body(kind, body).is_some())
  }

  /// Encodes an internal gap-fill noop control frame using the consensus magic and Castagnoli CRC32C checksum.
  #[must_use]
  pub fn encode_noop() -> Vec<u8> {
    let mut buf = Vec::with_capacity(CFG_MAGIC.len() + 1 + 4);
    buf.extend_from_slice(&CFG_MAGIC);
    buf.push(KIND_NOOP);
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    buf
  }

  /// Returns `true` when `raw` is a valid CRC32C-verified internal gap-fill noop control frame.
  #[must_use]
  pub fn is_noop_payload(raw: &[u8]) -> bool {
    verify_ctrl_frame(raw).is_some_and(|(kind, body)| kind == KIND_NOOP && body.is_empty())
  }

  /// Returns `true` when `raw` is any valid CRC32C-verified internal control frame (`ConfigCmd` or gap-fill noop).
  #[must_use]
  pub fn is_reserved_payload(raw: &[u8]) -> bool {
    let Some((kind, body)) = verify_ctrl_frame(raw) else {
      return false;
    };
    match kind {
      KIND_NOOP => body.is_empty(),
      _ => parse_ctrl_body(kind, body).is_some(),
    }
  }

  /// Converts this decided command into the [`VoterConfig`] taking effect at `effective_slot`.
  #[must_use]
  pub fn into_voter_config(self, effective_slot: Slot) -> VoterConfig {
    match self {
      Self::Joint {
        cfg_epoch,
        old_li,
        new_li,
      } => VoterConfig {
        cfg_epoch,
        effective_slot,
        phase: VoterPhase::Joint { old_li, new_li },
      },
      Self::Finalize { cfg_epoch, new_li } => VoterConfig {
        cfg_epoch,
        effective_slot,
        phase: VoterPhase::Single { voter_li: new_li },
      },
    }
  }
}

fn verify_ctrl_frame(raw: &[u8]) -> Option<(u8, &[u8])> {
  let (payload, crc_tail) = raw.split_last_chunk::<4>()?;
  let (&kind, body) = payload.strip_prefix(&CFG_MAGIC)?.split_first()?;
  if crc32(payload) != u32::from_le_bytes(*crc_tail) {
    return None;
  }
  Some((kind, body))
}

struct NodeSlice<'a>(&'a [[u8; 8]]);

impl NodeSlice<'_> {
  fn into_vec(self) -> Vec<NodeId> {
    self
      .0
      .iter()
      .map(|chunk| NodeId(u64::from_le_bytes(*chunk)))
      .collect()
  }
}

struct CtrlReader<'a> {
  buf: &'a [u8],
}

impl<'a> CtrlReader<'a> {
  #[inline]
  fn read_u16(&mut self) -> Option<u16> {
    let (chunk, rest) = self.buf.split_first_chunk::<2>()?;
    self.buf = rest;
    Some(u16::from_le_bytes(*chunk))
  }

  #[inline]
  fn read_u64(&mut self) -> Option<u64> {
    let (chunk, rest) = self.buf.split_first_chunk::<8>()?;
    self.buf = rest;
    Some(u64::from_le_bytes(*chunk))
  }

  fn read_sorted_node_li(&mut self) -> Option<NodeSlice<'a>> {
    let cnt = usize::from(self.read_u16()?);
    if cnt == 0 || cnt > MAX_WITNESS_MEMBER {
      return None;
    }
    let byte_len = cnt * 8;
    let (raw_li, rest) = self.buf.split_at_checked(byte_len)?;
    self.buf = rest;
    let (chunks, rem) = raw_li.as_chunks::<8>();
    if !rem.is_empty() {
      return None;
    }
    let mut prev: Option<NodeId> = None;
    for chunk in chunks {
      let id = NodeId(u64::from_le_bytes(*chunk));
      if let Some(prev_id) = prev
        && prev_id >= id
      {
        return None;
      }
      prev = Some(id);
    }
    Some(NodeSlice(chunks))
  }

  #[inline]
  const fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }
}

enum ParsedConfigCmd<'a> {
  Joint {
    cfg_epoch: u64,
    old_li: NodeSlice<'a>,
    new_li: NodeSlice<'a>,
  },
  Finalize {
    cfg_epoch: u64,
    new_li: NodeSlice<'a>,
  },
}

fn parse_ctrl_body(kind: u8, body: &[u8]) -> Option<ParsedConfigCmd<'_>> {
  let mut r = CtrlReader { buf: body };
  let cfg_epoch = r.read_u64()?;
  match kind {
    KIND_JOINT => {
      let old_li = r.read_sorted_node_li()?;
      let new_li = r.read_sorted_node_li()?;
      r.is_empty().then_some(ParsedConfigCmd::Joint {
        cfg_epoch,
        old_li,
        new_li,
      })
    }
    KIND_FINALIZE => {
      let new_li = r.read_sorted_node_li()?;
      r.is_empty()
        .then_some(ParsedConfigCmd::Finalize { cfg_epoch, new_li })
    }
    _ => None,
  }
}

pub(crate) fn normalize_voter_li(mut raw: Vec<NodeId>) -> ConsensusResult<Vec<NodeId>> {
  if raw.is_empty() || raw.len() > MAX_WITNESS_MEMBER {
    return Err(ConsensusErr::InvalidMemberSet);
  }
  raw.sort_unstable();
  validate_sorted_unique(&raw)?;
  Ok(raw)
}

fn validate_sorted_unique(li: &[NodeId]) -> ConsensusResult<()> {
  if li.is_empty() || li.len() > MAX_WITNESS_MEMBER {
    return Err(ConsensusErr::InvalidMemberSet);
  }
  for pair in li.windows(2) {
    if pair[0] >= pair[1] {
      return Err(ConsensusErr::InvalidMemberSet);
    }
  }
  Ok(())
}

pub(crate) fn union_node_li(a: &[NodeId], b: &[NodeId]) -> Vec<NodeId> {
  let mut out = Vec::with_capacity(a.len() + b.len());
  out.extend_from_slice(a);
  out.extend_from_slice(b);
  out.sort_unstable();
  out.dedup();
  out
}

fn write_node_li(buf: &mut Vec<u8>, li: &[NodeId]) {
  let len = li.len() as u16;
  buf.extend_from_slice(&len.to_le_bytes());
  for &id in li {
    buf.extend_from_slice(&id.0.to_le_bytes());
  }
}
