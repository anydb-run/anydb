//! Durable persistence records, write-ahead tokens, and CRC32C-verified snapshots.

use anydb_alg_base::crc32c::{Crc32cHasher, crc32c};
use memento_hash::NodeId;

use crate::{
  config::VoterConfig,
  proposal::{Proposal, Slot},
  register::Register,
};

/// Computes the Castagnoli CRC32C checksum of `data` via `crc32c_simd`.
#[must_use]
#[inline]
pub fn crc32(data: &[u8]) -> u32 {
  crc32c(data)
}

/// Computes the Castagnoli CRC32C checksum across `parts` without copying.
#[must_use]
#[inline]
pub fn crc32_slices(parts: &[&[u8]]) -> u32 {
  let mut hasher = Crc32cHasher::new();
  for part in parts {
    hasher.update(part);
  }
  hasher.finalize()
}

/// Merges `(inc, seq)` into `cur`, retaining the highest `(incarnation, seq)` watermark.
#[inline]
pub(crate) fn merge_watermark_pair(cur: &mut (u64, u64), inc: u64, seq: u64) {
  if (inc, seq) > *cur {
    *cur = (inc, seq);
  }
}

/// Validates embedded voter configurations and sorted unique origin watermarks.
#[must_use]
fn verify_snap_meta_parts(
  voter_cfg: Option<&VoterConfig>,
  pending_cfg: Option<&VoterConfig>,
  origin_watermarks: &[(NodeId, u64, u64)],
) -> bool {
  let watermarks_ok = origin_watermarks
    .windows(2)
    .all(|pair| pair[0].0 < pair[1].0);
  voter_cfg.is_none_or(|vc| vc.validate().is_ok())
    && pending_cfg.is_none_or(|pc| pc.validate().is_ok())
    && watermarks_ok
}

/// Metadata header for a checksummed snapshot whose payload bytes are stored or streamed externally.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotMeta {
  /// Highest log slot covered by this snapshot (inclusive).
  pub through_slot: Slot,
  /// Byte length of the external serialized state machine payload.
  pub total_bytes: u64,
  /// Castagnoli CRC32C checksum computed over the full payload bytes.
  pub crc32: u32,
  /// Committed voter configuration governing `through_slot + 1`, when recorded.
  pub voter_cfg: Option<VoterConfig>,
  /// Scheduled future voter configuration taking effect within `through_slot + CFG_LAG`, when pending.
  pub pending_cfg: Option<VoterConfig>,
  /// Sorted unique `(origin, max_incarnation, max_seq)` watermarks covered by `0..=through_slot`.
  pub origin_watermarks: Vec<(NodeId, u64, u64)>,
}

impl SnapshotMeta {
  /// Verifies embedded voter configurations and sorted unique origin watermarks.
  #[must_use]
  #[inline]
  pub fn verify_meta(&self) -> bool {
    verify_snap_meta_parts(
      self.voter_cfg.as_ref(),
      self.pending_cfg.as_ref(),
      &self.origin_watermarks,
    )
  }
}

/// Compacted application snapshot marker with Castagnoli CRC32C integrity checksum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
  /// Highest log slot covered by this snapshot (inclusive).
  pub through_slot: Slot,
  /// Opaque serialized state machine bytes.
  pub state_byte: Vec<u8>,
  /// Castagnoli CRC32C checksum computed over `state_byte`.
  ///
  /// Both [`crc32`] and [`crc32_slices`] compute Castagnoli CRC32C; the field name
  /// stays `crc32` until the next cross-repo API cleanup.
  pub crc32: u32,
  /// Committed voter configuration governing `through_slot + 1`, when recorded.
  pub voter_cfg: Option<VoterConfig>,
  /// Scheduled future voter configuration taking effect within `through_slot + CFG_LAG`, when pending.
  pub pending_cfg: Option<VoterConfig>,
  /// Sorted unique `(origin, max_incarnation, max_seq)` watermarks covered by `0..=through_slot`.
  pub origin_watermarks: Vec<(NodeId, u64, u64)>,
}

impl Snapshot {
  /// Constructs a checksummed snapshot covering `through_slot`.
  #[must_use]
  pub fn new(through_slot: Slot, state_byte: Vec<u8>) -> Self {
    let checksum = crc32(&state_byte);
    Self {
      through_slot,
      state_byte,
      crc32: checksum,
      voter_cfg: None,
      pending_cfg: None,
      origin_watermarks: Vec::new(),
    }
  }

  /// Constructs a checksummed snapshot paired with the committed voter configuration at `through_slot + 1`.
  #[must_use]
  pub fn new_with_cfg(through_slot: Slot, state_byte: Vec<u8>, voter_cfg: VoterConfig) -> Self {
    let checksum = crc32(&state_byte);
    Self {
      through_slot,
      state_byte,
      crc32: checksum,
      voter_cfg: Some(voter_cfg),
      pending_cfg: None,
      origin_watermarks: Vec::new(),
    }
  }

  /// Attaches a scheduled future configuration taking effect after `through_slot + 1`.
  #[must_use]
  pub fn with_pending_cfg(mut self, pending_cfg: Option<VoterConfig>) -> Self {
    self.pending_cfg = pending_cfg;
    self
  }

  /// Attaches sorted, deduplicated `(origin, max_incarnation, max_seq)` watermarks covered by this snapshot.
  #[must_use]
  pub fn with_origin_watermarks(mut self, mut origin_watermarks: Vec<(NodeId, u64, u64)>) -> Self {
    origin_watermarks.sort_unstable_by_key(|(id, ..)| *id);
    let mut write = 0_usize;
    for read in 0..origin_watermarks.len() {
      let (id, inc, seq) = origin_watermarks[read];
      if write > 0 && origin_watermarks[write - 1].0 == id {
        let prev = &mut origin_watermarks[write - 1];
        let mut pair = (prev.1, prev.2);
        merge_watermark_pair(&mut pair, inc, seq);
        (prev.1, prev.2) = pair;
      } else {
        origin_watermarks[write] = (id, inc, seq);
        write += 1;
      }
    }
    origin_watermarks.truncate(write);
    self.origin_watermarks = origin_watermarks;
    self
  }

  /// Reconstructs a verified full [`Snapshot`] from [`SnapshotMeta`] and `state_byte`.
  #[must_use]
  pub fn from_meta_and_bytes(meta: SnapshotMeta, state_byte: Vec<u8>) -> Option<Self> {
    if state_byte.len() as u64 != meta.total_bytes {
      return None;
    }
    let snap = Self {
      through_slot: meta.through_slot,
      state_byte,
      crc32: meta.crc32,
      voter_cfg: meta.voter_cfg,
      pending_cfg: meta.pending_cfg,
      origin_watermarks: meta.origin_watermarks,
    };
    snap.verify().then_some(snap)
  }

  /// Extracts the externalizable metadata header of this snapshot.
  #[must_use]
  pub fn meta(&self) -> SnapshotMeta {
    SnapshotMeta {
      through_slot: self.through_slot,
      total_bytes: self.state_byte.len() as u64,
      crc32: self.crc32,
      voter_cfg: self.voter_cfg.clone(),
      pending_cfg: self.pending_cfg.clone(),
      origin_watermarks: self.origin_watermarks.clone(),
    }
  }

  /// Verifies embedded voter configurations and sorted unique origin watermarks without re-hashing `state_byte`.
  #[must_use]
  #[inline]
  pub fn verify_meta(&self) -> bool {
    verify_snap_meta_parts(
      self.voter_cfg.as_ref(),
      self.pending_cfg.as_ref(),
      &self.origin_watermarks,
    )
  }

  /// Verifies checksum, embedded voter configurations, and sorted unique origin watermarks.
  #[must_use]
  #[inline]
  pub fn verify(&self) -> bool {
    crc32(&self.state_byte) == self.crc32 && self.verify_meta()
  }
}

/// Token correlating an [`crate::Action::Persist`] with its [`crate::Input::Persisted`] ack.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PersistId(pub u64);

/// How an [`crate::Action::Persist`] batch updates durable storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PersistMode {
  /// Append `records` after all previously persisted records.
  Append,
  /// Atomically replace all previously persisted records with `records`.
  Replace,
}

/// Durable record emitted by [`crate::Replica`] and replayed by [`crate::Replica::recover`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersistRecord {
  /// Monotonically increasing local replica incarnation persisted before proposing.
  Incarnation(u64),
  /// Full recorder register state for `slot` after a durable mutation.
  Register {
    /// Target log slot.
    slot: Slot,
    /// Voter configuration epoch governing `slot` when persisted (`UR1_02`).
    cfg_epoch: u64,
    /// Recorder register snapshot.
    register: Register,
  },
  /// Agreed proposal recorded for `slot`.
  Decided {
    /// Decided log slot.
    slot: Slot,
    /// Decided proposal value.
    proposal: Proposal,
  },
  /// Highest contiguous commit frontier (`next_commit_slot`).
  CommitFrontier {
    /// Next slot yet to be committed contiguously.
    next_commit_slot: u64,
  },
  /// Monotonic local proposal sequence allocator watermark.
  Seq {
    /// Next sequence number to allocate for local proposals.
    next_seq: u64,
  },
  /// Checksummed compacted snapshot covering `through_slot`.
  Snapshot(Snapshot),
  /// Metadata header for a checksummed compacted snapshot whose payload is stored externally.
  SnapshotMeta(SnapshotMeta),
  /// Checkpoint header capturing witness membership, logical clock, and watermarks.
  Meta {
    /// Genesis sorted witness group member list.
    member_li: Vec<NodeId>,
    /// Logical tick clock at checkpoint time.
    tick_now: u64,
    /// Next local proposal sequence number.
    next_seq: u64,
    /// Next contiguous commit slot.
    next_commit_slot: u64,
    /// Highest compacted snapshot slot, if any.
    snap_through: Option<Slot>,
    /// Committed voter configuration at checkpoint time, if reconfigured or explicit.
    voter_cfg: Option<VoterConfig>,
  },
}
