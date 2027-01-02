//! Bounded FIFO semantic deduplication for idempotent witness envelopes.

use bounded_dedup::BoundedDedup;
use quepaxa_io::{Envelope, Msg};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct DedupKey {
  slot: u64,
  origin: u64,
  incarnation: u64,
  seq: u64,
}

impl DedupKey {
  fn recordable(self, next_commit_slot: u64) -> bool {
    self.slot >= next_commit_slot
  }
}

enum DupCheck {
  Dup,
  Check(DedupKey),
  Never,
}

/// Bounded FIFO deduplication window dropping only provably safe duplicate `Decided` messages.
///
/// `RecordReq`, `RecordReply`, `CatchUpReq`, `CatchUpReply`, `Heartbeat`, and read-barrier
/// messages are never semantically dropped at the transport layer.
pub(crate) struct EnvelopeDedup {
  dedup: BoundedDedup<DedupKey>,
}

impl EnvelopeDedup {
  pub(crate) fn new(cap: usize) -> Self {
    Self {
      dedup: BoundedDedup::new(cap.max(1)),
    }
  }

  fn classify(env: &Envelope, next_commit_slot: u64) -> DupCheck {
    match &env.msg {
      Msg::Decided { slot, proposal } => {
        if slot.0 < next_commit_slot {
          return DupCheck::Dup;
        }
        DupCheck::Check(DedupKey {
          slot: slot.0,
          origin: proposal.key.origin.0,
          incarnation: proposal.key.incarnation,
          seq: proposal.key.seq,
        })
      }
      Msg::RecordReq { .. }
      | Msg::RecordReply { .. }
      | Msg::CatchUpReq { .. }
      | Msg::CatchUpReply { .. }
      | Msg::Heartbeat { .. }
      | Msg::ReadReq { .. }
      | Msg::ReadReply { .. } => DupCheck::Never,
    }
  }

  /// Read-only duplicate probe without mutating the deduplication window.
  pub(crate) fn is_dup(&self, env: &Envelope, next_commit_slot: u64) -> bool {
    match Self::classify(env, next_commit_slot) {
      DupCheck::Dup => true,
      DupCheck::Check(key) => self.dedup.contains(&key),
      DupCheck::Never => false,
    }
  }

  /// Captures the dedup key for an envelope about to enter the replica.
  pub(crate) fn pending_key(env: &Envelope, next_commit_slot: u64) -> Option<DedupKey> {
    match Self::classify(env, next_commit_slot) {
      DupCheck::Check(key) => Some(key),
      DupCheck::Dup | DupCheck::Never => None,
    }
  }

  /// Records a previously captured `key` after replica step and persistence succeed.
  pub(crate) fn record_key(&mut self, key: DedupKey, next_commit_slot: u64) {
    if !key.recordable(next_commit_slot) {
      return;
    }
    self.dedup.insert(key);
  }
}
