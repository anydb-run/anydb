//! Bounded FIFO semantic deduplication for idempotent witness envelopes.

use bounded_dedup::BoundedDedup;
use quepaxa_io::{Envelope, Msg, ValueKey};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum DedupKey {
  Decided {
    slot: u64,
    origin: u64,
    incarnation: u64,
    seq: u64,
  },
  RecordReply {
    from: u64,
    slot: u64,
    req_step: u32,
    cfg_epoch: u64,
    req_incarnation: u64,
    step: u32,
    first: Option<(u64, u64, u64)>,
    prev_agg: Option<(u64, u64, u64)>,
  },
}

impl DedupKey {
  fn recordable(self, next_commit_slot: u64) -> bool {
    match self {
      Self::Decided { slot, .. } => slot >= next_commit_slot,
      Self::RecordReply { .. } => true,
    }
  }
}

fn opt_key(p: Option<&ValueKey>) -> Option<(u64, u64, u64)> {
  p.map(|k| (k.origin.0, k.incarnation, k.seq))
}

enum DupCheck {
  Dup,
  Check(DedupKey),
  Never,
}

/// Bounded FIFO deduplication window dropping only provably safe duplicate messages.
///
/// `RecordReq`, `CatchUpReq`, `CatchUpReply`, and `Heartbeat` are never semantically dropped
/// because retransmissions are required for liveness and reconfiguration convergence.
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
        DupCheck::Check(DedupKey::Decided {
          slot: slot.0,
          origin: proposal.key.origin.0,
          incarnation: proposal.key.incarnation,
          seq: proposal.key.seq,
        })
      }
      Msg::RecordReply {
        slot,
        req_step,
        cfg_epoch,
        req_incarnation,
        summary,
      } => DupCheck::Check(DedupKey::RecordReply {
        from: env.from.0,
        slot: slot.0,
        req_step: *req_step,
        cfg_epoch: *cfg_epoch,
        req_incarnation: *req_incarnation,
        step: summary.step,
        first: opt_key(summary.first.as_ref().map(|p| &p.key)),
        prev_agg: opt_key(summary.prev_agg.as_ref().map(|p| &p.key)),
      }),
      Msg::RecordReq { .. }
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
