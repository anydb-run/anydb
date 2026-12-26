//! Bounded FIFO semantic deduplication for idempotent witness envelopes.

use std::collections::VecDeque;

use ihash::{HashSet, HashSetExt};
use quepaxa_io::{Envelope, Msg, ValueKey};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum DedupKey {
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
  cap: usize,
  set: HashSet<DedupKey>,
  order: VecDeque<DedupKey>,
}

impl EnvelopeDedup {
  pub(crate) fn new(cap: usize) -> Self {
    let cap = cap.max(1);
    Self {
      cap,
      set: HashSet::with_capacity(cap.min(1024)),
      order: VecDeque::with_capacity(cap.min(1024)),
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
      | Msg::Heartbeat { .. } => DupCheck::Never,
    }
  }

  /// Read-only duplicate probe without mutating the deduplication window.
  pub(crate) fn is_dup(&self, env: &Envelope, next_commit_slot: u64) -> bool {
    match Self::classify(env, next_commit_slot) {
      DupCheck::Dup => true,
      DupCheck::Check(key) => self.set.contains(&key),
      DupCheck::Never => false,
    }
  }

  /// Records `env` as durably applied after replica step and persistence succeed.
  pub(crate) fn record_confirmed(&mut self, env: &Envelope, next_commit_slot: u64) {
    let DupCheck::Check(key) = Self::classify(env, next_commit_slot) else {
      return;
    };
    if self.set.contains(&key) {
      return;
    }
    if self.order.len() >= self.cap
      && let Some(oldest) = self.order.pop_front()
    {
      self.set.remove(&oldest);
    }
    self.set.insert(key);
    self.order.push_back(key);
  }
}
