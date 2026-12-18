//! Cross-core auto-increment pool over one `hio::chan` ring.
//!
//! Every worker core used to reserve its own window directly on `SYS_AUTOID`,
//! so `N` cores multiplied the CAS traffic on one watermark row. The pool moves
//! the durable reservation to the single Infra core that owns the allocator: a
//! worker asks for a contiguous segment, the server reserves it in one store
//! round trip, and the worker serves its rows from that segment without any
//! further storage call.
//!
//! The ring carries an owned request with a oneshot reply, so a cancelled
//! client future never leaks a reservation and the server never blocks on a
//! slow worker. A durable `reset` or `force_rebase` travels through the same
//! ring, which keeps every worker's segment consistent with the new watermark.
//! Both the enqueue and the reply wait are bounded by the caller statement
//! budget, and a reply that can no longer be delivered is recorded as an
//! abandoned reservation instead of silently burning identifiers.

use core::ops::RangeInclusive;
use std::time::Instant;

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_kv::KvError;
use hio::{
  Either,
  chan::{AsyncRx, MAsyncTx, OneshotRx, OneshotTx, mpsc, oneshot},
  select,
  time::sleep,
};

use crate::{
  error::{AutoIdErr, Result, check_budget},
  model::{AutoIdKey, AutoIdKind},
  store::AutoIdStore,
  sysid::SysIdAllocator,
};

/// Capacity of the worker-to-Infra pool ring.
pub const DEFAULT_POOL_CAP: usize = 1_024;

/// Diagnostic of one reservation whose client stopped waiting for the reply.
///
/// The allocator may already have advanced the durable watermark, so the
/// identifiers are lost until the range becomes unused again. Recording the
/// key, domain and span lets operations account for the gap instead of
/// discovering it from a jump in the sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolAbandon {
  /// Sequence identity whose reservation was abandoned.
  pub key: AutoIdKey,
  /// Identifier domain of the reservation.
  pub kind: AutoIdKind,
  /// Number of reserved identifiers no client received, or zero after a reset.
  pub lost: u64,
}

/// One request served by [`AutoIdPoolServer`].
pub(crate) enum PoolMsg {
  /// Reserve `count` contiguous identifiers.
  Acquire {
    /// Sequence identity.
    key: AutoIdKey,
    /// Identifier domain.
    kind: AutoIdKind,
    /// Requested segment length.
    count: u64,
    /// Reply channel.
    reply: OneshotTx<Result<RangeInclusive<i64>>>,
  },
  /// Rewrite one watermark exactly, including a downward reset.
  Reset {
    /// Sequence identity.
    key: AutoIdKey,
    /// Identifier domain.
    kind: AutoIdKind,
    /// New watermark value.
    next_val: i64,
    /// Reply channel.
    reply: OneshotTx<Result<i64>>,
  },
}

/// Bounded multi-producer ring shared by every worker client.
pub(crate) type PoolRing = mpsc::Ring<PoolMsg>;

/// Infra-core endpoint that owns the durable allocator.
pub struct AutoIdPoolServer<S: AutoIdStore> {
  alloc: SysIdAllocator<S>,
  rx: AsyncRx<PoolRing>,
  closed: bool,
  abandoned_cnt: u64,
  last_abandon: Option<PoolAbandon>,
}

impl<S: AutoIdStore> AutoIdPoolServer<S> {
  /// Wraps one allocator and its consumer endpoint.
  #[inline]
  pub(crate) fn new(alloc: SysIdAllocator<S>, rx: AsyncRx<PoolRing>) -> Self {
    Self {
      alloc,
      rx,
      closed: false,
      abandoned_cnt: 0,
      last_abandon: None,
    }
  }

  /// Allocator owned by this server.
  #[inline]
  pub fn allocator(&self) -> &SysIdAllocator<S> {
    &self.alloc
  }

  /// Number of replies that could not be delivered to their client.
  #[inline]
  pub fn abandoned_cnt(&self) -> u64 {
    self.abandoned_cnt
  }

  /// Most recent abandoned reservation, when one was recorded.
  #[inline]
  pub fn last_abandon(&self) -> Option<PoolAbandon> {
    self.last_abandon
  }

  /// Serves at most one waiting request.
  ///
  /// Returns `false` once every client dropped its sender, which lets the Infra
  /// loop release the server instead of polling a closed ring.
  pub async fn serve_one(&mut self, now_ms: u64, budget: TimeoutBudget) -> Result<bool> {
    if self.closed {
      return Ok(false);
    }
    let msg = match self.rx.recv().await {
      Ok(msg) => msg,
      Err(_) => {
        self.closed = true;
        return Ok(false);
      }
    };
    match msg {
      PoolMsg::Acquire {
        key,
        kind,
        count,
        reply,
      } => {
        let out = self
          .alloc
          .alloc_range(key, kind, count, now_ms, budget)
          .await;
        if let Err(undelivered) = reply.send(out) {
          let lost = match undelivered.into_inner() {
            Ok(range) => range_len(&range),
            Err(_) => 0,
          };
          self.record_abandon(PoolAbandon { key, kind, lost });
        }
      }
      PoolMsg::Reset {
        key,
        kind,
        next_val,
        reply,
      } => {
        let out = self.alloc.reset(key, kind, next_val, budget).await;
        if reply.send(out).is_err() {
          self.record_abandon(PoolAbandon { key, kind, lost: 0 });
        }
      }
    }
    Ok(true)
  }

  /// Records one abandoned reservation and emits the return diagnostic.
  fn record_abandon(&mut self, diag: PoolAbandon) {
    self.abandoned_cnt = self.abandoned_cnt.saturating_add(1);
    self.last_abandon = Some(diag);
    log::warn!(
      "auto-id pool reply abandoned: key={:?} kind={:?} lost={}",
      diag.key,
      diag.kind,
      diag.lost
    );
  }
}

/// Number of identifiers covered by one inclusive range.
fn range_len(range: &RangeInclusive<i64>) -> u64 {
  u64::try_from(range.end().saturating_sub(*range.start()).saturating_add(1)).unwrap_or(u64::MAX)
}

/// Sendable worker endpoint of one pool ring.
#[derive(Clone)]
pub struct AutoIdPoolClient {
  tx: MAsyncTx<PoolRing>,
}

impl AutoIdPoolClient {
  /// Reserves `count` contiguous identifiers on the Infra core.
  pub async fn acquire(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    count: u64,
    budget: TimeoutBudget,
  ) -> Result<RangeInclusive<i64>> {
    check_budget(&budget)?;
    let (reply, rx) = oneshot::channel();
    let msg = PoolMsg::Acquire {
      key,
      kind,
      count,
      reply,
    };
    self.send_msg(msg, budget).await?;
    self.wait_reply(rx, budget, key, kind).await?
  }

  /// Rewrites one watermark on the Infra core, including a downward reset.
  pub async fn reset(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    next_val: i64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    check_budget(&budget)?;
    let (reply, rx) = oneshot::channel();
    let msg = PoolMsg::Reset {
      key,
      kind,
      next_val,
      reply,
    };
    self.send_msg(msg, budget).await?;
    self.wait_reply(rx, budget, key, kind).await?
  }

  /// Enqueues one request under the caller statement budget.
  async fn send_msg(&self, msg: PoolMsg, budget: TimeoutBudget) -> Result<()> {
    match budget.remaining_dur(Instant::now()) {
      Some(remaining) if !remaining.is_zero() => {
        match self.tx.send_with_timer(msg, sleep(remaining)).await {
          Ok(()) => Ok(()),
          Err(err) if err.is_timeout() => Err(timeout_err(budget)),
          Err(_) => Err(AutoIdErr::ChannelClosed),
        }
      }
      Some(_) => Err(timeout_err(budget)),
      None => self
        .tx
        .send(msg)
        .await
        .map_err(|_| AutoIdErr::ChannelClosed),
    }
  }

  /// Awaits one reply without outliving the caller statement budget.
  async fn wait_reply<T: Send>(
    &self,
    rx: OneshotRx<T>,
    budget: TimeoutBudget,
    key: AutoIdKey,
    kind: AutoIdKind,
  ) -> Result<T> {
    match budget.remaining_dur(Instant::now()) {
      Some(remaining) if !remaining.is_zero() => match select(rx, sleep(remaining)).await {
        Either::Left(reply) => reply.map_err(|_| AutoIdErr::ChannelClosed),
        Either::Right(()) => {
          log::warn!(
            "auto-id pool client abandoned its reply after budget expiry: key={key:?} kind={kind:?}"
          );
          Err(timeout_err(budget))
        }
      },
      Some(_) => Err(timeout_err(budget)),
      None => rx.await.map_err(|_| AutoIdErr::ChannelClosed),
    }
  }
}

/// Reports the timeout kind carried by an expired statement budget.
fn timeout_err(budget: TimeoutBudget) -> AutoIdErr {
  let kind = budget.expired_kind_or_default(Instant::now(), TimeoutKind::Statement);
  AutoIdErr::Kv(KvError::Timeout(kind))
}

/// Creates one bounded pool pair with [`DEFAULT_POOL_CAP`] slots.
pub fn pool_channel<S: AutoIdStore>(
  alloc: SysIdAllocator<S>,
) -> (AutoIdPoolServer<S>, AutoIdPoolClient) {
  pool_channel_with_cap(alloc, DEFAULT_POOL_CAP)
}

/// Creates one bounded pool pair with an explicit ring capacity.
pub fn pool_channel_with_cap<S: AutoIdStore>(
  alloc: SysIdAllocator<S>,
  cap: usize,
) -> (AutoIdPoolServer<S>, AutoIdPoolClient) {
  let (tx, rx) = mpsc::bounded_async::<PoolMsg>(cap.max(1));
  (AutoIdPoolServer::new(alloc, rx), AutoIdPoolClient { tx })
}
