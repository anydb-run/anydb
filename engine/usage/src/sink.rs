//! Worker-side usage sink and Infra-core collector over one `hio::chan` ring.
//!
//! The ring carries either a usage slice or a flush handshake. A worker records
//! a slice with one non-blocking `try_send`; an explicit flush enqueues a
//! oneshot acknowledgement and awaits it, so the caller observes the durable
//! write instead of a best-effort enqueue.
//!
//! The collector drains a bounded number of messages per flush, binds every
//! target batch to one fixed [`FlushToken`] and keeps a failed batch in flight:
//! a retry reuses the same token and defers newly ingested deltas to the next
//! token, so a partially committed keyspace is never double-counted.

use core::{cell::Cell, result::Result as CoreResult};

use anydb_base::{Error as BaseError, TimeoutBudget, UsageSlice, now_us};
use anydb_engine_spi::UsageSinkSpi;
use hio::chan::{AsyncRx, MAsyncTx, OneshotTx, TryRecvErr, TrySendErr, mpsc, oneshot};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use crate::{
  bucket::{UsageRow, UsageTarget},
  cancel::race,
  error::{Error, Result},
  rollup::UsageRollup,
  store::{FlushToken, UsageStore},
};

/// Default number of messages one flush drains before persisting.
pub const DEFAULT_FLUSH_DRAIN_LIMIT: usize = 4_096;

/// One message on the worker-to-Infra ring.
pub(crate) enum UsageMsg {
  /// One fixed-size usage slice.
  Slice(UsageSlice),
  /// A flush acknowledgement that must fire after the next durable write.
  Flush(OneshotTx<()>),
}

/// Bounded single-consumer ring shared by every worker sender.
pub(crate) type UsageRing = mpsc::Ring<UsageMsg>;

/// Worker-core sink that hands fixed-size slices to the Infra core.
///
/// The hot path performs one lock-free `try_send` and never allocates; a full
/// ring increments [`Self::dropped_cnt`] instead of blocking a SQL worker.
pub struct UsageSink {
  tx: MAsyncTx<UsageRing>,
  dropped_cnt: Cell<u64>,
  closed: Cell<bool>,
}

impl UsageSink {
  /// Wraps one producer endpoint.
  #[inline]
  #[must_use]
  pub(crate) fn new(tx: MAsyncTx<UsageRing>) -> Self {
    Self {
      tx,
      dropped_cnt: Cell::new(0),
      closed: Cell::new(false),
    }
  }

  /// Creates another producer endpoint with its own drop counter.
  #[inline]
  #[must_use]
  pub fn clone_sink(&self) -> Self {
    Self::new(self.tx.clone())
  }

  /// Number of slices dropped because the ring was full or closed.
  #[inline]
  #[must_use]
  pub fn dropped_cnt(&self) -> u64 {
    self.dropped_cnt.get()
  }
}

impl Clone for UsageSink {
  fn clone(&self) -> Self {
    self.clone_sink()
  }
}

impl UsageSinkSpi for UsageSink {
  fn record_slice(&self, slice: UsageSlice) -> bool {
    if slice.is_zero() || slice.engine().is_none() {
      return true;
    }
    match self.tx.try_send(UsageMsg::Slice(slice)) {
      Ok(()) => true,
      Err(TrySendErr::Full(_)) => {
        self
          .dropped_cnt
          .set(self.dropped_cnt.get().saturating_add(1));
        false
      }
      Err(TrySendErr::Closed(_)) => {
        self.closed.set(true);
        self
          .dropped_cnt
          .set(self.dropped_cnt.get().saturating_add(1));
        false
      }
    }
  }

  async fn flush(&self) -> CoreResult<(), BaseError> {
    if self.tx.is_closed() {
      self.closed.set(true);
      return Err(Error::ChannelClosed.into());
    }
    let (ack_tx, ack_rx) = oneshot::channel::<()>();
    match self.tx.try_send(UsageMsg::Flush(ack_tx)) {
      Ok(()) => {}
      Err(TrySendErr::Full(_) | TrySendErr::Closed(_)) => {
        return Err(Error::ChannelClosed.into());
      }
    }
    ack_rx.await.map_err(|_| Error::ChannelClosed)?;
    Ok(())
  }
}

/// One fixed batch already handed to a store, kept for an idempotent retry.
struct InFlightBatch {
  token: FlushToken,
  row_li: Vec<UsageRow>,
}

/// Infra-core receiver that folds slices into a [`UsageRollup`].
pub struct UsageCollector {
  rx: AsyncRx<UsageRing>,
  rollup: UsageRollup,
  closed: bool,
  node_id: u64,
  boot_epoch: u64,
  next_seq: u64,
  pending_ack_li: Vec<OneshotTx<()>>,
  in_flight: HashMap<UsageTarget, InFlightBatch>,
}

impl UsageCollector {
  /// Wraps one consumer endpoint with a fresh idempotency identity.
  #[inline]
  #[must_use]
  pub(crate) fn new(rx: AsyncRx<UsageRing>) -> Self {
    Self {
      rx,
      rollup: UsageRollup::new(),
      closed: false,
      node_id: 0,
      boot_epoch: default_boot_epoch(),
      next_seq: 0,
      pending_ack_li: Vec::new(),
      in_flight: HashMap::new(),
    }
  }

  /// Replaces the persisted idempotency identity of this collector.
  #[inline]
  #[must_use]
  pub fn with_identity(mut self, node_id: u64, boot_epoch: u64) -> Self {
    self.node_id = node_id;
    self.boot_epoch = boot_epoch;
    self
  }

  /// Drains every ready message, returning how many billable slices were folded.
  pub fn drain(&mut self) -> usize {
    self.drain_limit(usize::MAX)
  }

  /// Drains at most `max_cnt` accepted slices.
  ///
  /// Ignored slices do not consume the quota, so a continuous producer cannot
  /// pin the Infra core forever. Flush handshakes are parked for the next
  /// successful persist.
  pub fn drain_limit(&mut self, max_cnt: usize) -> usize {
    let mut cnt = 0_usize;
    while cnt < max_cnt {
      match self.rx.try_recv() {
        Ok(UsageMsg::Slice(slice)) => {
          if self.rollup.ingest(slice) {
            cnt = cnt.saturating_add(1);
          }
        }
        Ok(UsageMsg::Flush(ack_tx)) => self.pending_ack_li.push(ack_tx),
        Err(TryRecvErr::Empty) => break,
        Err(TryRecvErr::Closed) => {
          self.closed = true;
          break;
        }
      }
    }
    cnt
  }

  /// Awaits one delivered slice, honoring the timeout budget and abort token.
  ///
  /// A flush handshake is parked and reported as `None`; the caller then runs
  /// [`Self::flush`] to serve it.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Timeout`] or [`Error::Canceled`] when the wait ends.
  pub async fn recv(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<UsageSlice>> {
    let msg = race(budget, abort, self.rx.recv()).await?;
    match msg {
      Ok(UsageMsg::Slice(slice)) => Ok(Some(slice)),
      Ok(UsageMsg::Flush(ack_tx)) => {
        self.pending_ack_li.push(ack_tx);
        Ok(None)
      }
      Err(_) => {
        self.closed = true;
        Ok(None)
      }
    }
  }

  /// Drains a bounded batch and persists every pending target.
  ///
  /// Each target is bound to one fixed [`FlushToken`]. A failed batch stays in
  /// flight so the next call retries the exact same token and rows; new deltas
  /// are deferred to a later token. Every flush handshake parked before this
  /// call is acknowledged after the durable write succeeds.
  ///
  /// # Errors
  ///
  /// Forwards the store failure while keeping the uncommitted batch in flight.
  pub async fn flush<S: UsageStore>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    self.drain_limit(DEFAULT_FLUSH_DRAIN_LIMIT);
    let mut cnt = 0_usize;
    let mut first_err: Option<Error> = None;
    let target_li: Vec<UsageTarget> = self.in_flight.keys().copied().collect();
    for target in target_li {
      let Some(batch) = self.in_flight.remove(&target) else {
        continue;
      };
      match store
        .merge_target(target, batch.token, &batch.row_li, budget, abort)
        .await
      {
        Ok(()) => cnt = cnt.saturating_add(batch.row_li.len()),
        Err(err) => {
          self.in_flight.insert(target, batch);
          first_err.get_or_insert(err);
        }
      }
    }
    // An in-flight target still owns a token: keep new deltas pending until the
    // retry commits so they are never folded into an already attempted token.
    if let Some(err) = first_err {
      return Err(err);
    }
    let batch_li = self.rollup.take_target_batch_li();
    let exported_target_li: Vec<UsageTarget> = batch_li.iter().map(|(target, _)| *target).collect();
    // The export covers every pending row, and no ingestion can interleave
    // while `flush` holds `&mut self`, so committing each target now drains
    // exactly the exported deltas.
    for target in exported_target_li {
      self.rollup.commit_target(target);
    }
    for (target, row_li) in batch_li {
      if row_li.is_empty() {
        continue;
      }
      let token = self.next_token();
      let batch = InFlightBatch { token, row_li };
      match store
        .merge_target(target, batch.token, &batch.row_li, budget, abort)
        .await
      {
        Ok(()) => cnt = cnt.saturating_add(batch.row_li.len()),
        Err(err) => {
          self.in_flight.insert(target, batch);
          first_err.get_or_insert(err);
        }
      }
    }
    if let Some(err) = first_err {
      return Err(err);
    }
    for ack_tx in self.pending_ack_li.drain(..) {
      let _ = ack_tx.send(());
    }
    Ok(cnt)
  }

  /// Allocates the next monotonic sequence of this writer.
  fn next_token(&mut self) -> FlushToken {
    self.next_seq = self.next_seq.saturating_add(1);
    FlushToken {
      node_id: self.node_id,
      boot_epoch: self.boot_epoch,
      seq: self.next_seq,
    }
  }

  /// Accumulated buckets of this collector.
  #[inline]
  #[must_use]
  pub const fn rollup(&self) -> &UsageRollup {
    &self.rollup
  }

  /// Mutable accumulated buckets of this collector.
  #[inline]
  pub fn rollup_mut(&mut self) -> &mut UsageRollup {
    &mut self.rollup
  }

  /// Whether every worker sender already dropped.
  #[inline]
  #[must_use]
  pub const fn is_closed(&self) -> bool {
    self.closed
  }
}

/// Creates a bounded worker-to-Infra usage channel with a fresh identity.
#[must_use]
pub fn channel(cap: usize) -> (UsageSink, UsageCollector) {
  channel_with_id(cap, 0, default_boot_epoch())
}

/// Creates a bounded channel with an explicit idempotency identity.
#[must_use]
pub fn channel_with_id(cap: usize, node_id: u64, boot_epoch: u64) -> (UsageSink, UsageCollector) {
  let (tx, rx) = mpsc::bounded_async::<UsageMsg>(cap.max(1));
  (
    UsageSink::new(tx),
    UsageCollector::new(rx).with_identity(node_id, boot_epoch),
  )
}

/// Boot epoch of a fresh collector; a restart writes a new sequence range.
fn default_boot_epoch() -> u64 {
  u64::try_from(now_us()).unwrap_or(0)
}
