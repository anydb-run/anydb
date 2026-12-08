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

use anydb_base::{EngineKind, Error as BaseError, TimeoutBudget, UsageSlice, now_us};
use anydb_engine_spi::UsageSinkSpi;
use hio::chan::{AsyncRx, MAsyncTx, OneshotTx, TryRecvErr, TrySendErr, mpsc, oneshot};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use crate::{
  bucket::{UsageRow, UsageTarget},
  cancel::{ensure_live, race},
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

/// Sendable producer endpoint of one worker-to-Infra usage ring.
///
/// Unlike [`UsageSink`], which owns a per-core drop counter and stays on the
/// worker that created it, this handle is `Send + Sync`, so the Infra core can
/// clone it and hand one [`UsageSink`] to every SQL worker core.
#[derive(Clone)]
pub struct UsageSender {
  tx: MAsyncTx<UsageRing>,
}

impl UsageSender {
  /// Creates a worker sink bound to this producer.
  #[inline]
  #[must_use]
  pub fn sink(&self) -> UsageSink {
    UsageSink::new(self.tx.clone())
  }
}

/// Sendable consumer endpoint of one worker-to-Infra usage ring.
pub struct UsageReceiver {
  rx: AsyncRx<UsageRing>,
}

impl UsageReceiver {
  /// Converts this endpoint into a collector with an explicit idempotency
  /// identity.
  #[inline]
  #[must_use]
  pub fn into_collector(self, node_id: u64, boot_epoch: u64) -> UsageCollector {
    UsageCollector::new(self.rx).with_identity(node_id, boot_epoch)
  }

  /// Awaits one delivered slice, honoring the timeout budget and abort token.
  ///
  /// A flush handshake carries no billing delta; it is acknowledged immediately
  /// so a worker waiting on [`UsageSinkSpi::flush`] is not left blocked.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Timeout`] or [`Error::Canceled`] when the wait ends, and
  /// [`Error::ChannelClosed`] after every producer dropped.
  pub async fn recv(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<UsageSlice>> {
    match race(budget, abort, self.rx.recv()).await? {
      Ok(UsageMsg::Slice(slice)) => Ok(Some(slice)),
      Ok(UsageMsg::Flush(ack_tx)) => {
        let _ = ack_tx.send(());
        Ok(None)
      }
      Err(_) => Err(Error::ChannelClosed),
    }
  }
}

/// Creates a bounded worker-to-Infra channel split across two sendable halves.
#[must_use]
pub fn channel_pair(cap: usize) -> (UsageSender, UsageReceiver) {
  let (tx, rx) = mpsc::bounded_async::<UsageMsg>(cap.max(1));
  (UsageSender { tx }, UsageReceiver { rx })
}

/// Worker-core sink that hands fixed-size slices to the Infra core.
///
/// The hot path performs one lock-free `try_send` and never allocates; a full
/// ring increments [`Self::dropped_cnt`] instead of blocking a SQL worker.
pub struct UsageSink {
  tx: MAsyncTx<UsageRing>,
  dropped_cnt: Cell<u64>,
}

impl UsageSink {
  /// Wraps one producer endpoint.
  #[inline]
  #[must_use]
  pub(crate) fn new(tx: MAsyncTx<UsageRing>) -> Self {
    Self {
      tx,
      dropped_cnt: Cell::new(0),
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
        self
          .dropped_cnt
          .set(self.dropped_cnt.get().saturating_add(1));
        false
      }
    }
  }

  async fn flush(&self) -> CoreResult<(), BaseError> {
    if self.tx.is_closed() {
      return Err(Error::ChannelClosed.into());
    }
    let (ack_tx, ack_rx) = oneshot::channel::<()>();
    match self.tx.try_send(UsageMsg::Flush(ack_tx)) {
      Ok(()) => {}
      Err(TrySendErr::Full(_)) => return Err(Error::Full.into()),
      Err(TrySendErr::Closed(_)) => return Err(Error::ChannelClosed.into()),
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

/// Targets currently in flight, in canonical engine order then `Sys`.
///
/// Retrying in a deterministic order keeps a partially committed flush
/// reproducible instead of following a hash iteration order.
fn ordered_in_flight_target_li(map: &HashMap<UsageTarget, InFlightBatch>) -> Vec<UsageTarget> {
  let mut target_li = Vec::with_capacity(map.len());
  for engine in EngineKind::ALL {
    let target = UsageTarget::Engine(engine);
    if map.contains_key(&target) {
      target_li.push(target);
    }
  }
  if map.contains_key(&UsageTarget::Sys) {
    target_li.push(UsageTarget::Sys);
  }
  target_li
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

  /// Drains at most `max_cnt` billable slices.
  ///
  /// Every non-zero slice, including a non-billable internal delta, is first
  /// handed to `on_slice` so a caller can mirror it to the admin rollup. Ignored
  /// slices do not consume the quota, so a continuous producer cannot pin the
  /// Infra core forever. Flush handshakes are parked for the next successful
  /// persist.
  pub fn drain_limit_with<F: FnMut(UsageSlice)>(
    &mut self,
    max_cnt: usize,
    mut on_slice: F,
  ) -> usize {
    let mut cnt = 0_usize;
    while cnt < max_cnt {
      match self.rx.try_recv() {
        Ok(UsageMsg::Slice(slice)) => {
          if !slice.is_zero() {
            on_slice(slice);
          }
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

  /// Drains at most `max_cnt` accepted slices and discards the mirror callback.
  pub fn drain_limit(&mut self, max_cnt: usize) -> usize {
    self.drain_limit_with(max_cnt, |_| {})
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
  /// Each target is bound to one fixed [`FlushToken`] that is allocated before
  /// the batch crosses an `.await`: the batch moves from [`UsageRollup`] into
  /// `in_flight` synchronously, so dropping this future leaves the exact rows
  /// and token in flight for an idempotent retry. A batch is removed from
  /// `in_flight` only after its store write returns `Ok(())`, so a dropped or
  /// failed write never loses a delta nor double counts it.
  ///
  /// A failed target stays in flight and does not block healthy targets: the
  /// remaining targets still persist, and new deltas of the failed target stay
  /// in the rollup for a later token. Every flush handshake parked before this
  /// call is acknowledged only after the whole pass reports `Ok`.
  ///
  /// # Errors
  ///
  /// Returns the first store, timeout or cancellation failure while keeping
  /// every uncommitted batch in flight.
  pub async fn flush<S: UsageStore>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    self.flush_with(store, budget, abort, |_| {}).await
  }

  /// Drains a bounded batch with a per-slice mirror callback and persists every
  /// pending target.
  ///
  /// The callback observes each freshly drained slice before the rollup folds
  /// it, so a caller can forward the same delta to the admin mirror without a
  /// second drain pass.
  ///
  /// # Errors
  ///
  /// Returns the first store, timeout or cancellation failure while keeping
  /// every uncommitted batch in flight.
  pub async fn flush_with<S: UsageStore, F: FnMut(UsageSlice)>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
    on_slice: F,
  ) -> Result<usize> {
    self.drain_limit_with(DEFAULT_FLUSH_DRAIN_LIMIT, on_slice);
    let mut cnt = 0_usize;
    let mut first_err: Option<Error> = None;
    // Phase 1: retry the batches already bound to a token. The entry stays in
    // `in_flight` across the store wait, so dropping this future preserves it.
    for target in ordered_in_flight_target_li(&self.in_flight) {
      if let Err(err) = ensure_live(budget, abort) {
        first_err.get_or_insert(err);
        break;
      }
      let Some(batch) = self.in_flight.get(&target) else {
        continue;
      };
      let token = batch.token;
      let row_cnt = batch.row_li.len();
      match store
        .merge_target(target, token, &batch.row_li, budget, abort)
        .await
      {
        Ok(()) => {
          self.in_flight.remove(&target);
          cnt = cnt.saturating_add(row_cnt);
        }
        Err(err) => {
          first_err.get_or_insert(err);
        }
      }
    }
    // Phase 2: promote fresh deltas of targets that are not currently in
    // flight. The rollup entry is committed only after the batch is already in
    // `in_flight`, with no `.await` in between, so a dropped future can neither
    // lose nor repeat the batch.
    if let Err(err) = ensure_live(budget, abort) {
      return Err(first_err.unwrap_or(err));
    }
    let fresh_batch_li = self.rollup.take_target_batch_li();
    let mut fresh_target_li = Vec::new();
    for (target, row_li) in fresh_batch_li {
      // A target still in flight after a failure keeps its new deltas in the
      // rollup for the next flush; only healthy or just-recovered targets move.
      if row_li.is_empty() || self.in_flight.contains_key(&target) {
        continue;
      }
      let token = self.next_token();
      self
        .in_flight
        .insert(target, InFlightBatch { token, row_li });
      self.rollup.commit_target(target);
      fresh_target_li.push(target);
    }
    // Phase 3: persist the freshly promoted batches under the same
    // cancel-safe rule: remove from `in_flight` only after a successful write.
    for target in fresh_target_li {
      if let Err(err) = ensure_live(budget, abort) {
        first_err.get_or_insert(err);
        break;
      }
      let Some(batch) = self.in_flight.get(&target) else {
        continue;
      };
      let token = batch.token;
      let row_cnt = batch.row_li.len();
      match store
        .merge_target(target, token, &batch.row_li, budget, abort)
        .await
      {
        Ok(()) => {
          self.in_flight.remove(&target);
          cnt = cnt.saturating_add(row_cnt);
        }
        Err(err) => {
          first_err.get_or_insert(err);
        }
      }
    }
    // Phase 4: keep every parked handshake until a pass is completely clean.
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

  /// Drops rolled-up buckets older than the hourly and daily retention floors,
  /// forwarding to [`UsageRollup::prune_before`].
  #[inline]
  pub fn prune_before(&mut self, min_hour: u64, min_day: u64) {
    self.rollup.prune_before(min_hour, min_day);
  }

  /// Accumulated buckets of this collector.
  #[inline]
  #[must_use]
  pub const fn rollup(&self) -> &UsageRollup {
    &self.rollup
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
  let (sender, receiver) = channel_pair(cap);
  (sender.sink(), receiver.into_collector(node_id, boot_epoch))
}

/// Boot epoch of a fresh collector; a restart writes a new sequence range.
fn default_boot_epoch() -> u64 {
  u64::try_from(now_us()).unwrap_or(0)
}
