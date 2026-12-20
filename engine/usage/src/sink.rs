//! Worker-side usage sink and Infra-core collector over one `hio::chan` ring.
//!
//! The ring carries either a usage slice or a flush handshake. A worker records
//! a slice with one non-blocking `try_send`; an explicit flush enqueues a
//! oneshot acknowledgement and awaits it, so the caller observes the durable
//! write instead of a best-effort enqueue. Only [`UsageCollector`] owns a store
//! and can confirm durability: a plain [`UsageReceiver`] rejects every flush
//! instead of acknowledging one it never persisted.
//!
//! The collector drains a bounded number of messages per flush, binds every
//! target batch to one fixed [`FlushToken`] and keeps a failed batch in flight:
//! a retry reuses the same token and defers newly ingested deltas to the next
//! token, so a partially committed keyspace is never double-counted.

use core::{cell::Cell, result::Result as CoreResult, time::Duration};
use std::time::Instant;

use anydb_base::{
  EngineKind, Error as BaseError, Result as BaseResult, TimeoutBudget, UsageSlice, now_ms,
  random_fill, tso_physical_ms,
};
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv::KvClient;
use hio::chan::{AsyncRx, MAsyncTx, OneshotTx, TryRecvErr, TrySendErr, mpsc, oneshot};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use crate::{
  ENGINE_CNT, TiKvUsageStore,
  bucket::{HOUR_MS, UsageRow, UsageTarget},
  cancel::{cold_fut, ensure_live, race},
  cpu::CpuBatch,
  error::{Error, Result},
  progress::{Checkpoint, MeterWriter},
  rollup::UsageRollup,
  storage::{StorageBatch, StorageGapKind},
  store::{FlushToken, UsageStore},
};

mod flush;
mod local;

use flush::InFlightBatch;
pub use local::{
  LOCAL_USAGE_FLUSH_THRESHOLD, LOCAL_USAGE_HARD_CAP, LocalUsageBatch, LocalUsageKey, LocalUsageMap,
  LocalUsageValue,
};

/// Default number of messages one flush drains before persisting.
pub const DEFAULT_FLUSH_DRAIN_LIMIT: usize = 4_096;
/// A failed target must not wait a full reporting window under load.
const RETRY_DELAY: Duration = Duration::from_secs(5);

/// One message on the worker-to-Infra ring.
pub(crate) enum UsageMsg {
  /// One fixed-size usage slice.
  Slice(UsageSlice),
  /// One worker-aggregated usage batch transferred via `mem::take`.
  Batch(LocalUsageBatch),
  /// A flush acknowledgement that must fire after the next durable write.
  Flush(OneshotTx<Result<()>>),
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
  /// Bind the producer registered before the business listener opened.
  #[must_use]
  pub fn into_metered(self, writer: MeterWriter) -> UsageCollector {
    let mut collector = self
      .into_collector(writer.node_id, writer.epoch)
      .billing_only();
    collector.floor_hour = writer.hour;
    collector.storage.seal_before(writer.hour);
    collector.clock_anchor = Some((Instant::now(), now_ms(), tso_physical_ms(writer.epoch)));
    collector.writer = Some(writer);
    collector
  }

  /// Converts this endpoint into a collector with an explicit idempotency
  /// identity.
  #[inline]
  #[must_use]
  pub fn into_collector(self, node_id: u64, boot_epoch: u64) -> UsageCollector {
    UsageCollector::new(self.rx, Some(boot_epoch), node_id)
  }

  /// Ask the store for an epoch on the first non-empty flush.
  #[must_use]
  pub fn into_lazy_collector(self, node_id: u64) -> UsageCollector {
    UsageCollector::new(self.rx, None, node_id)
  }

  /// Awaits one delivered slice, honoring the timeout budget and abort token.
  ///
  /// A flush handshake carries no billing delta. This receiver owns no store,
  /// so it answers the handshake with [`Error::NotDurable`] instead of a false
  /// success: production billing must pass this endpoint through
  /// [`Self::into_collector`], whose flush acknowledges after the durable write.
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
      Ok(UsageMsg::Batch(_)) => Ok(None),
      Ok(UsageMsg::Flush(ack_tx)) => {
        let _ = ack_tx.send(Err(Error::NotDurable));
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

  /// A stopped collector cannot account for new commands.
  #[must_use]
  pub fn is_closed(&self) -> bool {
    self.tx.is_closed()
  }

  /// Wait only for a free ring slot after a non-blocking handoff failed.
  /// Cancellation leaves the caller's copy available for another attempt.
  ///
  /// # Errors
  /// Fails when the collector has closed.
  pub async fn retry_slice(&self, slice: UsageSlice) -> BaseResult<()> {
    self
      .tx
      .send(UsageMsg::Slice(slice))
      .await
      .map_err(|_| Error::ChannelClosed.into())
  }

  /// Sends one pre-aggregated local usage batch without blocking.
  ///
  /// # Errors
  /// Returns ownership of the batch so the worker can keep aggregating locally.
  pub fn try_send_batch(&self, batch: LocalUsageBatch) -> CoreResult<(), LocalUsageBatch> {
    if batch.is_empty() {
      return Ok(());
    }
    match self.tx.try_send(UsageMsg::Batch(batch)) {
      Ok(()) => Ok(()),
      Err(TrySendErr::Full(UsageMsg::Batch(batch)) | TrySendErr::Closed(UsageMsg::Batch(batch))) => {
        Err(batch)
      }
      Err(_) => Ok(()),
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
    if self.tx.try_send(UsageMsg::Slice(slice)).is_ok() {
      return true;
    }
    self
      .dropped_cnt
      .set(self.dropped_cnt.get().saturating_add(1));
    false
  }

  async fn flush(&self) -> CoreResult<(), BaseError> {
    let (ack_tx, ack_rx) = oneshot::channel::<Result<()>>();
    // Backpressure instead of a false success: a full ring parks the handshake
    // until the Infra core makes room, then the acknowledgement waits for the
    // actual durable write rather than for the enqueue.
    self
      .tx
      .send(UsageMsg::Flush(ack_tx))
      .await
      .map_err(|_| Error::ChannelClosed)?;
    match ack_rx.await.map_err(|_| Error::ChannelClosed)? {
      Ok(()) => Ok(()),
      Err(err) => Err(err.into()),
    }
  }
}

/// Infra-core receiver that folds slices into a [`UsageRollup`].
pub struct UsageCollector {
  rx: AsyncRx<UsageRing>,
  billing_only: bool,
  writer: Option<MeterWriter>,
  floor_hour: u64,
  closing: Option<Checkpoint>,
  cpu: CpuBatch,
  rollup: UsageRollup,
  /// Storage input sealed by the committed change stream.
  pub storage: StorageBatch,
  closed: bool,
  node_id: u64,
  boot_epoch: Option<u64>,
  // Independent of hash traversal and the set of other active engines.
  seq: [u64; ENGINE_CNT + 1],
  window_start: Option<Instant>,
  /// Last observed TSO physical millisecond, local instant and wall clock.
  clock_anchor: Option<(Instant, u64, u64)>,
  retry: bool,
  fenced: bool,
  pending_ack_li: Vec<OneshotTx<Result<()>>>,
  in_flight: HashMap<UsageTarget, InFlightBatch>,
}

impl UsageCollector {
  /// Servers already mirror diagnostics to the admin rollup. Persist only
  /// sparse metering deltas, without building another set of diagnostic rows.
  #[must_use]
  pub fn billing_only(mut self) -> Self {
    self.billing_only = true;
    self
  }

  /// Wraps one consumer endpoint with an explicit idempotency source.
  #[inline]
  #[must_use]
  fn new(rx: AsyncRx<UsageRing>, boot_epoch: Option<u64>, node_id: u64) -> Self {
    Self {
      rx,
      billing_only: false,
      writer: None,
      floor_hour: 0,
      closing: None,
      cpu: CpuBatch::default(),
      rollup: UsageRollup::new(),
      storage: StorageBatch::default(),
      closed: false,
      node_id,
      boot_epoch,
      seq: [0; ENGINE_CNT + 1],
      window_start: None,
      clock_anchor: None,
      retry: false,
      fenced: false,
      pending_ack_li: Vec::new(),
      in_flight: HashMap::new(),
    }
  }

  /// Fold the slice returned by recv into this collector's shared batch.
  pub fn ingest(&mut self, slice: UsageSlice) {
    self.fold(slice);
  }

  /// Folds one worker-aggregated local usage batch directly into CPU, rollup
  /// and storage batches without intermediate `Vec<StorageTransition>` copies.
  ///
  /// Returns the number of storage deltas rejected and recorded as gaps.
  pub fn ingest_local_batch(
    &mut self,
    batch: LocalUsageBatch,
    mut on_slice: impl FnMut(UsageSlice),
  ) -> usize {
    let mut rejected = 0_usize;
    for (key, value) in batch {
      if let Some(slice) = value.to_slice(key) {
        on_slice(slice);
        self.fold(slice);
      }
      if value.has_storage()
        && let Some(owner) = key.owner()
        && self
          .storage
          .record_preaggregated(
            owner,
            key.hour,
            value.storage_max_at_ms,
            value.storage_net_byte,
            value.storage_weighted_byte_ms,
          )
          .is_err()
      {
        rejected = rejected.saturating_add(1);
        let _ = self
          .storage
          .record_gap(owner, key.hour, StorageGapKind::Rejected);
      }
    }
    rejected
  }

  fn fold(&mut self, mut slice: UsageSlice) -> bool {
    // Keep storage out of the per-minute diagnostic writes. The mirror
    // observes the original slice before it reaches this point.
    // A delayed handoff may not reopen an already sealed hour. Keep the
    // original worker timestamp untouched in the diagnostic mirror.
    if self.writer.is_some() {
      slice.window_start_ms = slice.window_start_ms.max(self.floor_hour * HOUR_MS);
    }
    let billed = self.cpu.ingest(&slice);
    if self.billing_only {
      return billed;
    }
    slice.cpu_ns = 0;
    self.rollup.ingest(slice) || billed
  }

  /// One window for all organizations. New deltas never postpone its deadline.
  /// An idle registered collector wakes only for its hourly checkpoint.
  pub fn flush_in(&mut self, now: Instant, interval: Duration) -> Option<Duration> {
    if self.fenced {
      return None;
    }
    let wait = self.writer.as_ref().map(|writer| {
      let physical_ms = self
        .clock_anchor
        .map_or_else(now_ms, |(at, wall_at, base)| {
          let monotonic =
            u64::try_from(now.saturating_duration_since(at).as_millis()).unwrap_or(u64::MAX);
          let wall = now_ms().saturating_sub(wall_at);
          base.saturating_add(monotonic.max(wall))
        });
      Duration::from_millis(
        ((writer.hour + 1) * HOUR_MS)
          .saturating_sub(physical_ms)
          .min(HOUR_MS),
      )
    });
    if !self.storage.is_ready()
      && self.cpu.is_empty()
      && self.rollup.is_empty()
      && self.in_flight.is_empty()
      && self.pending_ack_li.is_empty()
      && !self.retry
    {
      self.window_start = None;
      return wait;
    }
    let interval = if self.retry {
      interval.min(RETRY_DELAY)
    } else if self.storage.is_ready()
      || !self.pending_ack_li.is_empty()
      || self.pending_high_water()
    {
      return Some(Duration::ZERO);
    } else {
      interval
    };
    let start = *self.window_start.get_or_insert(now);
    let batch_wait = interval.saturating_sub(now.saturating_duration_since(start));
    Some(if self.retry {
      batch_wait
    } else {
      wait.map_or(batch_wait, |delay| batch_wait.min(delay))
    })
  }

  /// Re-arm after a failed write or an unavailable target without spinning.
  pub fn defer_retry(&mut self) {
    self.retry = true;
    self.window_start = None;
  }

  /// Drains every ready message, returning how many billable slices were folded.
  pub fn drain(&mut self) -> usize {
    self.drain_limit(usize::MAX)
  }

  /// Drains at most `max_cnt` ring messages and folds the billable ones.
  ///
  /// Every non-zero slice, including a non-billable internal delta, is first
  /// handed to `on_slice` so a caller can mirror it to the admin rollup. Every
  /// dequeued message, including an ignored slice and a flush handshake, counts
  /// against the quota, so a continuous internal-only or handshake producer can
  /// never pin the Infra core forever. Flush handshakes are parked for the next
  /// successful persist.
  ///
  /// Returns the number of billable slices folded, which may be smaller than
  /// the number of dequeued messages.
  pub fn drain_limit_with<F: FnMut(UsageSlice)>(&mut self, max_cnt: usize, on_slice: F) -> usize {
    self.drain_inner(max_cnt, on_slice, false)
  }

  /// Producers have stopped. Drain the bounded tail even if an earlier
  /// failure paused normal reception, then include the open storage hour.
  pub fn finish_input(&mut self, on_slice: impl FnMut(UsageSlice)) {
    self.closing = Some(Checkpoint::Close);
    self.drain_inner(usize::MAX, on_slice, true);
    self.storage.stage_pending();
  }

  /// Persist the available tail without certifying a missing worker.
  pub fn interrupt_input(&mut self) {
    self.closing = Some(Checkpoint::Lost);
    self.storage.stage_pending();
  }

  fn drain_inner(
    &mut self,
    max_cnt: usize,
    mut on_slice: impl FnMut(UsageSlice),
    shutdown: bool,
  ) -> usize {
    let mut seen = 0_usize;
    let mut folded = 0_usize;
    while seen < max_cnt && (shutdown || !self.backpressured()) {
      match self.rx.try_recv() {
        Ok(UsageMsg::Slice(slice)) => {
          if !slice.is_zero() {
            on_slice(slice);
          }
          if self.fold(slice) {
            folded = folded.saturating_add(1);
          }
        }
        Ok(UsageMsg::Batch(batch)) => {
          let batch_len = batch.len();
          self.ingest_local_batch(batch, &mut on_slice);
          folded = folded.saturating_add(batch_len);
        }
        Ok(UsageMsg::Flush(ack_tx)) if self.fenced => {
          let _ = ack_tx.send(Err(Error::StaleWriter));
        }
        Ok(UsageMsg::Flush(ack_tx)) => self.pending_ack_li.push(ack_tx),
        Err(TryRecvErr::Empty) => break,
        Err(TryRecvErr::Closed) => {
          self.closed = true;
          break;
        }
      }
      seen = seen.saturating_add(1);
    }
    folded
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
    if self.fenced {
      return Err(Error::StaleWriter);
    }
    let msg = race(budget, abort, self.rx.recv()).await?;
    match msg {
      Ok(UsageMsg::Slice(slice)) => Ok(Some(slice)),
      Ok(UsageMsg::Batch(batch)) => {
        self.ingest_local_batch(batch, |_| {});
        Ok(None)
      }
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

  /// Leave further messages on the bounded ring during a prolonged outage.
  pub fn backpressured(&self) -> bool {
    self.retry && self.cpu.high_water()
  }

  /// Whether a pending map reached its high-water mark and a flush is due.
  #[inline]
  #[must_use]
  pub fn pending_high_water(&self) -> bool {
    self.cpu.high_water() || self.rollup.pending_high_water()
  }

  /// Whether every worker sender already dropped.
  #[inline]
  #[must_use]
  pub const fn is_closed(&self) -> bool {
    self.closed
  }
}

/// Creates a channel for a single writer at node zero. Production workers
/// must supply distinct node IDs when they share a target.
#[must_use]
pub fn channel(cap: usize) -> (UsageSink, UsageCollector) {
  let (sender, receiver) = channel_pair(cap);
  (sender.sink(), receiver.into_lazy_collector(0))
}

/// Creates a bounded channel with an explicit idempotency identity.
#[must_use]
pub fn channel_with_id(cap: usize, node_id: u64, boot_epoch: u64) -> (UsageSink, UsageCollector) {
  let (sender, receiver) = channel_pair(cap);
  (sender.sink(), receiver.into_collector(node_id, boot_epoch))
}

/// Draws one boot epoch from `fill`.
///
/// The epoch comes from the operating-system CSPRNG instead of the wall clock,
/// so two restarts within one clock tick still never share a sequence range.
///
/// # Errors
///
/// Forwards the entropy source failure instead of substituting a predictable
/// epoch; a writer without an epoch must refuse to bill.
pub fn boot_epoch_from<F: FnMut(&mut [u8]) -> BaseResult<()>>(mut fill: F) -> Result<u64> {
  let mut raw = [0_u8; 8];
  fill(&mut raw)?;
  Ok(u64::from_le_bytes(raw))
}

/// Boot epoch of a collector that was not given an explicit identity.
///
/// # Errors
///
/// Forwards the operating-system entropy failure to the first flush.
pub(crate) fn default_boot_epoch() -> Result<u64> {
  boot_epoch_from(random_fill)
}
