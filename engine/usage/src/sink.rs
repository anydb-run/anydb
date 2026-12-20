//! Worker-side usage sink and Infra-core collector over one `hio::chan` ring.
//!
//! The collector accumulates CPU and storage deltas per `(owner, hour)` in
//! memory under a node-exclusive `(node_id, boot_epoch)` identity. Flushes
//! blind-overwrite only dirty keys in large concurrent batches with zero
//! `BatchGet` reads and zero cross-node conflicts. Retries are naturally
//! idempotent because every write carries the full cumulative total.

use core::{cell::Cell, result::Result as CoreResult, time::Duration};
use std::time::Instant;

use anydb_base::{
  Error as BaseError, Result as BaseResult, TimeoutBudget, UsageSlice, now_ms, random_fill,
};
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv::KvClient;
use hio::chan::{AsyncRx, MAsyncTx, OneshotTx, TryRecvErr, TrySendErr, mpsc, oneshot};
use hio_sync::AbortToken;

use crate::{
  TiKvUsageStore,
  bucket::{HOUR_MS, UsageRow, UsageTarget},
  cancel::{cold_fut, ensure_live, race},
  cpu::CpuBatch,
  error::{Error, Result},
  rollup::UsageRollup,
  storage::StorageBatch,
  store::UsageStore,
};

mod flush;
mod local;

pub use flush::{FlushDone, FlushJob, UsageBgFlusher, UsageBgSweeper};
pub use local::{
  LOCAL_USAGE_FLUSH_THRESHOLD, LOCAL_USAGE_HARD_CAP, LocalUsageBatch, LocalUsageKey, LocalUsageMap,
  LocalUsageValue,
};

/// Default number of messages one flush drains before persisting.
///
/// Drains all currently queued batches in one pass so a high-fanout window is
/// never split into trailing micro-batches.
pub const DEFAULT_FLUSH_DRAIN_LIMIT: usize = usize::MAX;
/// High-water ceiling for pending billing buckets before forcing an early flush.
///
/// Sized far above typical active-tenant fanout so the 60-300s batch window
/// remains stable instead of shattering into micro-batches.
pub const BILLING_HIGH_WATER_CAP: usize = 524_288;
/// Pending billing bucket count that triggers a post-flush epoch rotation.
pub const BILLING_ROTATE_CAP: usize = 1_048_576;
/// A failed target retries quickly instead of waiting a full reporting window.
const RETRY_DELAY: Duration = Duration::from_secs(5);
/// Only calibrate against PD `tso()` within this margin of a UTC hour boundary.
const HOUR_CALIBRATE_MARGIN_MS: u64 = 30_000;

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
  /// Converts this endpoint into a billing-only collector with an explicit
  /// node identity. The process `boot_epoch` is allocated lazily via
  /// [`UsageStore::writer_epoch`] on the first non-empty flush.
  #[inline]
  #[must_use]
  pub fn into_billing_collector(self, node_id: u64) -> UsageCollector {
    UsageCollector::new(self.rx, None, node_id).billing_only()
  }

  /// Converts this endpoint into a collector with an explicit node and boot epoch.
  #[inline]
  #[must_use]
  pub fn into_collector(self, node_id: u64, boot_epoch: u64) -> UsageCollector {
    UsageCollector::new(self.rx, Some(boot_epoch), node_id)
  }

  /// Ask the store for a boot epoch on the first non-empty flush.
  #[must_use]
  pub fn into_lazy_collector(self, node_id: u64) -> UsageCollector {
    UsageCollector::new(self.rx, None, node_id)
  }

  /// Awaits one delivered slice, honoring the timeout budget and abort token.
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
pub struct UsageSink {
  tx: MAsyncTx<UsageRing>,
  dropped_cnt: Cell<u64>,
}

impl UsageSink {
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

/// Infra-core receiver that accumulates CPU, storage and optional diagnostic rollups.
pub struct UsageCollector {
  rx: AsyncRx<UsageRing>,
  billing_only: bool,
  current_hour: u64,
  cpu: CpuBatch,
  rollup: UsageRollup,
  /// Cumulative diagnostic rollup used only when `!billing_only`.
  diag_rollup: UsageRollup,
  /// Unified cumulative storage occupancy batch flushed on the same cycle as CPU.
  pub storage: StorageBatch,
  closed: bool,
  node_id: u64,
  boot_epoch: Option<u64>,
  window_start: Option<Instant>,
  /// `(anchored_instant, anchored_wall_ms, anchored_physical_ms)`.
  clock_anchor: Option<(Instant, u64, u64)>,
  retry: bool,
  pending_ack_li: Vec<OneshotTx<Result<()>>>,
}

impl UsageCollector {
  /// Persist only sparse CPU and storage metering rows, without diagnostic rows.
  #[must_use]
  pub fn billing_only(mut self) -> Self {
    self.billing_only = true;
    self
  }

  #[inline]
  #[must_use]
  fn new(rx: AsyncRx<UsageRing>, boot_epoch: Option<u64>, node_id: u64) -> Self {
    Self {
      rx,
      billing_only: false,
      current_hour: 0,
      cpu: CpuBatch::default(),
      rollup: UsageRollup::new(),
      diag_rollup: UsageRollup::new(),
      storage: StorageBatch::default(),
      closed: false,
      node_id,
      boot_epoch,
      window_start: None,
      clock_anchor: None,
      retry: false,
      pending_ack_li: Vec::new(),
    }
  }

  /// Fold the slice returned by recv into this collector's shared batch.
  pub fn ingest(&mut self, slice: UsageSlice) {
    self.fold(slice);
  }

  /// Folds one worker-aggregated local usage batch directly into CPU, rollup
  /// and storage batches.
  pub fn ingest_local_batch(
    &mut self,
    batch: LocalUsageBatch,
    mut on_slice: impl FnMut(UsageSlice),
  ) -> usize {
    let mut dropped = 0_usize;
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
        dropped = dropped.saturating_add(1);
      }
    }
    dropped
  }

  fn fold(&mut self, mut slice: UsageSlice) -> bool {
    let billed = self.cpu.ingest(&slice);
    if self.billing_only {
      return billed;
    }
    slice.cpu_ns = 0;
    self.rollup.ingest(slice) || billed
  }

  /// Estimates the current PD physical clock from the local monotonic/wall anchor.
  fn estimated_physical_ms(&self, now: Instant) -> u64 {
    self.clock_anchor.map_or_else(now_ms, |(at, wall_at, base)| {
      let monotonic =
        u64::try_from(now.saturating_duration_since(at).as_millis()).unwrap_or(u64::MAX);
      let wall = now_ms().saturating_sub(wall_at);
      base.saturating_add(monotonic.max(wall))
    })
  }

  /// Whether PD `tso()` should be queried to calibrate the UTC hour boundary.
  fn needs_clock_calibration(&self, now: Instant) -> bool {
    let Some(_) = self.clock_anchor else {
      return true;
    };
    let est_ms = self.estimated_physical_ms(now);
    let est_hour = est_ms / HOUR_MS;
    if est_hour > self.current_hour {
      return true;
    }
    ((self.current_hour.saturating_add(1)).saturating_mul(HOUR_MS)).saturating_sub(est_ms)
      <= HOUR_CALIBRATE_MARGIN_MS
  }

  /// Unified flush deadline for CPU, storage and diagnostic buckets.
  pub fn flush_in(&mut self, now: Instant, interval: Duration) -> Option<Duration> {
    if !self.storage.is_ready()
      && self.cpu.is_empty()
      && self.rollup.is_empty()
      && self.pending_ack_li.is_empty()
      && !self.retry
    {
      self.window_start = None;
      return None;
    }
    let interval = if self.retry {
      interval.min(RETRY_DELAY)
    } else if !self.pending_ack_li.is_empty() || self.pending_high_water() {
      return Some(Duration::ZERO);
    } else {
      interval
    };
    let start = *self.window_start.get_or_insert(now);
    Some(interval.saturating_sub(now.saturating_duration_since(start)))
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
  pub fn drain_limit_with<F: FnMut(UsageSlice)>(&mut self, max_cnt: usize, on_slice: F) -> usize {
    self.drain_inner(max_cnt, on_slice, false)
  }

  /// Drains all remaining buffered messages on graceful shutdown.
  pub fn finish_input(&mut self, on_slice: impl FnMut(UsageSlice)) {
    self.drain_inner(usize::MAX, on_slice, true);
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

  /// Drops rolled-up buckets older than the hourly and daily retention floors.
  #[inline]
  pub fn prune_before(&mut self, min_hour: u64, min_day: u64) {
    self.rollup.prune_before(min_hour, min_day);
    self.diag_rollup.prune_before(min_hour, min_day);
    self.cpu.prune_before(min_hour);
    self.storage.prune_before(min_hour);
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

  /// Whether any pending map reached its high-water mark and a flush is due.
  #[inline]
  #[must_use]
  pub fn pending_high_water(&self) -> bool {
    self.cpu.high_water() || self.storage.high_water() || self.rollup.pending_high_water()
  }

  /// Whether every worker sender already dropped.
  #[inline]
  #[must_use]
  pub const fn is_closed(&self) -> bool {
    self.closed
  }
}

/// Creates a channel for a single writer at node zero.
#[must_use]
pub fn channel(cap: usize) -> (UsageSink, UsageCollector) {
  let (sender, receiver) = channel_pair(cap);
  (sender.sink(), receiver.into_lazy_collector(0))
}

/// Creates a bounded channel with an explicit node and boot epoch identity.
#[must_use]
pub fn channel_with_id(cap: usize, node_id: u64, boot_epoch: u64) -> (UsageSink, UsageCollector) {
  let (sender, receiver) = channel_pair(cap);
  (sender.sink(), receiver.into_collector(node_id, boot_epoch))
}

/// Draws one boot epoch from `fill`.
///
/// # Errors
///
/// Forwards the entropy source failure instead of substituting a predictable epoch.
pub fn boot_epoch_from<F: FnMut(&mut [u8]) -> BaseResult<()>>(mut fill: F) -> Result<u64> {
  let mut raw = [0_u8; 8];
  fill(&mut raw)?;
  Ok(u64::from_le_bytes(raw))
}

/// Boot epoch drawn from the OS CSPRNG.
///
/// # Errors
///
/// Forwards the operating-system entropy failure to the first flush.
pub(crate) fn default_boot_epoch() -> Result<u64> {
  boot_epoch_from(random_fill)
}
