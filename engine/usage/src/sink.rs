//! Worker-to-Infra raw usage channel, unified batch and collector.

use core::{cell::Cell, mem::take, result::Result as CoreResult, time::Duration};
use std::time::Instant;

use anydb_base::{Result as BaseResult, TimeoutBudget, now_ms, random_fill};
use anydb_spi_type::EngineId;
use hio_chan::{
  AsyncRx, MAsyncTx, SendTimeoutErr, TryRecvErr, TrySendErr, mpsc, oneshot, oneshot::OneshotTx,
};
use hio_sync::AbortToken;

use crate::{
  HOUR_MS, SETTLE_GRACE_MS,
  bucket::UsageTarget,
  cancel::{ensure_live, race},
  error::{Error, Result},
  meta::{LocalMetaUsageBatch, UnifiedMetaUsageBatch},
  store::UsageStore,
};

#[inline]
pub(super) fn hash_usage_bucket_key(key: UsageBucketKey) -> u64 {
  let mut buf = [0_u8; 32];
  buf[..8].copy_from_slice(&key.0.get().to_be_bytes());
  buf[8..16].copy_from_slice(&key.1.get().to_be_bytes());
  buf[16..24].copy_from_slice(&key.2.get().to_be_bytes());
  buf[24..32].copy_from_slice(&key.3.to_be_bytes());
  ihash::hash64(&buf)
}

mod batch;
mod local;

pub use batch::{
  BILLING_HARD_CAP, BILLING_HIGH_WATER_CAP, BILLING_ROTATE_CAP, UnifiedUsageBatch, UsageBucketKey,
};
pub use local::{
  LOCAL_USAGE_FLUSH_THRESHOLD, LOCAL_USAGE_HARD_CAP, LocalUsageBatch, LocalUsageKey, LocalUsageMap,
};

mod job;
use job::build_rows;

/// Default flush period assumed before the runtime supplies its real interval.
pub const DEFAULT_USAGE_FLUSH_INTERVAL_MS: u64 = 120_000;
/// A failed target retries quickly instead of waiting a full reporting window.
const RETRY_DELAY: Duration = Duration::from_secs(5);

/// One message on the worker-to-Infra ring.
pub(crate) enum UsageMsg {
  /// One worker-aggregated raw usage batch transferred via `mem::take`.
  Batch(LocalUsageBatch),
  /// One worker-aggregated metadata usage batch transferred via `mem::take`.
  MetaBatch(LocalMetaUsageBatch),
  /// A flush acknowledgement that fires after the next durable write.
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
  /// Converts this endpoint into a collector with an explicit node identity.
  #[inline]
  #[must_use]
  pub fn into_collector(self, node_id: u64) -> UsageCollector {
    UsageCollector::new(self.rx, None, node_id)
  }

  /// Converts this endpoint into a collector with explicit node, epoch and engine.
  #[inline]
  #[must_use]
  pub fn into_collector_with_id(
    self,
    node_id: u64,
    boot_epoch: u64,
    engine: EngineId,
  ) -> UsageCollector {
    UsageCollector::new(self.rx, Some(boot_epoch), node_id).with_engine(engine)
  }
}

/// Creates a bounded worker-to-Infra channel split across two sendable halves.
#[must_use]
pub fn channel_pair(cap: usize) -> (UsageSender, UsageReceiver) {
  let (tx, rx) = mpsc::bounded_async::<UsageMsg>(cap.max(1));
  (UsageSender { tx }, UsageReceiver { rx })
}

/// Worker-core sink that hands aggregated batches to the Infra core.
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

  /// Sends one pre-aggregated worker batch without blocking.
  ///
  /// Returns ownership of the batch when the ring is full or closed.
  pub fn try_send_batch(&self, batch: LocalUsageBatch) -> CoreResult<(), LocalUsageBatch> {
    if batch.is_empty() {
      return Ok(());
    }
    match self.tx.try_send(UsageMsg::Batch(batch)) {
      Ok(()) => Ok(()),
      Err(
        TrySendErr::Full(UsageMsg::Batch(batch)) | TrySendErr::Closed(UsageMsg::Batch(batch)),
      ) => Err(batch),
      Err(_) => Ok(()),
    }
  }

  /// Sends one pre-aggregated worker metadata batch without blocking.
  ///
  /// Returns ownership of the batch when the ring is full or closed.
  pub fn try_send_meta_batch(
    &self,
    batch: LocalMetaUsageBatch,
  ) -> CoreResult<(), LocalMetaUsageBatch> {
    if batch.is_empty() {
      return Ok(());
    }
    match self.tx.try_send(UsageMsg::MetaBatch(batch)) {
      Ok(()) => Ok(()),
      Err(
        TrySendErr::Full(UsageMsg::MetaBatch(batch))
        | TrySendErr::Closed(UsageMsg::MetaBatch(batch)),
      ) => Err(batch),
      Err(_) => Ok(()),
    }
  }

  /// Sends one pre-aggregated worker metadata batch asynchronously until `wait` expires.
  ///
  /// Returns ownership of the batch when the wait elapses or the collector closes.
  pub async fn send_meta_batch_timeout(
    &self,
    batch: LocalMetaUsageBatch,
    wait: Duration,
  ) -> CoreResult<(), LocalMetaUsageBatch> {
    if batch.is_empty() {
      return Ok(());
    }
    match self.tx.send_timeout(UsageMsg::MetaBatch(batch), wait).await {
      Ok(()) => Ok(()),
      Err(
        SendTimeoutErr::Timeout(UsageMsg::MetaBatch(batch))
        | SendTimeoutErr::Closed(UsageMsg::MetaBatch(batch)),
      ) => Err(batch),
      Err(_) => Ok(()),
    }
  }

  /// Creates another producer endpoint with its own drop counter.
  #[inline]
  #[must_use]
  pub fn clone_sink(&self) -> Self {
    Self::new(self.tx.clone())
  }

  /// Number of batches dropped because the ring was full or closed.
  #[inline]
  #[must_use]
  pub fn dropped_cnt(&self) -> u64 {
    self.dropped_cnt.get()
  }

  fn note_drop(&self) {
    self
      .dropped_cnt
      .set(self.dropped_cnt.get().saturating_add(1));
  }
}

impl Clone for UsageSink {
  fn clone(&self) -> Self {
    self.clone_sink()
  }
}

impl UsageSink {
  /// Flushes accumulated raw usage deltas to durable storage or the aggregator.
  pub async fn flush(&self) -> Result<()> {
    let (ack_tx, ack_rx) = oneshot::channel::<Result<()>>();
    if self.tx.send(UsageMsg::Flush(ack_tx)).await.is_err() {
      self.note_drop();
      return Err(Error::ChannelClosed);
    }
    match ack_rx.await {
      Ok(Ok(())) => Ok(()),
      Ok(Err(err)) => Err(err),
      Err(_) => Err(Error::ChannelClosed),
    }
  }
}

/// Infra-core collector accumulating one raw usage batch with one boot epoch.
pub struct UsageCollector {
  rx: AsyncRx<UsageRing>,
  batch: UnifiedUsageBatch,
  meta_batch: UnifiedMetaUsageBatch,
  closed: bool,
  node_id: u64,
  engine: EngineId,
  boot_epoch: Option<u64>,
  window_start: Option<Instant>,
  flush_interval_ms: u64,
  retry: bool,
  pending_ack_li: Vec<OneshotTx<Result<()>>>,
}

impl UsageCollector {
  #[inline]
  #[must_use]
  fn new(rx: AsyncRx<UsageRing>, boot_epoch: Option<u64>, node_id: u64) -> Self {
    Self {
      rx,
      batch: UnifiedUsageBatch::new(),
      meta_batch: UnifiedMetaUsageBatch::new(),
      closed: false,
      node_id,
      engine: EngineId::PG,
      boot_epoch,
      window_start: None,
      flush_interval_ms: DEFAULT_USAGE_FLUSH_INTERVAL_MS,
      retry: false,
      pending_ack_li: Vec::new(),
    }
  }

  /// Selects the engine keyspace written by this collector.
  #[must_use]
  pub const fn with_engine(mut self, engine: EngineId) -> Self {
    self.engine = engine;
    self
  }

  /// Overrides the batch high-water and rotation caps.
  #[must_use]
  pub fn with_batch_limits(mut self, high_water_cap: usize, rotate_cap: usize) -> Self {
    self.batch = UnifiedUsageBatch::with_caps(high_water_cap, rotate_cap);
    self.meta_batch = UnifiedMetaUsageBatch::with_caps(high_water_cap, rotate_cap);
    self
  }

  /// Sets the flush period used to size old-hour eviction.
  #[must_use]
  pub fn with_flush_interval_ms(mut self, flush_interval_ms: u64) -> Self {
    self.flush_interval_ms = flush_interval_ms.max(1);
    self
  }

  /// Engine keyspace this collector writes.
  #[inline]
  #[must_use]
  pub const fn engine(&self) -> EngineId {
    self.engine
  }

  /// Current batch boot epoch.
  #[inline]
  #[must_use]
  pub const fn boot_epoch(&self) -> Option<u64> {
    self.boot_epoch
  }

  /// Borrows the unified batch.
  #[inline]
  #[must_use]
  pub const fn batch(&self) -> &UnifiedUsageBatch {
    &self.batch
  }

  /// Borrows the unified metadata batch.
  #[inline]
  #[must_use]
  pub const fn meta_batch(&self) -> &UnifiedMetaUsageBatch {
    &self.meta_batch
  }

  /// Folds one worker batch into the unified batch.
  pub fn ingest_batch(&mut self, batch: LocalUsageBatch) -> usize {
    self.evict_for_capacity(batch.len(), 0);
    self.batch.merge_local(batch)
  }

  /// Folds one worker metadata batch into the unified metadata batch.
  pub fn ingest_meta_batch(&mut self, batch: LocalMetaUsageBatch) -> usize {
    self.evict_for_capacity(0, batch.len());
    self.meta_batch.merge_local(batch)
  }

  fn evict_for_capacity(&mut self, incoming_raw: usize, incoming_meta: usize) {
    let over_raw = self.batch.len().saturating_add(incoming_raw) > self.batch.hard_cap();
    let over_meta =
      self.meta_batch.len().saturating_add(incoming_meta) > self.meta_batch.hard_cap();
    if !(over_raw || over_meta) {
      return;
    }
    if self.boot_epoch.is_none() || !self.batch.is_clean() || !self.meta_batch.is_clean() {
      return;
    }
    if self.batch.is_empty() && self.meta_batch.is_empty() {
      return;
    }
    let Ok(next_epoch) = default_boot_epoch() else {
      return;
    };
    if self.batch.clear_if_clean() && self.meta_batch.clear_if_clean() {
      self.boot_epoch = Some(next_epoch);
    }
  }

  /// Unified flush deadline for the pending batch.
  pub fn flush_in(&mut self, now: Instant, interval: Duration) -> Option<Duration> {
    self.flush_interval_ms = u64::try_from(interval.as_millis())
      .unwrap_or(u64::MAX)
      .max(1);
    if self.batch.dirty_cnt() == 0
      && self.meta_batch.dirty_cnt() == 0
      && self.pending_ack_li.is_empty()
      && !self.retry
    {
      self.window_start = None;
      return None;
    }
    let interval = if self.retry {
      interval.min(RETRY_DELAY)
    } else if !self.pending_ack_li.is_empty()
      || self.batch.high_water()
      || self.meta_batch.high_water()
    {
      return Some(Duration::ZERO);
    } else {
      interval
    };
    let start = *self.window_start.get_or_insert(now);
    Some(interval.saturating_sub(now.saturating_duration_since(start)))
  }

  /// Re-arm after a failed write without spinning.
  pub fn defer_retry(&mut self) {
    self.retry = true;
    self.window_start = None;
  }

  /// Drains every ready message, returning how many buckets were folded.
  pub fn drain(&mut self) -> usize {
    self.drain_inner(usize::MAX, false)
  }

  /// Drains at most `max_cnt` ring messages.
  pub fn drain_limit(&mut self, max_cnt: usize) -> usize {
    self.drain_inner(max_cnt, false)
  }

  /// Drains all remaining buffered messages on graceful shutdown.
  pub fn finish_input(&mut self) -> usize {
    self.drain_inner(usize::MAX, true)
  }

  fn drain_inner(&mut self, max_cnt: usize, shutdown: bool) -> usize {
    let mut seen_cnt = 0_usize;
    let mut folded = 0_usize;
    while seen_cnt < max_cnt && (shutdown || !self.backpressured()) {
      match self.rx.try_recv() {
        Ok(UsageMsg::Batch(batch)) => {
          let len = batch.len();
          self.ingest_batch(batch);
          folded = folded.saturating_add(len);
        }
        Ok(UsageMsg::MetaBatch(batch)) => {
          let len = batch.len();
          self.ingest_meta_batch(batch);
          folded = folded.saturating_add(len);
        }
        Ok(UsageMsg::Flush(ack_tx)) => self.pending_ack_li.push(ack_tx),
        Err(TryRecvErr::Empty) => break,
        Err(TryRecvErr::Closed) => {
          self.closed = true;
          break;
        }
      }
      seen_cnt = seen_cnt.saturating_add(1);
    }
    folded
  }

  /// Leave further messages on the bounded ring during a prolonged outage.
  ///
  /// Storage and row deltas share one batch, so the high-water check covers
  /// both without a separate CPU-only condition.
  pub fn backpressured(&self) -> bool {
    self.retry && (self.batch.high_water() || self.meta_batch.high_water())
  }

  /// Whether the pending batch reached its high-water mark.
  #[inline]
  #[must_use]
  pub fn pending_high_water(&self) -> bool {
    self.batch.high_water() || self.meta_batch.high_water()
  }

  /// Whether every worker sender already dropped.
  #[inline]
  #[must_use]
  pub const fn is_closed(&self) -> bool {
    self.closed
  }

  /// Drains ready batches and blind-overwrites every dirty bucket.
  ///
  /// # Errors
  ///
  /// Returns the first store, timeout or cancellation failure while keeping
  /// every dirty bucket intact for the next idempotent retry.
  pub async fn flush<S: UsageStore>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    self.defer_retry();
    self.drain();
    ensure_live(budget, abort)?;
    let boot_epoch = self.ensure_epoch(store, budget, abort).await?;
    let dirty_li = self.batch.snapshot_dirty_li();
    let meta_dirty_li = self.meta_batch.snapshot_dirty_li();
    if dirty_li.is_empty() && meta_dirty_li.is_empty() && self.pending_ack_li.is_empty() {
      self.retry = false;
      return Ok(0);
    }
    let target = UsageTarget::Engine(self.engine);
    let row_li = build_rows(target, self.node_id, boot_epoch, &dirty_li, &meta_dirty_li)?;
    let row_cnt = row_li.len();
    store.write_target(target, &row_li, budget, abort).await?;
    self.batch.clear_dirty_li(&dirty_li);
    self.meta_batch.clear_dirty_li(&meta_dirty_li);
    let ack_li = take(&mut self.pending_ack_li);
    self.evict_expired_buckets();
    if (self.batch.needs_rotate() || self.meta_batch.needs_rotate())
      && self.batch.is_clean()
      && self.meta_batch.is_clean()
    {
      let next_epoch = default_boot_epoch()?;
      if self.batch.clear_if_clean() && self.meta_batch.clear_if_clean() {
        self.boot_epoch = Some(next_epoch);
      }
    }
    self.retry = false;
    for ack_tx in ack_li {
      let _ = ack_tx.send(Ok(()));
    }
    Ok(row_cnt)
  }

  fn evict_expired_buckets(&mut self) {
    self.evict_expired_buckets_at(current_hour_ms());
  }

  /// Evicts clean hour buckets whose settle window has fully elapsed at `now_ms`.
  ///
  /// Returns the number of evicted raw and metadata buckets.
  pub fn evict_expired_buckets_at(&mut self, now_ms: u64) -> usize {
    let horizon_ms = self
      .flush_interval_ms
      .saturating_mul(2)
      .max(SETTLE_GRACE_MS.saturating_add(1));
    let cutoff_hour = now_ms.saturating_sub(horizon_ms) / HOUR_MS;
    self
      .batch
      .evict_clean_before(cutoff_hour)
      .saturating_add(self.meta_batch.evict_clean_before(cutoff_hour))
  }

  async fn ensure_epoch<S: UsageStore>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<u64> {
    match self.boot_epoch {
      Some(epoch) => Ok(epoch),
      None => {
        let epoch = race(budget, abort, store.writer_epoch()).await??;
        self.boot_epoch = Some(epoch);
        Ok(epoch)
      }
    }
  }
}

/// Creates a channel for a single writer at node zero.
#[must_use]
pub fn channel(cap: usize) -> (UsageSink, UsageCollector) {
  let (sender, receiver) = channel_pair(cap);
  (sender.sink(), receiver.into_collector(0))
}

/// Creates a bounded channel with an explicit node and boot epoch identity.
#[must_use]
pub fn channel_with_id(cap: usize, node_id: u64, boot_epoch: u64) -> (UsageSink, UsageCollector) {
  let (sender, receiver) = channel_pair(cap);
  (
    sender.sink(),
    receiver.into_collector_with_id(node_id, boot_epoch, EngineId::PG),
  )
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

/// Monotonic wall-clock milliseconds helper used by callers stamping hour buckets.
#[inline]
#[must_use]
pub fn current_hour_ms() -> u64 {
  now_ms()
}
