//! Worker-to-Infra raw usage channel, unified batch and collector.

use core::{mem::take, result::Result as CoreResult, time::Duration};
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

/// Deadline inputs for one collector flush: an optional injected instant plus
/// the configured flush interval. `None` uses the live clock at evaluation.
#[derive(Clone, Copy, Debug)]
pub struct FlushAt {
  now: Option<Instant>,
  interval: Duration,
}

impl FlushAt {
  /// Builds deterministic deadline inputs from an injected instant.
  #[inline]
  #[must_use]
  pub const fn new(now: Instant, interval: Duration) -> Self {
    Self {
      now: Some(now),
      interval,
    }
  }

  /// Builds deadline inputs that read the live clock when evaluated.
  #[inline]
  #[must_use]
  const fn live(interval: Duration) -> Self {
    Self {
      now: None,
      interval,
    }
  }
}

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
}

impl UsageSink {
  #[inline]
  #[must_use]
  pub(crate) fn new(tx: MAsyncTx<UsageRing>) -> Self {
    Self { tx }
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
      Err(err) => {
        let msg = match err {
          TrySendErr::Full(msg) | TrySendErr::Closed(msg) => msg,
        };
        match msg {
          UsageMsg::Batch(batch) => Err(batch),
          UsageMsg::MetaBatch(_) | UsageMsg::Flush(_) => Err(LocalUsageBatch::default()),
        }
      }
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
      Err(err) => {
        let msg = match err {
          TrySendErr::Full(msg) | TrySendErr::Closed(msg) => msg,
        };
        match msg {
          UsageMsg::MetaBatch(batch) => Err(batch),
          UsageMsg::Batch(_) | UsageMsg::Flush(_) => Err(LocalMetaUsageBatch::default()),
        }
      }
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
      Err(err) => {
        let msg = match err {
          SendTimeoutErr::Timeout(msg) | SendTimeoutErr::Closed(msg) => msg,
        };
        match msg {
          UsageMsg::MetaBatch(batch) => Err(batch),
          UsageMsg::Batch(_) | UsageMsg::Flush(_) => Err(LocalMetaUsageBatch::default()),
        }
      }
    }
  }

  /// Sends one pre-aggregated worker raw batch asynchronously until `wait` expires.
  ///
  /// Returns ownership of the batch when the wait elapses or the collector closes.
  pub async fn send_batch_timeout(
    &self,
    batch: LocalUsageBatch,
    wait: Duration,
  ) -> CoreResult<(), LocalUsageBatch> {
    if batch.is_empty() {
      return Ok(());
    }
    match self.tx.send_timeout(UsageMsg::Batch(batch), wait).await {
      Ok(()) => Ok(()),
      Err(err) => {
        let msg = match err {
          SendTimeoutErr::Timeout(msg) | SendTimeoutErr::Closed(msg) => msg,
        };
        match msg {
          UsageMsg::Batch(batch) => Err(batch),
          UsageMsg::MetaBatch(_) | UsageMsg::Flush(_) => Err(LocalUsageBatch::default()),
        }
      }
    }
  }

  /// Creates another producer endpoint sharing this channel.
  #[inline]
  #[must_use]
  pub fn clone_sink(&self) -> Self {
    Self::new(self.tx.clone())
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
  retry_at: Option<Instant>,
  flush_interval_ms: u64,
  fail_cnt: u64,
  last_ok_at: Option<Instant>,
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
      retry_at: None,
      flush_interval_ms: DEFAULT_USAGE_FLUSH_INTERVAL_MS,
      fail_cnt: 0,
      last_ok_at: None,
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
    {
      self.window_start = None;
      self.retry_at = None;
      return None;
    }
    let retry_due = self.retry_at.map(|at| at.saturating_duration_since(now));
    let start = *self.window_start.get_or_insert(now);
    let handoff_due = interval.saturating_sub(now.saturating_duration_since(start));
    if let Some(due) = retry_due {
      return Some(due.min(handoff_due));
    }
    if !self.pending_ack_li.is_empty() || self.batch.high_water() || self.meta_batch.high_water() {
      return Some(Duration::ZERO);
    }
    Some(handoff_due)
  }

  /// Failed write attempts since the last successful durable write.
  #[inline]
  #[must_use]
  pub const fn fail_cnt(&self) -> u64 {
    self.fail_cnt
  }

  /// Time of the last successful durable write, when observed.
  #[inline]
  #[must_use]
  pub const fn last_ok_at(&self) -> Option<Instant> {
    self.last_ok_at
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
    self.retry_at.is_some() && (self.batch.high_water() || self.meta_batch.high_water())
  }

  /// Whether every worker sender already dropped.
  #[inline]
  #[must_use]
  pub const fn is_closed(&self) -> bool {
    self.closed
  }

  /// Drain in memory first. Only open a storage batch at the deadline, under
  /// pressure, or during shutdown. Failed batches remain dirty for retry.
  pub async fn flush_ready<S: UsageStore>(
    &mut self,
    store: &S,
    interval: Duration,
    force: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    self
      .flush_ready_inner(store, FlushAt::live(interval), force, budget, abort)
      .await
  }

  /// Deadline-aware flush with an injected clock for deterministic tests.
  pub async fn flush_ready_at<S: UsageStore>(
    &mut self,
    store: &S,
    at: FlushAt,
    force: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    self
      .flush_ready_inner(store, at, force, budget, abort)
      .await
  }

  async fn flush_ready_inner<S: UsageStore>(
    &mut self,
    store: &S,
    at: FlushAt,
    force: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    let now = at.now.unwrap_or_else(Instant::now);
    if force {
      self.finish_input();
    } else {
      self.drain_limit(usize::MAX);
      if self.flush_in(now, at.interval) != Some(Duration::ZERO) {
        return Ok(0);
      }
    }
    self.flush_with(store, at.now, budget, abort).await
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
    self.flush_with(store, None, budget, abort).await
  }

  /// Drains and writes dirty buckets with an injected clock for retry deadlines.
  pub async fn flush_at<S: UsageStore>(
    &mut self,
    store: &S,
    now: Instant,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    self.flush_with(store, Some(now), budget, abort).await
  }

  async fn flush_with<S: UsageStore>(
    &mut self,
    store: &S,
    at: Option<Instant>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    let start = at.unwrap_or_else(Instant::now);
    // Arm a retry deadline before awaiting so a cancelled write cannot spin.
    self.retry_at = Some(start + RETRY_DELAY);
    self.window_start = Some(start);
    let outcome = self.flush_once(store, budget, abort).await;
    // The real path reschedules from completion time so a slow write that
    // crosses the retry delay cannot leave an already-expired deadline.
    let done = at.unwrap_or_else(Instant::now);
    match outcome {
      Ok((row_cnt, wrote)) => {
        self.retry_at = None;
        self.fail_cnt = 0;
        if wrote {
          self.last_ok_at = Some(done);
          self.window_start = Some(done);
        } else {
          self.window_start = None;
        }
        Ok(row_cnt)
      }
      Err(err) => {
        self.retry_at = Some(done + RETRY_DELAY);
        self.fail_cnt = self.fail_cnt.saturating_add(1);
        self.window_start = Some(done);
        Err(err)
      }
    }
  }

  async fn flush_once<S: UsageStore>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<(usize, bool)> {
    self.drain();
    ensure_live(budget, abort)?;
    let dirty_li = self.batch.try_snapshot_dirty_li()?;
    let meta_dirty_li = self.meta_batch.try_snapshot_dirty_li()?;
    if dirty_li.is_empty() && meta_dirty_li.is_empty() && self.pending_ack_li.is_empty() {
      return Ok((0, false));
    }
    let boot_epoch = self.ensure_epoch(store, budget, abort).await?;
    let target = UsageTarget::Engine(self.engine);
    let row_li = build_rows(
      target,
      self.node_id,
      boot_epoch,
      &self.batch,
      &dirty_li,
      &meta_dirty_li,
    )?;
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
    for ack_tx in ack_li {
      let _ = ack_tx.send(Ok(()));
    }
    Ok((row_cnt, true))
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
