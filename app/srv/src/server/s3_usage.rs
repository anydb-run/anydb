//! Per-node S3 usage collection and quota lease hooks for the production gateway.

use core::{future::pending, result::Result as CoreResult, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_net::Shutdown;
use anydb_s3_gateway::{
  S3GatewayHooks,
  usage_quota::{
    KvQuotaLease, S3QuotaLedger, S3UsageAccumulator, S3UsageBucketKey, S3UsageCounters,
    S3UsageFlushEntry, S3UsageSink, accumulate_s3_usage_kv_rows,
  },
};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_type::{EngineId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_usage::{
  Error as UsageError, KvUsageStore, QuotaGateStatus, SETTLE_GRACE_MS, TenantQuotaPolicy,
  UsageTarget, settleable_hour_from_ms,
};
use hio_chan::{LocalRx, LocalTx, mpsc};
use hio_exec::{Either, JoinHandle, cold_pin, select, sleep, timeout};
use hio_sync::{AbortSource, AbortToken};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

#[path = "s3_usage/quota_event.rs"]
mod quota_event;
#[path = "s3_usage/reconcile.rs"]
mod reconcile;

pub use quota_event::{emit_quota_exceeded_events, fold_s3_sealed_hours_with_plane};

/// Capacity of the bounded per-core usage batch ring.
const USAGE_RING_CAPACITY: usize = 1_024;
/// Maximum bucket-hour entries accumulated per CAS `write_batch` (2 KV rows each).
const S3_USAGE_FLUSH_CHUNK: usize = 32;
/// Bounded timeout applied to each background retire, fold, or reconcile step.
const S3_USAGE_STEP_TIMEOUT: Duration = Duration::from_secs(30);
/// Minimum interval between periodic full S3 bucket reconciliations.
const S3_BUCKET_RECONCILE_INTERVAL_MS: u64 = 60_000;

fn s3_usage_step_budget(step_timeout: Duration) -> TimeoutBudget {
  TimeoutBudget::new(Instant::now().checked_add(step_timeout), None, None)
}

/// Periodic sealed-hour folding configuration for one S3 gateway collector.
#[derive(Clone, Debug)]
pub struct S3FoldCfg {
  /// Interval between automatic fold sweeps.
  pub interval: Duration,
  /// Whether sealed-hour usage rows are folded during each sweep.
  pub fold_sealed_hours: bool,
  /// Tenant quota policies evaluated after each fold sweep.
  pub policy_li: Vec<TenantQuotaPolicy>,
}

/// Builds a usage store registering both PG and S3 engines on `kv`.
#[must_use]
pub fn build_s3_usage_store<B: KvStore + Clone + 'static>(kv: B) -> KvUsageStore<B> {
  KvUsageStore::new(kv.clone())
    .with_engine(EngineId::PG, kv.clone())
    .with_engine(EngineId::S3, kv)
}

/// Folds sealed PG and S3 usage rows and evaluates `policy_li` once.
///
/// # Errors
///
/// Returns folded usage, quota gate updates, or a storage/usage failure.
pub async fn fold_s3_sealed_hours_once<B: KvStore + Clone + 'static>(
  kv: &B,
  now_ms: u64,
  policy_li: &[TenantQuotaPolicy],
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<(usize, Vec<QuotaGateStatus>), UsageError> {
  let store = build_s3_usage_store(kv.clone());
  let sealed_hour = settleable_hour_from_ms(now_ms, SETTLE_GRACE_MS);
  store
    .fold_sealed_hours_with_quotas(
      [
        UsageTarget::Engine(EngineId::PG),
        UsageTarget::Engine(EngineId::S3),
      ],
      sealed_hour,
      policy_li,
      budget,
      abort,
    )
    .await
}

/// Retires one S3 bucket incarnation through the shared usage store.
///
/// # Errors
///
/// Returns usage storage failures, timeout, or cancellation.
pub async fn retire_s3_bucket_once<B: KvStore + Clone + 'static>(
  kv: &B,
  (tenant_id, bucket_id, incarnation): (TenantId, u64, u64),
  hour_ts: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<bool, UsageError> {
  let target = reconcile::RetireBucketTarget {
    tenant_id,
    bucket_id,
    incarnation,
    hour_ts,
  };
  reconcile::retire_bucket_usage(kv, target, budget, abort).await
}

/// Reconciles active S3 bucket stock and retires orphaned bucket rollups.
///
/// # Errors
///
/// Returns the number of applied reconciliations, or a storage/timeout failure.
pub async fn reconcile_s3_buckets_once<B: KvStore + Clone + 'static>(
  kv: &B,
  now_ms: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<usize, UsageError> {
  reconcile::reconcile_s3_buckets_once(kv, now_ms, budget, abort).await
}

fn unix_now_ms() -> u64 {
  anydb_base::now_ms()
}

/// Bounded per-core ring carrying drained usage batches to the node collector.
pub type S3UsageBatchRing = mpsc::Ring<Vec<S3UsageFlushEntry>>;

/// Event forwarded from a gateway sink to the node usage collector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum S3UsageEvent {
  /// Drained bucket-hour usage batch.
  Batch(Vec<S3UsageFlushEntry>),
  /// Retired bucket incarnation to settle after pending batches flush.
  RetireBucket {
    /// Owning tenant identifier.
    tenant_id: TenantId,
    /// Retired bucket resource identifier.
    bucket_id: u64,
    /// Retired bucket incarnation.
    incarnation: u64,
    /// Retirement hour bucket.
    hour_ts: u64,
  },
}

/// Bounded per-core ring carrying usage batches and bucket retirements.
pub type S3UsageEventRing = mpsc::Ring<S3UsageEvent>;

/// Cloneable sink forwarding drained usage batches to the node collector task.
#[derive(Clone)]
pub struct ServerS3UsageSink {
  batch_tx: Option<LocalTx<S3UsageBatchRing>>,
  event_tx: Option<LocalTx<S3UsageEventRing>>,
}

impl ServerS3UsageSink {
  /// Wraps the sending half of a bounded usage batch ring.
  #[must_use]
  pub fn new(tx: LocalTx<S3UsageBatchRing>) -> Self {
    Self {
      batch_tx: Some(tx),
      event_tx: None,
    }
  }

  /// Wraps the sending half of a bounded usage event ring.
  #[must_use]
  pub fn from_event_tx(tx: LocalTx<S3UsageEventRing>) -> Self {
    Self {
      batch_tx: None,
      event_tx: Some(tx),
    }
  }
}

impl S3UsageSink for ServerS3UsageSink {
  fn flush_batch(&self, entries: &[S3UsageFlushEntry]) {
    if entries.is_empty() {
      return;
    }
    if let Some(tx) = &self.batch_tx {
      if tx.try_send(entries.to_vec()).is_err() {
        log::warn!("s3 usage batch ring full or closed; dropping drained batch");
      }
      return;
    }
    if let Some(tx) = &self.event_tx {
      if tx.try_send(S3UsageEvent::Batch(entries.to_vec())).is_err() {
        log::warn!("s3 usage event ring full or closed; dropping drained batch");
      }
      return;
    }
    log::warn!("s3 usage sink has no channel configured; dropping drained batch");
  }

  fn on_bucket_retired(&self, tenant_id: TenantId, bucket_id: u64, incarnation: u64, hour_ts: u64) {
    let Some(tx) = &self.event_tx else {
      log::warn!(
        "s3 usage sink has no event ring; dropping bucket retirement bucket_id={bucket_id}"
      );
      return;
    };
    let event = S3UsageEvent::RetireBucket {
      tenant_id,
      bucket_id,
      incarnation,
      hour_ts,
    };
    if tx.try_send(event).is_err() {
      log::warn!(
        "s3 usage event ring full or closed; dropping bucket retirement bucket_id={bucket_id}"
      );
    }
  }
}

/// Background collector folding S3 usage deltas into R03 static-table rows.
///
/// Note on R03 PK layout: `UsageMetaDeltaRow` lacks `core_id` and `UsageDeltaRow`
/// lacks both `node_id` and `core_id`. Flushing deltas via optimistic CAS
/// (`accumulate_s3_usage_kv_rows`) prevents blind-write overwrites across both
/// cores on the same node and multiple nodes without modifying `rel/engine/sys`
/// or `server_s3_hooks`'s caller contract. Adding `node_id`/`core_id` to R03 PKs
/// remains an optional future R03 follow-up if contention-free blind puts are desired.
pub struct S3UsageCollector<B: KvStore + Clone + 'static> {
  kv: B,
  node_id: u64,
  boot_epoch: u64,
  pending: HashMap<S3UsageBucketKey, S3UsageCounters>,
  dirty: HashSet<S3UsageBucketKey>,
  rx: Option<LocalRx<S3UsageBatchRing>>,
  event_rx: Option<LocalRx<S3UsageEventRing>>,
  fold_cfg: Option<S3FoldCfg>,
  tenant_plane: Option<Rc<TenantPlane<B>>>,
  step_timeout: Duration,
  last_fold_ms: u64,
  last_reconcile_ms: u64,
}

enum CollectorWake {
  Batch(Vec<S3UsageFlushEntry>),
  Event(S3UsageEvent),
  Fold,
  Stop,
  Closed,
}

async fn wait_collector_wake(
  batch_rx: &mut Option<LocalRx<S3UsageBatchRing>>,
  event_rx: &mut Option<LocalRx<S3UsageEventRing>>,
  fold_interval: Option<Duration>,
  stop: &Shutdown,
) -> CollectorWake {
  let batch_next = async {
    match batch_rx {
      Some(rx) => match rx.recv().await {
        Ok(batch) => CollectorWake::Batch(batch),
        Err(_) => CollectorWake::Closed,
      },
      None => pending::<CollectorWake>().await,
    }
  };
  let event_next = async {
    match event_rx {
      Some(rx) => match rx.recv().await {
        Ok(event) => CollectorWake::Event(event),
        Err(_) => CollectorWake::Closed,
      },
      None => pending::<CollectorWake>().await,
    }
  };
  let fold_next = async {
    if let Some(interval) = fold_interval {
      sleep(interval).await;
      CollectorWake::Fold
    } else {
      pending::<CollectorWake>().await
    }
  };
  let stop_next = async {
    stop.wait().await;
    CollectorWake::Stop
  };
  match select(select(select(batch_next, event_next), fold_next), stop_next).await {
    Either::Left(Either::Left(Either::Left(wake))) => wake,
    Either::Left(Either::Left(Either::Right(wake))) => wake,
    Either::Left(Either::Right(wake)) => wake,
    Either::Right(wake) => wake,
  }
}

impl<B: KvStore + Clone + 'static> S3UsageCollector<B> {
  fn with_channels(
    kv: B,
    node_id: u64,
    boot_epoch: u64,
    rx: Option<LocalRx<S3UsageBatchRing>>,
    event_rx: Option<LocalRx<S3UsageEventRing>>,
  ) -> Self {
    Self {
      kv,
      node_id,
      boot_epoch,
      pending: HashMap::new(),
      dirty: HashSet::new(),
      rx,
      event_rx,
      fold_cfg: None,
      tenant_plane: None,
      step_timeout: S3_USAGE_STEP_TIMEOUT,
      last_fold_ms: 0,
      last_reconcile_ms: 0,
    }
  }

  /// Creates a collector reading batches from `rx` for the current node boot epoch.
  #[must_use]
  pub fn new(kv: B, node_id: u64, boot_epoch: u64, rx: LocalRx<S3UsageBatchRing>) -> Self {
    Self::with_channels(kv, node_id, boot_epoch, Some(rx), None)
  }

  /// Creates a collector reading usage and retirement events from `rx`.
  #[must_use]
  pub fn from_event_rx(
    kv: B,
    node_id: u64,
    boot_epoch: u64,
    rx: LocalRx<S3UsageEventRing>,
  ) -> Self {
    Self::with_channels(kv, node_id, boot_epoch, None, Some(rx))
  }

  /// Attaches periodic fold configuration to this collector.
  #[must_use]
  pub fn with_fold_cfg(mut self, fold_cfg: Option<S3FoldCfg>) -> Self {
    self.fold_cfg = fold_cfg;
    self
  }

  /// Attaches an optional tenant plane for emitting `sys/tenant#quota_exceeded` events.
  #[must_use]
  pub fn with_tenant_plane(mut self, tenant_plane: Option<Rc<TenantPlane<B>>>) -> Self {
    self.tenant_plane = tenant_plane;
    self
  }

  /// Sets the bounded timeout applied to each retire, fold, or reconcile step.
  #[must_use]
  pub fn with_step_timeout(mut self, step_timeout: Duration) -> Self {
    self.step_timeout = step_timeout;
    self
  }

  /// Runs until `stop` triggers, then folds and flushes every queued batch.
  pub async fn run(mut self, stop: Shutdown) {
    let fold_interval = self.init_fold_interval();
    while let Some(should_fold) = self.next_fold_wake(&stop, fold_interval).await {
      if should_fold {
        cold_pin(|| self.fold_usage(false)).await;
      }
    }
    cold_pin(|| self.drain_pending()).await;
    cold_pin(|| self.fold_usage(true)).await;
  }

  fn init_fold_interval(&mut self) -> Option<Duration> {
    if self.fold_cfg.is_some() && self.last_fold_ms == 0 {
      self.last_fold_ms = unix_now_ms();
    }
    self
      .fold_cfg
      .as_ref()
      .map(|fold| fold.interval.max(Duration::from_secs(1)))
  }

  async fn next_fold_wake(
    &mut self,
    stop: &Shutdown,
    fold_interval: Option<Duration>,
  ) -> Option<bool> {
    if stop.hit() {
      return None;
    }
    let wake = wait_collector_wake(&mut self.rx, &mut self.event_rx, fold_interval, stop).await;
    if matches!(wake, CollectorWake::Stop | CollectorWake::Closed) {
      return None;
    }
    Some(self.handle_wake(wake).await)
  }

  async fn handle_wake(&mut self, wake: CollectorWake) -> bool {
    match wake {
      CollectorWake::Batch(batch) | CollectorWake::Event(S3UsageEvent::Batch(batch)) => {
        self.handle_batch(batch).await;
        true
      }
      CollectorWake::Event(S3UsageEvent::RetireBucket {
        tenant_id,
        bucket_id,
        incarnation,
        hour_ts,
      }) => {
        self
          .handle_retire(tenant_id, bucket_id, incarnation, hour_ts)
          .await;
        false
      }
      CollectorWake::Fold => true,
      CollectorWake::Stop | CollectorWake::Closed => false,
    }
  }

  fn fold(&mut self, batch: Vec<S3UsageFlushEntry>) {
    for entry in batch {
      match self.pending.get_mut(&entry.key) {
        Some(counters) => {
          counters.add(entry.counters);
          if counters.is_zero() {
            self.pending.remove(&entry.key);
            self.dirty.remove(&entry.key);
          } else {
            self.dirty.insert(entry.key);
          }
        }
        None if !entry.counters.is_zero() => {
          self.pending.insert(entry.key, entry.counters);
          self.dirty.insert(entry.key);
        }
        None => {}
      }
    }
  }

  async fn handle_batch(&mut self, batch: Vec<S3UsageFlushEntry>) {
    self.fold(batch);
    self.flush_dirty().await;
  }

  async fn handle_retire(
    &mut self,
    tenant_id: TenantId,
    bucket_id: u64,
    incarnation: u64,
    hour_ts: u64,
  ) {
    self.flush_dirty().await;
    let budget = s3_usage_step_budget(self.step_timeout);
    let abort_src = AbortSource::new();
    let abort_tok = abort_src.token();
    let target = (tenant_id, bucket_id, incarnation);
    let fut = cold_pin(|| retire_s3_bucket_once(&self.kv, target, hour_ts, budget, &abort_tok));
    match timeout(self.step_timeout, fut).await {
      Ok(Ok(true)) => log::debug!(
        "s3 usage collector retired bucket bucket_id={bucket_id} incarnation={incarnation}"
      ),
      Ok(Ok(false)) => log::debug!(
        "s3 usage collector bucket retirement already applied bucket_id={bucket_id} incarnation={incarnation}"
      ),
      Ok(Err(err)) => log::warn!(
        "s3 usage collector bucket retirement failed bucket_id={bucket_id} incarnation={incarnation}: {err}"
      ),
      Err(_) => log::warn!(
        "s3 usage collector bucket retirement timed out bucket_id={bucket_id} incarnation={incarnation} after {:?}",
        self.step_timeout
      ),
    }
  }

  /// Persists every dirty bucket-hour entry via optimistic CAS accumulation,
  /// retaining unflushed deltas on KV failure.
  async fn flush_dirty(&mut self) {
    if self.dirty.is_empty() {
      return;
    }
    let mut keys: Vec<S3UsageBucketKey> = self.dirty.iter().copied().collect();
    keys.sort_by_key(|key| {
      (
        key.tenant_id.get(),
        key.bucket_id,
        key.incarnation,
        key.hour_ts,
      )
    });
    for key_chunk in keys.chunks(S3_USAGE_FLUSH_CHUNK) {
      let mut entries = Vec::with_capacity(key_chunk.len());
      for key in key_chunk {
        let Some(counters) = self.pending.get(key).copied() else {
          self.dirty.remove(key);
          continue;
        };
        if counters.is_zero() {
          self.dirty.remove(key);
          self.pending.remove(key);
          continue;
        }
        entries.push(S3UsageFlushEntry {
          key: *key,
          counters,
        });
      }
      if entries.is_empty() {
        continue;
      }
      if let Err(err) =
        accumulate_s3_usage_kv_rows(&self.kv, &entries, self.node_id, self.boot_epoch).await
      {
        log::warn!(
          "s3 usage flush failed, retaining dirty keys: {}",
          err.message()
        );
        return;
      }
      for entry in entries {
        self.dirty.remove(&entry.key);
        self.pending.remove(&entry.key);
      }
    }
  }

  async fn drain_pending(&mut self) {
    while let Some(event) = self.event_rx.as_ref().and_then(|rx| rx.try_recv().ok()) {
      match event {
        S3UsageEvent::Batch(batch) => self.fold(batch),
        S3UsageEvent::RetireBucket {
          tenant_id,
          bucket_id,
          incarnation,
          hour_ts,
        } => {
          self
            .handle_retire(tenant_id, bucket_id, incarnation, hour_ts)
            .await;
        }
      }
    }
    while let Some(batch) = self.rx.as_ref().and_then(|rx| rx.try_recv().ok()) {
      self.fold(batch);
    }
    self.flush_dirty().await;
  }

  fn take_due_fold_cfg(&mut self, force: bool) -> Option<(S3FoldCfg, u64)> {
    let fold_cfg = self.fold_cfg.clone()?;
    let now = unix_now_ms();
    let interval_ms = u64::try_from(fold_cfg.interval.as_millis()).unwrap_or(u64::MAX);
    if !force && now.saturating_sub(self.last_fold_ms) < interval_ms {
      return None;
    }
    self.last_fold_ms = now;
    Some((fold_cfg, now))
  }

  fn log_fold_outcome(
    step_timeout: Duration,
    res: CoreResult<CoreResult<(usize, Vec<QuotaGateStatus>), UsageError>, hio_exec::Elapsed>,
  ) -> Option<Vec<QuotaGateStatus>> {
    match res {
      Ok(Ok((removed, status_li))) => {
        if removed > 0 {
          log::debug!("s3 usage collector folded {removed} sealed rows");
        }
        for status in &status_li {
          if status.gate_updated {
            log::info!(
              "s3 usage tenant quota gate updated tenant_id={} total_bytes={} hard_byte_limit={} exceeded={}",
              status.tenant_id.get(),
              status.total_bytes,
              status.hard_byte_limit,
              status.exceeded
            );
          }
        }
        Some(status_li)
      }
      Ok(Err(err)) => {
        log::warn!("s3 usage periodic fold failed: {err}");
        None
      }
      Err(_) => {
        log::warn!("s3 usage periodic fold timed out after {:?}", step_timeout);
        None
      }
    }
  }

  async fn reconcile_buckets_step(&mut self, force: bool, now: u64, abort_tok: &AbortToken) {
    if !force
      && self.last_reconcile_ms != 0
      && now.saturating_sub(self.last_reconcile_ms) < S3_BUCKET_RECONCILE_INTERVAL_MS
    {
      return;
    }
    self.last_reconcile_ms = now;
    let budget = s3_usage_step_budget(self.step_timeout);
    match timeout(
      self.step_timeout,
      cold_pin(|| reconcile_s3_buckets_once(&self.kv, now, budget, abort_tok)),
    )
    .await
    {
      Ok(Ok(applied)) => {
        if applied > 0 {
          log::debug!("s3 usage collector reconciled {applied} buckets");
        }
      }
      Ok(Err(err)) => log::warn!("s3 usage bucket reconcile failed: {err}"),
      Err(_) => log::warn!(
        "s3 usage bucket reconcile timed out after {:?}",
        self.step_timeout
      ),
    }
  }

  async fn fold_sealed_once_step(
    &self,
    now: u64,
    policy_li: &[TenantQuotaPolicy],
    budget: TimeoutBudget,
    abort_tok: &AbortToken,
  ) -> Option<Vec<QuotaGateStatus>> {
    let res = timeout(
      self.step_timeout,
      cold_pin(|| fold_s3_sealed_hours_once(&self.kv, now, policy_li, budget, abort_tok)),
    )
    .await;
    Self::log_fold_outcome(self.step_timeout, res)
  }

  /// Folds sealed usage when `force` is set or the configured interval elapsed.
  async fn fold_usage(&mut self, force: bool) {
    let Some((fold_cfg, now)) = self.take_due_fold_cfg(force) else {
      return;
    };
    let abort_src = AbortSource::new();
    let abort_tok = abort_src.token();
    if fold_cfg.fold_sealed_hours {
      let budget = s3_usage_step_budget(self.step_timeout);
      if let Some(status_li) = self
        .fold_sealed_once_step(now, &fold_cfg.policy_li, budget, &abort_tok)
        .await
        && !status_li.is_empty()
        && let Some(plane) = &self.tenant_plane
      {
        cold_pin(|| {
          quota_event::emit_quota_events_timeout(
            &self.kv,
            plane,
            &status_li,
            now,
            self.step_timeout,
          )
        })
        .await;
      }
    }
    self.reconcile_buckets_step(force, now, &abort_tok).await;
  }
}

impl<B: KvStore + CdcSource + Clone + 'static> S3UsageCollector<B> {
  /// Runs until `stop` triggers, syncing tenant CDC gates before emitting
  /// `sys/tenant#quota_exceeded` outbox events.
  pub async fn run_with_cdc(mut self, stop: Shutdown) {
    let fold_interval = self.init_fold_interval();
    while let Some(should_fold) = self.next_fold_wake(&stop, fold_interval).await {
      if should_fold {
        cold_pin(|| self.fold_usage_with_cdc(false)).await;
      }
    }
    cold_pin(|| self.drain_pending()).await;
    cold_pin(|| self.fold_usage_with_cdc(true)).await;
  }

  async fn fold_usage_with_cdc(&mut self, force: bool) {
    let Some((fold_cfg, now)) = self.take_due_fold_cfg(force) else {
      return;
    };
    let abort_src = AbortSource::new();
    let abort_tok = abort_src.token();
    if fold_cfg.fold_sealed_hours {
      let budget = s3_usage_step_budget(self.step_timeout);
      if let Some(plane) = &self.tenant_plane {
        let policies = &fold_cfg.policy_li;
        let fut = cold_pin(|| {
          fold_s3_sealed_hours_with_plane(&self.kv, plane, now, policies, budget, &abort_tok)
        });
        let fold_res = timeout(self.step_timeout, fut).await;
        let _ = Self::log_fold_outcome(self.step_timeout, fold_res);
      } else {
        let _ = self
          .fold_sealed_once_step(now, &fold_cfg.policy_li, budget, &abort_tok)
          .await;
      }
    }
    self.reconcile_buckets_step(force, now, &abort_tok).await;
  }
}

/// Builds gateway usage and quota lease hooks together with the collector task handle
/// and an optional tenant plane for staging `sys/tenant#quota_exceeded` events.
pub(super) fn server_s3_hooks_with_collector_and_plane<B: KvStore + CdcSource + Clone + 'static>(
  kv: B,
  node_id: u64,
  boot_epoch: u64,
  stop: Shutdown,
  fold_cfg: Option<S3FoldCfg>,
  tenant_plane: Option<Rc<TenantPlane<B>>>,
) -> (
  S3GatewayHooks<ServerS3UsageSink, KvQuotaLease<B>>,
  Option<JoinHandle<()>>,
) {
  let (event_tx, event_rx) = mpsc::bounded_local_async::<S3UsageEvent>(USAGE_RING_CAPACITY);
  let collector = S3UsageCollector::from_event_rx(kv.clone(), node_id, boot_epoch, event_rx)
    .with_fold_cfg(fold_cfg)
    .with_tenant_plane(tenant_plane);
  // Build and pin the cold collector future off-stack so core 0 avoids debug overflow.
  let handle = match hio_exec::try_spawn_local(cold_pin(move || async move {
    collector.run_with_cdc(stop).await;
  })) {
    Ok(handle) => Some(handle),
    Err(err) => {
      log::warn!("s3 usage collector spawn failed: {err}");
      None
    }
  };
  let hooks = S3GatewayHooks {
    usage: Rc::new(S3UsageAccumulator::new(ServerS3UsageSink::from_event_tx(
      event_tx,
    ))),
    quota: Rc::new(S3QuotaLedger::new(KvQuotaLease::new(kv))),
  };
  (hooks, handle)
}

/// Builds gateway usage and quota lease hooks together with the collector task handle.
pub fn server_s3_hooks_with_collector<B: KvStore + CdcSource + Clone + 'static>(
  kv: B,
  node_id: u64,
  boot_epoch: u64,
  stop: Shutdown,
  fold_cfg: Option<S3FoldCfg>,
) -> (
  S3GatewayHooks<ServerS3UsageSink, KvQuotaLease<B>>,
  Option<JoinHandle<()>>,
) {
  let tenant_plane = if fold_cfg.as_ref().is_some_and(|cfg| cfg.fold_sealed_hours) {
    match TenantPlane::new(kv.clone()) {
      Ok(plane) => Some(Rc::new(plane)),
      Err(err) => {
        log::warn!("s3 usage collector failed to init TenantPlane: {err}");
        None
      }
    }
  } else {
    None
  };
  server_s3_hooks_with_collector_and_plane(kv, node_id, boot_epoch, stop, fold_cfg, tenant_plane)
}

/// Builds gateway usage and quota lease hooks backed by `kv` for one S3 node core.
#[must_use]
pub fn server_s3_hooks<B: KvStore + CdcSource + Clone + 'static>(
  kv: B,
  node_id: u64,
  boot_epoch: u64,
  stop: Shutdown,
) -> S3GatewayHooks<ServerS3UsageSink, KvQuotaLease<B>> {
  server_s3_hooks_with_collector(kv, node_id, boot_epoch, stop, None).0
}
