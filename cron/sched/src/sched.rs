//! Per-core Epoch-fenced shard cron scheduler with bounded concurrency and event-driven wakeups.

use std::{
  cell::{Cell, RefCell},
  future::{Future, Pending, poll_fn},
  pin::{Pin, pin},
  rc::Rc,
  task::Poll,
  time::Duration,
};

use anydb_spi_cron::{
  CronAction, CronClaimReq, CronErr, CronExecOutcome, CronJobMeta, CronResult, CronRunStatus,
  CronStore, CronTarget, is_one_shot_expr,
};
use anydb_spi_kv::{KvStore, ShardFence};
use anydb_spi_type::{Epoch, JobId, NodeId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink};
use cron_tick::{CronExpr, Error as CronTickErr};
use hio_exec::{Either, select, timeout as hio_timeout};
use hio_sync::{AbortSource, AbortToken, Notify, Watch};
use hlc_clock::HlcTs;

use crate::kv_store::{KvCronStore, claim_fence};

const DEFAULT_LEASE_MS: u64 = 30_000;
const DEFAULT_MAX_CONCURRENCY: usize = 16;
const RETRY_DELAY: Duration = Duration::from_millis(100);

/// Store extension providing O(T) earliest-due and lease-expiry peeks for event-driven loops.
pub trait CronWakeSource {
  /// Returns the earliest timestamp in milliseconds needing scheduling or lease recovery,
  /// or `None` when no enabled jobs or active leases exist.
  fn next_wake_ms(&self) -> impl Future<Output = CronResult<Option<u64>>>;
}

impl<S: KvStore + Clone> CronWakeSource for KvCronStore<S> {
  fn next_wake_ms(&self) -> impl Future<Output = CronResult<Option<u64>>> {
    KvCronStore::next_wake_ms(self)
  }
}

struct CronWakeInner {
  notify: Notify,
  epoch_watch: Watch<Option<u64>>,
  wait_epoch_ver: Cell<u64>,
  applied_epoch_ver: Cell<u64>,
  shutdown_src: AbortSource,
  shutdown_tok: AbortToken,
}

impl Default for CronWakeInner {
  fn default() -> Self {
    let epoch_watch = Watch::new(None);
    let init_ver = epoch_watch.version();
    let shutdown_src = AbortSource::new();
    let shutdown_tok = shutdown_src.token();
    Self {
      notify: Notify::new(),
      epoch_watch,
      wait_epoch_ver: Cell::new(init_ver),
      applied_epoch_ver: Cell::new(init_ver),
      shutdown_src,
      shutdown_tok,
    }
  }
}

/// Single-core `!Send` wakeup handle backed by `hio_sync::{Notify, Watch, AbortToken}`, notifying
/// an event-driven cron loop of newly scheduled earlier jobs, shard epoch failovers, or shutdown.
#[derive(Clone, Default)]
pub struct CronWake {
  inner: Rc<CronWakeInner>,
}

impl CronWake {
  /// Creates a new wakeup handle in the idle state.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Signals that a job was created, updated, or became earlier than the active timer.
  pub fn notify_schedule(&self) {
    self.inner.notify.notify_one();
  }

  /// Signals an authoritative shard owner epoch update and wakes the loop immediately.
  pub fn notify_epoch(&self, epoch: u64) {
    let _ = self.inner.epoch_watch.send(Some(epoch));
  }

  /// Signals graceful shutdown and wakes any sleeping scheduler loop.
  pub fn shutdown(&self) {
    self.inner.shutdown_src.abort();
  }

  /// Returns `true` after [`Self::shutdown`] has been called.
  #[must_use]
  pub fn is_shutdown(&self) -> bool {
    self.inner.shutdown_tok.is_aborted()
  }

  /// Returns a cloneable cooperative cancellation token bound to [`Self::shutdown`].
  #[must_use]
  pub fn abort_token(&self) -> &AbortToken {
    &self.inner.shutdown_tok
  }

  fn take_epoch(&self) -> Option<u64> {
    let ver = self.inner.epoch_watch.version();
    if ver == self.inner.applied_epoch_ver.get() {
      return None;
    }
    self.inner.applied_epoch_ver.set(ver);
    self.inner.wait_epoch_ver.set(ver);
    *self.inner.epoch_watch.borrow()
  }

  /// Resolves once a schedule update, epoch update, or shutdown signal arrives.
  pub async fn notified(&self) {
    if self.is_shutdown() {
      return;
    }
    let mut f_sched = pin!(self.inner.notify.notified());
    let mut f_epoch = pin!(self.inner.epoch_watch.changed(&self.inner.wait_epoch_ver));
    let mut f_abort = pin!(self.inner.shutdown_tok.aborted());
    poll_fn(|cx| {
      if f_sched.as_mut().poll(cx).is_ready()
        || f_epoch.as_mut().poll(cx).is_ready()
        || f_abort.as_mut().poll(cx).is_ready()
      {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;
  }
}

/// Summary counters returned by [`ShardCronSched::tick`] or [`ShardCronSched::run_until`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TickStats {
  /// Number of due or expired-lease jobs polled for dispatch.
  pub polled: usize,
  /// Number of jobs successfully dispatched and executed.
  pub succeeded: usize,
  /// Number of jobs whose target returned an error (and emitted to `ErrorSink`).
  pub failed: usize,
}

impl TickStats {
  fn merge(&mut self, other: Self) {
    self.polled = self.polled.saturating_add(other.polled);
    self.succeeded = self.succeeded.saturating_add(other.succeeded);
    self.failed = self.failed.saturating_add(other.failed);
  }
}

// A locked read contributes no candidates. Preserve the retry signal when the
// entire pass is blocked, but never drop leases already claimed by this pass.
fn defer_locked<T: Default>(result: CronResult<T>, locked: &mut bool) -> CronResult<T> {
  match result {
    Err(CronErr::KeyLocked) => {
      *locked = true;
      Ok(T::default())
    }
    other => other,
  }
}

// The loop retries lock contention, so a later hard failure must take precedence.
fn record_batch_error(first: &mut Option<CronErr>, err: CronErr) {
  if matches!(first, None | Some(CronErr::KeyLocked)) {
    *first = Some(err);
  }
}

async fn run_bounded_batch<Cl, I, M, Fut>(
  mut pending: I,
  cap: usize,
  stop_on_epoch: bool,
  mut spawn: M,
) -> CronResult<(usize, usize)>
where
  I: Iterator<Item = (CronJobMeta, Cl)>,
  M: FnMut(CronJobMeta, Cl) -> Fut,
  Fut: Future<Output = CronResult<CronRunStatus>>,
{
  let mut active: Vec<Option<Pin<Box<Fut>>>> = Vec::with_capacity(cap);
  for _ in 0..cap {
    if let Some((job, claim)) = pending.next() {
      active.push(Some(Box::pin(spawn(job, claim))));
    } else {
      break;
    }
  }

  let mut succeeded = 0;
  let mut failed = 0;
  let mut first_err = None;
  let mut fatal_epoch = false;

  poll_fn(|cx| {
    let mut any_active = false;
    for slot in &mut active {
      while let Some(fut) = slot.as_mut() {
        match fut.as_mut().poll(cx) {
          Poll::Ready(res) => {
            match res {
              Ok(CronRunStatus::Succeeded) => succeeded += 1,
              Ok(CronRunStatus::Failed) => failed += 1,
              Ok(CronRunStatus::Running) => {}
              Err(CronErr::ClaimFenced | CronErr::JobNotFound) => {
                // Single-task lease loss must not orphan sibling claimed jobs in Running.
              }
              Err(CronErr::EpochFenced) => {
                fatal_epoch = stop_on_epoch;
                record_batch_error(&mut first_err, CronErr::EpochFenced);
              }
              Err(err) => record_batch_error(&mut first_err, err),
            }
            if !fatal_epoch && let Some((job, claim)) = pending.next() {
              *slot = Some(Box::pin(spawn(job, claim)));
              continue;
            }
            *slot = None;
            break;
          }
          Poll::Pending => {
            any_active = true;
            break;
          }
        }
      }
    }
    if any_active {
      Poll::Pending
    } else if let Some(err) = first_err.take() {
      Poll::Ready(Err(err))
    } else {
      Poll::Ready(Ok((succeeded, failed)))
    }
  })
  .await
}

type RunFence<C> = fn(&C, TenantId, JobId, i64) -> CronResult<ShardFence>;

/// Decentralized cron scheduler with pinned or tenant-routed storage ownership.
pub struct ShardCronSched<C, T, E> {
  owner_epoch: Cell<u64>,
  run_fence: Option<RunFence<C>>,
  owner_node: NodeId,
  lease_ms: u64,
  max_concurrency: usize,
  store: C,
  target: T,
  err_sink: E,
}

impl<S: KvStore + Clone, T, E> ShardCronSched<KvCronStore<S>, T, E> {
  /// Routes each claim to the tenant's current storage shard. The event loop must
  /// invalidate tenant discovery after deployment, topology events or periodic probes.
  pub fn routed(owner_node: NodeId, mut store: KvCronStore<S>, target: T, err_sink: E) -> Self
  where
    T: CronTarget,
    E: ErrorSink,
  {
    store.watch_discovery_epoch = false;
    Self {
      run_fence: Some(KvCronStore::run_fence),
      ..Self::new(0, owner_node, store, target, err_sink)
    }
  }

  /// Invalidate the tenant cache after a write through a different store handle.
  /// The next tick or wake probe performs discovery once for all pending changes.
  pub fn refresh_tenants(&self) {
    self.store.refresh_tenants();
  }
}

impl<C: CronStore, T: CronTarget, E: ErrorSink> ShardCronSched<C, T, E> {
  /// Pins a single-shard scheduler to `owner_epoch` and executing node `owner_node`.
  pub fn new(owner_epoch: u64, owner_node: NodeId, store: C, target: T, err_sink: E) -> Self {
    Self {
      owner_epoch: Cell::new(owner_epoch),
      run_fence: None,
      owner_node,
      lease_ms: DEFAULT_LEASE_MS,
      max_concurrency: DEFAULT_MAX_CONCURRENCY,
      store,
      target,
      err_sink,
    }
  }

  /// Sets the lease duration in milliseconds for claimed runs.
  #[must_use]
  pub fn with_lease_ms(mut self, lease_ms: u64) -> Self {
    self.lease_ms = lease_ms.max(1);
    self
  }

  /// Sets the maximum number of claimed jobs executed concurrently per tick.
  #[must_use]
  pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
    self.max_concurrency = max_concurrency.max(1);
    self
  }

  /// Updates the pinned epoch. Routed schedulers always resolve each tenant separately.
  pub fn set_owner_epoch(&self, epoch: u64) {
    self.owner_epoch.set(epoch);
  }

  /// Returns the pinned epoch or the last wake notification for a routed scheduler.
  pub fn owner_epoch(&self) -> u64 {
    self.owner_epoch.get()
  }

  /// Returns the executing node identifier held by this scheduler instance.
  #[inline]
  pub const fn owner_node(&self) -> NodeId {
    self.owner_node
  }

  fn exec_timeout_budget(&self) -> Duration {
    let ms = if self.lease_ms >= 20 {
      self.lease_ms - 5
    } else {
      (self.lease_ms / 2).max(1)
    };
    Duration::from_millis(ms)
  }

  async fn execute_and_complete<S, F>(
    &self,
    job: CronJobMeta,
    claim: C::Claim,
    now_ms: u64,
    sleep_for: Option<&RefCell<S>>,
  ) -> CronResult<CronRunStatus>
  where
    S: FnMut(Duration) -> F,
    F: Future<Output = ()>,
  {
    // A queued attempt may have lost its storage grant while a sibling ran.
    if let Some(resolve) = self.run_fence
      && resolve(&self.store, claim.tenant_id, claim.job_id, claim.fire_sec)? != claim_fence(&claim)
    {
      return Err(CronErr::EpochFenced);
    }
    let budget = self.exec_timeout_budget();
    let race_out = match sleep_for {
      Some(make_sleep) => {
        let timer = (make_sleep.borrow_mut())(budget);
        match select(self.target.execute_outcome(&job, claim.fire_sec), timer).await {
          Either::Left(res) => Ok(res),
          Either::Right(()) => Err(()),
        }
      }
      None => match hio_timeout(budget, self.target.execute_outcome(&job, claim.fire_sec)).await {
        Ok(res) => Ok(res),
        Err(_) => Err(()),
      },
    };

    let now_sec = (now_ms / 1000) as i64;
    let (status, outcome) = match race_out {
      Ok(Ok(outcome)) => (CronRunStatus::Succeeded, outcome),
      Ok(Err(err)) => {
        let msg: Box<str> = err.to_string().into();
        self
          .err_sink
          .record_error(ErrorRecord {
            event_id: job.job_id.get(),
            tenant_id: job.tenant_id,
            target_path: target_path_of(&job.action),
            err_code: Box::from("CRON_EXEC_FAILED"),
            err_msg: msg.clone(),
            ts: HlcTs::new(now_ms, 0),
            attempt: claim.attempt,
          })
          .await
          .map_err(|sink_err| {
            CronErr::Store(format!("cron error sink failed: {sink_err}").into())
          })?;
        (
          CronRunStatus::Failed,
          CronExecOutcome {
            job_pid: 0,
            return_message: msg,
          },
        )
      }
      Err(()) => {
        let msg: Box<str> =
          format!("cron execution timed out after {}ms", budget.as_millis()).into();
        self
          .err_sink
          .record_error(ErrorRecord {
            event_id: job.job_id.get(),
            tenant_id: job.tenant_id,
            target_path: target_path_of(&job.action),
            err_code: Box::from("CRON_EXEC_TIMEOUT"),
            err_msg: msg.clone(),
            ts: HlcTs::new(now_ms, 0),
            attempt: claim.attempt,
          })
          .await
          .map_err(|sink_err| {
            CronErr::Store(format!("cron error sink failed: {sink_err}").into())
          })?;
        (
          CronRunStatus::Failed,
          CronExecOutcome {
            job_pid: 0,
            return_message: msg,
          },
        )
      }
    };
    self
      .store
      .complete_run_with_outcome(&claim, now_sec, status, outcome)
      .await?;
    Ok(status)
  }

  async fn run_claimed_batch<'a, S, F>(
    &'a self,
    claimed_li: Vec<(CronJobMeta, C::Claim)>,
    now_ms: u64,
    sleep_for: Option<&'a RefCell<S>>,
    stats: &mut TickStats,
  ) -> CronResult<()>
  where
    S: FnMut(Duration) -> F,
    F: Future<Output = ()> + 'a,
  {
    if claimed_li.is_empty() {
      return Ok(());
    }
    if self.max_concurrency <= 1 || claimed_li.len() == 1 {
      let mut first_err: Option<CronErr> = None;
      for (job, claim) in claimed_li {
        match self
          .execute_and_complete(job, claim, now_ms, sleep_for)
          .await
        {
          Ok(CronRunStatus::Succeeded) => stats.succeeded += 1,
          Ok(CronRunStatus::Failed) => stats.failed += 1,
          Ok(CronRunStatus::Running) => {}
          Err(CronErr::ClaimFenced | CronErr::JobNotFound) => continue,
          Err(CronErr::EpochFenced) if self.run_fence.is_none() => {
            return Err(CronErr::EpochFenced);
          }
          Err(err) => record_batch_error(&mut first_err, err),
        }
      }
      if let Some(err) = first_err {
        return Err(err);
      }
      return Ok(());
    }

    let sched = self;
    let (succeeded, failed) = run_bounded_batch(
      claimed_li.into_iter(),
      self.max_concurrency,
      self.run_fence.is_none(),
      move |job, claim| sched.execute_and_complete(job, claim, now_ms, sleep_for),
    )
    .await?;
    stats.succeeded += succeeded;
    stats.failed += failed;
    Ok(())
  }

  /// Polls expired in-flight leases and due jobs `<= now_sec`, atomically claims them,
  /// executes targets with bounded concurrency, propagates error-sink failures, and completes run records.
  pub async fn tick(&self, now_sec: i64, limit: usize) -> CronResult<TickStats> {
    let now_ms = (now_sec.max(0) as u64).saturating_mul(1000);
    self.tick_at(now_ms, limit).await
  }

  /// Polls expired in-flight leases and due jobs using full millisecond precision `now_ms`.
  pub async fn tick_at(&self, now_ms: u64, limit: usize) -> CronResult<TickStats> {
    self
      .try_tick_at(now_ms, limit)
      .await?
      .ok_or(CronErr::KeyLocked)
  }

  // Only a locked poll or claim with no dispatch returns None. A completion
  // error must reach the caller even when it has the same KeyLocked code.
  async fn try_tick_at(&self, now_ms: u64, limit: usize) -> CronResult<Option<TickStats>> {
    self
      .tick_at_inner::<fn(Duration) -> Pending<()>, Pending<()>>(now_ms, limit, None)
      .await
  }

  /// Polls and executes one second-resolution tick with per-task lease timeout enforcement.
  pub async fn tick_with_timeout<S, F>(
    &self,
    now_sec: i64,
    limit: usize,
    sleep_for: S,
  ) -> CronResult<TickStats>
  where
    S: FnMut(Duration) -> F,
    F: Future<Output = ()>,
  {
    let now_ms = (now_sec.max(0) as u64).saturating_mul(1000);
    self.tick_at_with_timeout(now_ms, limit, sleep_for).await
  }

  /// Polls and executes one millisecond-resolution tick with per-task lease timeout enforcement.
  pub async fn tick_at_with_timeout<S, F>(
    &self,
    now_ms: u64,
    limit: usize,
    sleep_for: S,
  ) -> CronResult<TickStats>
  where
    S: FnMut(Duration) -> F,
    F: Future<Output = ()>,
  {
    let holder = RefCell::new(sleep_for);
    self
      .tick_at_inner(now_ms, limit, Some(&holder))
      .await?
      .ok_or(CronErr::KeyLocked)
  }

  async fn claim(&self, mut req: CronClaimReq) -> CronResult<Option<C::Claim>> {
    if let Some(resolve) = self.run_fence {
      req.owner_epoch = resolve(&self.store, req.tenant_id, req.job_id, req.fire_sec)?.epoch;
    }
    self.store.claim_due(req).await
  }

  async fn tick_at_inner<S, F>(
    &self,
    now_ms: u64,
    limit: usize,
    sleep_for: Option<&RefCell<S>>,
  ) -> CronResult<Option<TickStats>>
  where
    S: FnMut(Duration) -> F,
    F: Future<Output = ()>,
  {
    if limit == 0 {
      return Ok(Some(TickStats::default()));
    }
    let now_sec = (now_ms / 1000) as i64;
    let epoch = Epoch::new(self.owner_epoch.get());
    let mut fenced = false;
    let mut locked = false;
    let owner_node = self.owner_node;
    let mut stats = TickStats::default();
    let mut claimed_li: Vec<(CronJobMeta, C::Claim)> = Vec::new();

    let expired_li = defer_locked(
      self.store.poll_expired_run(now_ms, limit).await,
      &mut locked,
    )?;
    for run in expired_li {
      if stats.polled >= limit {
        break;
      }
      let Some(job) = defer_locked(
        self.store.get_job(run.tenant_id, run.job_id).await,
        &mut locked,
      )?
      else {
        continue;
      };
      let claim = match defer_locked(
        self
          .claim(CronClaimReq {
            tenant_id: run.tenant_id,
            job_id: run.job_id,
            fire_sec: run.fire_sec,
            next_fire_sec: job.next_fire_sec,
            now_ms,
            lease_ms: self.lease_ms,
            owner_node,
            owner_epoch: epoch,
          })
          .await,
        &mut locked,
      ) {
        Ok(Some(claim)) => claim,
        Ok(None) | Err(CronErr::JobNotFound) => continue,
        Err(CronErr::EpochFenced) if self.run_fence.is_some() => {
          fenced = true;
          continue;
        }
        Err(err) => return Err(err),
      };
      stats.polled += 1;
      claimed_li.push((job, claim));
    }

    let remaining = limit.saturating_sub(stats.polled);
    if remaining > 0 {
      let due_li = defer_locked(self.store.poll_due(now_sec, remaining).await, &mut locked)?;
      for job in due_li {
        let next_fire_sec = next_fire_sec_for(&job, now_sec)?;
        let fire_sec = job.next_fire_sec;

        let claim = match defer_locked(
          self
            .claim(CronClaimReq {
              tenant_id: job.tenant_id,
              job_id: job.job_id,
              fire_sec,
              next_fire_sec,
              now_ms,
              lease_ms: self.lease_ms,
              owner_node,
              owner_epoch: epoch,
            })
            .await,
          &mut locked,
        ) {
          Ok(Some(claim)) => claim,
          Ok(None) | Err(CronErr::JobNotFound) => continue,
          Err(CronErr::EpochFenced) if self.run_fence.is_some() => {
            fenced = true;
            continue;
          }
          Err(err) => return Err(err),
        };
        stats.polled += 1;
        claimed_li.push((job, claim));
      }
    }

    self
      .run_claimed_batch(claimed_li, now_ms, sleep_for, &mut stats)
      .await?;
    if fenced {
      return Err(CronErr::EpochFenced);
    }
    if locked && stats.polled == 0 {
      return Ok(None);
    }
    Ok(Some(stats))
  }
}

impl<C: CronStore + CronWakeSource, T: CronTarget, E: ErrorSink> ShardCronSched<C, T, E> {
  /// Returns the earliest timestamp in milliseconds needing scheduling attention (`O(T)` probe).
  pub async fn next_wake_ms(&self) -> CronResult<Option<u64>> {
    self.store.next_wake_ms().await
  }

  /// Runs until shutdown or an unrecovered error. A locked probe still permits
  /// one bounded tick so another tenant can progress. Idle retries are interruptible.
  pub async fn run_until<N, S, F>(
    &self,
    wake: &CronWake,
    limit: usize,
    mut now_ms: N,
    mut sleep_for: S,
  ) -> CronResult<TickStats>
  where
    N: FnMut() -> u64,
    S: FnMut(Duration) -> F,
    F: Future<Output = ()>,
  {
    let mut total = TickStats::default();
    let mut idle_retry = false;
    loop {
      if wake.is_shutdown() {
        return Ok(total);
      }
      if let Some(new_epoch) = wake.take_epoch() {
        self.set_owner_epoch(new_epoch);
      }

      let probe = self.store.next_wake_ms().await;
      // A slow probe can outlive a deadline or even a full lease interval.
      let cur_ms = now_ms();
      let delay = match probe {
        Ok(None) => {
          idle_retry = false;
          wake.notified().await;
          continue;
        }
        Ok(Some(due)) if due > cur_ms => {
          idle_retry = false;
          Duration::from_millis(due - cur_ms)
        }
        Ok(Some(_)) | Err(CronErr::KeyLocked) => {
          if wake.is_shutdown() {
            return Ok(total);
          }
          if let Some(new_epoch) = wake.take_epoch() {
            self.set_owner_epoch(new_epoch);
          }
          if idle_retry {
            idle_retry = false;
            RETRY_DELAY
          } else {
            match self.try_tick_at(cur_ms, limit).await {
              Ok(Some(step)) => {
                total.merge(step);
                if step.polled > 0 {
                  continue;
                }
                // Re-probing once after a zero-dispatch tick such as orphan retirement
                // lets the loop transition straight to idle wait without a spurious
                // RETRY_DELAY, while a persistent past deadline falls back to RETRY_DELAY.
                idle_retry = true;
                continue;
              }
              Ok(None) => {}
              Err(CronErr::EpochFenced) => {
                let Some(new_epoch) = wake.take_epoch() else {
                  return Err(CronErr::EpochFenced);
                };
                self.set_owner_epoch(new_epoch);
                continue;
              }
              Err(err) => return Err(err),
            }
            // A duplicate firing can also keep a past deadline at the index head.
            RETRY_DELAY
          }
        }
        Err(err) => return Err(err),
      };
      let _ = select(wake.notified(), sleep_for(delay)).await;
    }
  }
}

fn next_fire_sec_for(job: &CronJobMeta, now_sec: i64) -> Result<i64, CronTickErr> {
  let parsed = CronExpr::parse(&job.expr)?;
  if is_one_shot_expr(&job.expr) {
    return Ok(job.next_fire_sec);
  }
  parsed.next_fire_sec(now_sec, job.tz_offset_sec)
}

fn target_path_of(action: &CronAction) -> Box<str> {
  match action {
    CronAction::WorkerFn { target, .. } => format!("/{target}").into(),
    CronAction::EngineCmd { db_name, .. } => format!("db://{db_name}").into(),
    CronAction::TriggerEvent { topic, .. } => format!("trigger://{topic}").into(),
  }
}
