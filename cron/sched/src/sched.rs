//! Per-core Epoch-fenced shard cron scheduler with bounded concurrency and event-driven wakeups.

use std::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::{Pin, pin},
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use anydb_spi_cron::{
  CronAction, CronClaim, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunStatus, CronStore,
  CronTarget,
};
use anydb_spi_type::{Epoch, NodeId, TenantId as WorkerTenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink};
use cron_tick::CronExpr;
use hlc_clock::HlcTs;

use crate::kv_store::KvCronStore;

const DEFAULT_LEASE_MS: u64 = 30_000;
const DEFAULT_MAX_CONCURRENCY: usize = 16;

/// Store extension providing O(T) earliest-due and lease-expiry peeks for event-driven loops.
pub trait CronWakeSource {
  /// Returns the earliest timestamp in milliseconds needing scheduling or lease recovery,
  /// or `None` when no enabled jobs or active leases exist.
  fn next_wake_ms(&self) -> impl Future<Output = CronResult<Option<u64>>>;
}

impl<S: anydb_spi_kv::KvStore + Clone> CronWakeSource for KvCronStore<S> {
  fn next_wake_ms(&self) -> impl Future<Output = CronResult<Option<u64>>> {
    KvCronStore::next_wake_ms(self)
  }
}

#[derive(Default)]
struct CronWakeInner {
  dirty: Cell<bool>,
  shutdown: Cell<bool>,
  pending_epoch: Cell<Option<u64>>,
  waker: RefCell<Option<Waker>>,
}

/// Single-core `!Send` wakeup handle notifying an event-driven cron loop of
/// newly scheduled earlier jobs, shard epoch failovers, or graceful shutdown.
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

  fn wake_waiter(&self) {
    if let Some(waker) = self.inner.waker.borrow_mut().take() {
      waker.wake();
    }
  }

  /// Signals that a job was created, updated, or became earlier than the active timer.
  pub fn notify_schedule(&self) {
    self.inner.dirty.set(true);
    self.wake_waiter();
  }

  /// Signals an authoritative shard owner epoch update and wakes the loop immediately.
  pub fn notify_epoch(&self, epoch: u64) {
    self.inner.pending_epoch.set(Some(epoch));
    self.inner.dirty.set(true);
    self.wake_waiter();
  }

  /// Signals graceful shutdown and wakes any sleeping scheduler loop.
  pub fn shutdown(&self) {
    self.inner.shutdown.set(true);
    self.inner.dirty.set(true);
    self.wake_waiter();
  }

  /// Returns `true` after [`Self::shutdown`] has been called.
  #[must_use]
  pub fn is_shutdown(&self) -> bool {
    self.inner.shutdown.get()
  }

  fn take_epoch(&self) -> Option<u64> {
    self.inner.pending_epoch.take()
  }

  /// Resolves once a schedule update, epoch update, or shutdown signal arrives.
  pub async fn notified(&self) {
    poll_fn(|cx| {
      if self.inner.shutdown.get() || self.inner.dirty.replace(false) {
        return Poll::Ready(());
      }
      *self.inner.waker.borrow_mut() = Some(cx.waker().clone());
      Poll::Pending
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

/// Decentralized shard-local cron scheduler guarded by an owner epoch and execution node id.
pub struct ShardCronSched<C, T, E> {
  owner_epoch: Cell<u64>,
  owner_node: NodeId,
  lease_ms: u64,
  max_concurrency: usize,
  store: C,
  target: T,
  err_sink: E,
}

impl<C: CronStore, T: CronTarget, E: ErrorSink> ShardCronSched<C, T, E> {
  /// Constructs a scheduler owned at `owner_epoch` and executing node `owner_node`.
  pub fn new(owner_epoch: u64, owner_node: NodeId, store: C, target: T, err_sink: E) -> Self {
    Self {
      owner_epoch: Cell::new(owner_epoch),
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

  /// Updates the active owner epoch after shard failover or takeover.
  pub fn set_owner_epoch(&self, epoch: u64) {
    self.owner_epoch.set(epoch);
  }

  /// Returns the current owner epoch held by this scheduler instance.
  pub fn owner_epoch(&self) -> u64 {
    self.owner_epoch.get()
  }

  /// Returns the executing node identifier held by this scheduler instance.
  #[inline]
  pub const fn owner_node(&self) -> NodeId {
    self.owner_node
  }

  async fn execute_and_complete(
    &self,
    job: CronJobMeta,
    claim: CronClaim,
    now_sec: i64,
  ) -> CronResult<CronRunStatus> {
    let res = self.target.execute(&job, claim.fire_sec).await;
    let (status, err_msg) = match res {
      Ok(()) => (CronRunStatus::Succeeded, None),
      Err(err) => {
        let msg: Box<str> = err.to_string().into();
        let target_path: Box<str> = match &job.action {
          CronAction::WorkerFn { target, .. } => format!("/{target}").into(),
          CronAction::DbCmd { db_name, .. } => format!("db://{db_name}").into(),
        };
        self
          .err_sink
          .record_error(ErrorRecord {
            event_id: job.job_id.get(),
            tenant_id: WorkerTenantId::from_nonzero(job.tenant_id.nonzero()),
            target_path,
            err_code: Box::from("CRON_EXEC_FAILED"),
            err_msg: msg.clone(),
            ts: HlcTs::new(u64::try_from(now_sec).unwrap_or(0).saturating_mul(1000), 0),
            attempt: claim.attempt,
          })
          .await
          .map_err(|sink_err| CronErr::Store(format!("cron error sink failed: {sink_err}").into()))?;
        (CronRunStatus::Failed, Some(msg))
      }
    };
    self
      .store
      .complete_run(&claim, now_sec, status, err_msg)
      .await?;
    Ok(status)
  }

  async fn run_claimed_batch(
    &self,
    claimed_li: Vec<(CronJobMeta, CronClaim)>,
    now_sec: i64,
    stats: &mut TickStats,
  ) -> CronResult<()> {
    if claimed_li.is_empty() {
      return Ok(());
    }
    if self.max_concurrency <= 1 || claimed_li.len() == 1 {
      for (job, claim) in claimed_li {
        match self.execute_and_complete(job, claim, now_sec).await? {
          CronRunStatus::Succeeded => stats.succeeded += 1,
          CronRunStatus::Failed => stats.failed += 1,
          CronRunStatus::Running => {}
        }
      }
      return Ok(());
    }

    type ExecFut<'a> = Pin<Box<dyn Future<Output = CronResult<CronRunStatus>> + 'a>>;
    let mut pending = claimed_li.into_iter();
    let cap = self.max_concurrency;
    let mut active: Vec<Option<ExecFut<'_>>> = Vec::with_capacity(cap);
    for _ in 0..cap {
      if let Some((job, claim)) = pending.next() {
        active.push(Some(Box::pin(self.execute_and_complete(job, claim, now_sec))));
      } else {
        break;
      }
    }

    let mut first_err: Option<CronErr> = None;
    poll_fn(|cx| {
      let mut any_active = false;
      for slot in &mut active {
        let Some(fut) = slot.as_mut() else {
          continue;
        };
        match fut.as_mut().poll(cx) {
          Poll::Ready(res) => {
            match res {
              Ok(CronRunStatus::Succeeded) => stats.succeeded += 1,
              Ok(CronRunStatus::Failed) => stats.failed += 1,
              Ok(CronRunStatus::Running) => {}
              Err(err) => {
                if first_err.is_none() {
                  first_err = Some(err);
                }
              }
            }
            if first_err.is_none()
              && let Some((job, claim)) = pending.next()
            {
              *slot = Some(Box::pin(self.execute_and_complete(job, claim, now_sec)));
              any_active = true;
              cx.waker().wake_by_ref();
            } else {
              *slot = None;
            }
          }
          Poll::Pending => {
            any_active = true;
          }
        }
      }
      if any_active {
        Poll::Pending
      } else {
        Poll::Ready(())
      }
    })
    .await;

    if let Some(err) = first_err {
      return Err(err);
    }
    Ok(())
  }

  /// Polls expired in-flight leases and due jobs `<= now_sec`, atomically claims them,
  /// executes targets with bounded concurrency, propagates error-sink failures, and completes run records.
  pub async fn tick(&self, now_sec: i64, limit: usize) -> CronResult<TickStats> {
    if limit == 0 {
      return Ok(TickStats::default());
    }
    let now_ms = u64::try_from(now_sec).unwrap_or(0).saturating_mul(1000);
    let epoch = self.owner_epoch.get();
    let owner_node = self.owner_node;
    let mut stats = TickStats::default();
    let mut claimed_li: Vec<(CronJobMeta, CronClaim)> = Vec::new();

    let expired_li = self.store.poll_expired_run(now_ms, limit).await?;
    for run in expired_li {
      if stats.polled >= limit {
        break;
      }
      let Some(job) = self.store.get_job(run.tenant_id, run.job_id).await? else {
        continue;
      };
      let claim = match self
        .store
        .claim_due(CronClaimReq {
          tenant_id: run.tenant_id,
          job_id: run.job_id,
          fire_sec: run.fire_sec,
          next_fire_sec: job.next_fire_sec,
          now_ms,
          lease_ms: self.lease_ms,
          owner_node,
          owner_epoch: Epoch::new(epoch),
        })
        .await
      {
        Ok(Some(claim)) => claim,
        Ok(None) | Err(CronErr::JobNotFound) => continue,
        Err(err) => return Err(err),
      };
      stats.polled += 1;
      claimed_li.push((job, claim));
    }

    let remaining = limit.saturating_sub(stats.polled);
    if remaining > 0 {
      let due_li = self.store.poll_due(now_sec, remaining).await?;
      for job in due_li {
        let expr = CronExpr::parse(&job.expr)?;
        let next_fire_sec = expr.next_fire_sec(now_sec, job.tz_offset_sec)?;
        let fire_sec = job.next_fire_sec;

        let Some(claim) = self
          .store
          .claim_due(CronClaimReq {
            tenant_id: job.tenant_id,
            job_id: job.job_id,
            fire_sec,
            next_fire_sec,
            now_ms,
            lease_ms: self.lease_ms,
            owner_node,
            owner_epoch: Epoch::new(epoch),
          })
          .await?
        else {
          continue;
        };
        stats.polled += 1;
        claimed_li.push((job, claim));
      }
    }

    self.run_claimed_batch(claimed_li, now_sec, &mut stats).await?;
    Ok(stats)
  }
}

impl<C: CronStore + CronWakeSource, T: CronTarget, E: ErrorSink> ShardCronSched<C, T, E> {
  /// Returns the earliest timestamp in milliseconds needing scheduling attention (`O(T)` probe).
  pub async fn next_wake_ms(&self) -> CronResult<Option<u64>> {
    self.store.next_wake_ms().await
  }

  /// Runs an event-driven scheduling loop with zero idle full scans until `wake.shutdown()`
  /// or an unrecovered `EpochFenced` error.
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
    loop {
      if wake.is_shutdown() {
        return Ok(total);
      }
      if let Some(new_epoch) = wake.take_epoch() {
        self.set_owner_epoch(new_epoch);
      }

      let cur_ms = now_ms();
      let now_sec = i64::try_from(cur_ms / 1000).unwrap_or(i64::MAX);
      let next_wake = self.store.next_wake_ms().await?;

      if next_wake.is_some_and(|due| due <= cur_ms) {
        match self.tick(now_sec, limit).await {
          Ok(step) => {
            total.merge(step);
            if limit > 0 && step.polled >= limit {
              continue;
            }
          }
          Err(CronErr::EpochFenced) => {
            if let Some(new_epoch) = wake.take_epoch() {
              self.set_owner_epoch(new_epoch);
              continue;
            }
            return Err(CronErr::EpochFenced);
          }
          Err(err) => return Err(err),
        }
      }

      if wake.is_shutdown() {
        return Ok(total);
      }
      if let Some(new_epoch) = wake.take_epoch() {
        self.set_owner_epoch(new_epoch);
        continue;
      }

      let cur_after = now_ms();
      let next_after = self.store.next_wake_ms().await?;
      if let Some(due) = next_after {
        if due <= cur_after {
          continue;
        }
        let dur = Duration::from_millis(due - cur_after);
        let mut wake_fut = pin!(wake.notified());
        let mut sleep_fut = pin!(sleep_for(dur));
        poll_fn(|cx| {
          if wake_fut.as_mut().poll(cx).is_ready() || sleep_fut.as_mut().poll(cx).is_ready() {
            Poll::Ready(())
          } else {
            Poll::Pending
          }
        })
        .await;
      } else {
        wake.notified().await;
      }
    }
  }
}
