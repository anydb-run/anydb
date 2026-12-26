//! Backoff retry driver for durable tenant-retire cleanup tasks.
//!
//! Every worker runtime scans pending `tenant_retire_task` rows after startup
//! and keeps retrying them with exponential backoff until every task completes
//! or the worker stops.

use core::{cell::Cell, result::Result as CoreResult};
use std::{
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::TimeoutBudget;
use anydb_net::Shutdown;
use anydb_pg_engine::{EngineCtx, PgTenantDestroy};
use anydb_rel_sys::TenantRetireTaskRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, SpiRowCodec};
use anydb_spi_tenant::TenantDestroySpi;
use anydb_spi_type::{DatabaseId, DeadlineMs, RowCodec, RowScratch, SchemaId, TenantId};
use anydb_tenant::TenantPlane;
use hio::{Either, select, try_spawn_local_in};
use hio_ctrl::{BackoffState, ExpBackoff};
use hio_exec::sleep;

use super::{org_destroy::StaticTenantDestroy, sched::BACKGROUND_GROUP};

/// First retry delay after a failed resume pass.
pub const ORG_DESTROY_RESUME_BACKOFF_MIN: Duration = Duration::from_millis(50);
/// Ceiling of the exponential retry delay.
pub const ORG_DESTROY_RESUME_BACKOFF_MAX: Duration = Duration::from_secs(5);
/// Deadline granted to one bounded recovery pass.
pub const ORG_DESTROY_RESUME_PASS_TIMEOUT_MS: u64 = 5_000;
/// Maximum durable recovery tasks driven by one GC-holder pass.
const ORG_RECOVERY_TASK_MAX: usize = 16;
/// Tasks requested by one bounded recovery scan page.
const ORG_RECOVERY_PAGE_ROWS: usize = 64;
/// First idle delay after a GC-holder recovery pass found no pending task.
pub const GC_RECOVERY_IDLE_MIN: Duration = Duration::from_secs(5);
/// Ceiling of the exponential idle delay between empty recovery passes.
pub const GC_RECOVERY_IDLE_MAX: Duration = Duration::from_secs(60);
/// In-memory summary poll interval for a worker that is not the GC leader.
const GC_LEASE_SUMMARY_POLL: Duration = Duration::from_millis(200);

/// Per-worker explicit ownership flag preventing duplicate tenant-retire resume tasks.
#[derive(Clone, Default)]
pub struct OrgDestroyResumeGuard {
  active: Rc<Cell<bool>>,
}

impl OrgDestroyResumeGuard {
  /// Creates an unclaimed guard for one worker runtime.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Returns whether a resume task is currently claimed on this guard.
  #[must_use]
  pub fn is_active(&self) -> bool {
    self.active.get()
  }

  fn claim(&self) -> Option<ActiveGuard> {
    if self.active.get() {
      return None;
    }
    self.active.set(true);
    Some(ActiveGuard {
      active: Rc::clone(&self.active),
    })
  }
}

/// Releases explicit resume ownership when the background task exits or fails to spawn.
struct ActiveGuard {
  active: Rc<Cell<bool>>,
}

impl Drop for ActiveGuard {
  fn drop(&mut self) {
    self.active.set(false);
  }
}

/// Spawns one background tenant-retire resume task guarded by `resume_guard`.
pub fn spawn_org_destroy_resume_task<B>(
  plane: TenantPlane<B>,
  engine: Option<Rc<EngineCtx<B>>>,
  stop: &Shutdown,
  resume_guard: &OrgDestroyResumeGuard,
) -> bool
where
  B: KvStore + Clone + 'static,
{
  let Some(guard) = resume_guard.claim() else {
    return false;
  };
  let stop = stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _guard = guard;
    resume_org_destroy_loop(
      plane,
      engine,
      &stop,
      ORG_DESTROY_RESUME_BACKOFF_MIN,
      ORG_DESTROY_RESUME_BACKOFF_MAX,
    )
    .await;
  }) {
    log::debug!("tenant retire resume task could not start: {err}");
    return false;
  }
  true
}

/// Spawns the node-wide GC-holder recovery driver on the first worker core.
pub fn spawn_gc_recovery_task<B>(engine: Rc<EngineCtx<B>>, stop: &Shutdown)
where
  B: KvStore + Clone + 'static,
{
  let stop = stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    gc_recovery_loop(engine, &stop).await;
  }) {
    log::debug!("gc tenant recovery task could not start: {err}");
  }
}

/// Builds a microsecond [`BackoffState`] bounded by `[min, max]`.
fn duration_backoff(min: Duration, max: Duration) -> BackoffState {
  let base_us = u64::try_from(min.as_micros()).unwrap_or(u64::MAX).max(1);
  let cap_us = u64::try_from(max.as_micros())
    .unwrap_or(u64::MAX)
    .max(base_us);
  ExpBackoff::new(base_us, cap_us, 63).state()
}

/// Draws the next backoff delay clamped into `[min.min(max), max]`.
fn next_bounded_delay(backoff: &mut BackoffState, min: Duration, max: Duration) -> Duration {
  let floor = min.min(max);
  backoff.next_delay().min(max).max(floor)
}

/// Drives recovery only while this compute node owns the live GC lease.
async fn gc_recovery_loop<B>(engine: Rc<EngineCtx<B>>, stop: &Shutdown)
where
  B: KvStore + Clone + 'static,
{
  let mut idle_backoff = duration_backoff(GC_RECOVERY_IDLE_MIN, GC_RECOVERY_IDLE_MAX);
  let mut local_backoff = duration_backoff(GC_RECOVERY_IDLE_MIN, GC_RECOVERY_IDLE_MAX);
  loop {
    if stop.hit() {
      return;
    }
    let summary = engine.gc_lease_held_summary();
    let held = match summary {
      Some(held) => held,
      None => engine.holds_gc_lease(recovery_budget()).await,
    };
    if held {
      local_backoff.reset();
      let found = recover_pending_tenants(engine.tenant_plane(), Some(&engine), stop).await;
      let delay = if found {
        idle_backoff.reset();
        GC_RECOVERY_IDLE_MIN
      } else {
        next_bounded_delay(
          &mut idle_backoff,
          GC_RECOVERY_IDLE_MIN,
          GC_RECOVERY_IDLE_MAX,
        )
      };
      if wait_backoff(stop, delay).await {
        return;
      }
    } else {
      idle_backoff.reset();
      let delay = if summary.is_some() {
        GC_LEASE_SUMMARY_POLL
      } else {
        next_bounded_delay(
          &mut local_backoff,
          GC_RECOVERY_IDLE_MIN,
          GC_RECOVERY_IDLE_MAX,
        )
      };
      if wait_backoff(stop, delay).await {
        return;
      }
    }
  }
}

/// Doubles the empty-scan delay up to [`GC_RECOVERY_IDLE_MAX`].
#[doc(hidden)]
pub fn next_gc_idle_delay(current: Duration) -> Duration {
  current.saturating_mul(2).min(GC_RECOVERY_IDLE_MAX)
}

/// Rebuilds one bounded task budget for GC-lease probing.
fn recovery_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(ORG_DESTROY_RESUME_PASS_TIMEOUT_MS)),
    None,
    None,
  )
}

fn recovery_deadline() -> Option<DeadlineMs> {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .ok()
    .and_then(|now| u64::try_from(now.as_millis()).ok())
    .map(|now_ms| DeadlineMs::new(now_ms.saturating_add(ORG_DESTROY_RESUME_PASS_TIMEOUT_MS)))
}

fn decode_retire_row(
  raw: &[u8],
  scratch: &mut RowScratch,
) -> CoreResult<TenantRetireTaskRow, String> {
  scratch.clear();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], scratch)
    .map_err(|err| err.to_string())?;
  TenantRetireTaskRow::decode(&decoded).map_err(|err| err.to_string())
}

async fn scan_pending_retire_tasks<B: KvStore + Clone>(
  plane: &TenantPlane<B>,
  limit: usize,
) -> CoreResult<Vec<TenantRetireTaskRow>, String> {
  let max_rows = limit.clamp(1, ORG_RECOVERY_PAGE_ROWS);
  let txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await
    .map_err(|err| err.to_string())?;
  let shard = ShardKey::from_u64(TenantId::ROOT.get());
  let range = RowRange::all_in_shard(shard, max_rows);
  let scan_res: CoreResult<Vec<TenantRetireTaskRow>, String> = async {
    let mut scan = txn
      .scan(TenantRetireTaskRow::TABLE, &range)
      .await
      .map_err(|err| err.to_string())?;
    let mut batch = RowBatch::new();
    let mut out = Vec::new();
    let mut scratch = RowScratch::new();
    while out.len() < max_rows
      && scan
        .next_batch(&mut batch, max_rows - out.len())
        .await
        .map_err(|err| err.to_string())?
        > 0
    {
      for raw in batch.iter() {
        out.push(decode_retire_row(raw.val, &mut scratch)?);
        if out.len() >= max_rows {
          break;
        }
      }
    }
    Ok(out)
  }
  .await;
  let _ = txn.rollback().await;
  scan_res
}

async fn drive_retire_once<B: KvStore + Clone + 'static>(
  plane: &TenantPlane<B>,
  engine: Option<&EngineCtx<B>>,
  task: &TenantRetireTaskRow,
) -> CoreResult<bool, String> {
  let Some(target) = TenantId::new(task.tenant_id) else {
    return plane.retire_step().await.map_err(|err| err.to_string());
  };
  let exists = plane
    .load_tenant(target)
    .await
    .map_err(|err| err.to_string())?
    .is_some();
  if !exists {
    return plane.retire_step().await.map_err(|err| err.to_string());
  }
  let children = plane
    .children_of(target)
    .await
    .map_err(|err| err.to_string())?;
  if !children.is_empty() {
    return plane.retire_step().await.map_err(|err| err.to_string());
  }
  if let Some(engine) = engine {
    let deadline = recovery_deadline();
    let destroy = StaticTenantDestroy::new(engine);
    PgTenantDestroy::new(engine)
      .prepare_tenant_destroy(target, deadline)
      .await
      .map_err(|err| err.to_string())?;
    destroy
      .finish_tenant_destroy(target, task.task_id, deadline)
      .await
      .map_err(|err| err.to_string())?;
    return Ok(true);
  }
  plane.retire_step().await.map_err(|err| err.to_string())
}

/// Runs bounded tenant-retire recovery passes.
async fn recover_pending_tenants<B: KvStore + Clone + 'static>(
  plane: &TenantPlane<B>,
  engine: Option<&EngineCtx<B>>,
  stop: &Shutdown,
) -> bool {
  let mut found = false;
  let mut remaining = ORG_RECOVERY_TASK_MAX;
  while remaining > 0 && !stop.hit() {
    let task_li = match scan_pending_retire_tasks(plane, 1).await {
      Ok(li) => li,
      Err(err) => {
        log::warn!("tenant retire recovery scan failed: {err}");
        break;
      }
    };
    let Some(task) = task_li.first() else {
      break;
    };
    found = true;
    remaining = remaining.saturating_sub(1);
    match drive_retire_once(plane, engine, task).await {
      Ok(true) => {}
      Ok(false) => break,
      Err(err) => {
        log::warn!(
          "tenant retire recovery failed for tenant {}: {err}",
          task.tenant_id
        );
        break;
      }
    }
  }
  found
}

/// Retries pending tenant-retire tasks with exponential backoff until idle.
pub async fn resume_org_destroy_loop<B>(
  plane: TenantPlane<B>,
  engine: Option<Rc<EngineCtx<B>>>,
  stop: &Shutdown,
  backoff_min: Duration,
  backoff_max: Duration,
) where
  B: KvStore + Clone + 'static,
{
  let mut backoff = duration_backoff(backoff_min, backoff_max);
  loop {
    if stop.hit() {
      return;
    }
    let task_li = match scan_pending_retire_tasks(&plane, ORG_RECOVERY_PAGE_ROWS).await {
      Ok(task_li) => task_li,
      Err(err) => {
        log::warn!("tenant retire resume could not list pending tasks: {err}");
        let delay = next_bounded_delay(&mut backoff, backoff_min, backoff_max);
        if wait_backoff(stop, delay).await {
          return;
        }
        continue;
      }
    };
    let pending = task_li.len();
    if pending == 0 {
      return;
    }
    let mut progressed = 0usize;
    for task in &task_li {
      if stop.hit() {
        return;
      }
      match drive_retire_once(&plane, engine.as_deref(), task).await {
        Ok(true) => progressed = progressed.saturating_add(1),
        Ok(false) => {}
        Err(err) => {
          log::warn!(
            "tenant retire resume failed for tenant {}: {err}",
            task.tenant_id
          );
          break;
        }
      }
    }
    if progressed > 0 {
      log::info!("tenant retire resume processed {progressed} of {pending} pending task(s)");
      match scan_pending_retire_tasks(&plane, ORG_RECOVERY_PAGE_ROWS).await {
        Ok(left) if left.is_empty() => return,
        Ok(left) => log::warn!("tenant retire resume left {} pending task(s)", left.len()),
        Err(err) => log::warn!("tenant retire resume could not recount pending tasks: {err}"),
      }
      backoff.reset();
    } else {
      log::warn!("tenant retire resume left {pending} pending task(s)");
    }
    let delay = next_bounded_delay(&mut backoff, backoff_min, backoff_max);
    if wait_backoff(stop, delay).await {
      return;
    }
  }
}

/// Waits one backoff window, reporting whether shutdown interrupted it.
async fn wait_backoff(stop: &Shutdown, delay: Duration) -> bool {
  matches!(select(stop.wait(), sleep(delay)).await, Either::Left(()))
}
