//! Backoff retry driver for durable tenant-retire cleanup tasks.
//!
//! Every worker runtime scans pending `tenant_retire_task` rows after startup
//! and keeps retrying them with exponential backoff until every task completes
//! or the worker stops.

use core::{cell::Cell, result::Result as CoreResult};
use std::{rc::Rc, time::Duration};

use anydb_base::{TimeoutBudget, now_instant};
use anydb_net::Shutdown;
use anydb_pg_engine::{EngineCtx, PgTenantDestroy};
use anydb_rel_sys::TenantRetireTaskRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RawRow, RelKey, RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at,
};
use anydb_spi_tenant::TenantDestroySpi;
use anydb_spi_type::{DatabaseId, DeadlineMs, RowScratch, SchemaId, TenantId};
use anydb_tenant::TenantPlane;
use hio_ctrl::ExpBackoff;
use hio_exec::{
  Either, ExecError, JoinHandle, cold_pin, select, sleep, try_now_ms, try_now_ns,
  try_spawn_local_in, try_wall_clock_ms,
};
use ihash::HashSet;

use super::{org_destroy::StaticTenantDestroy, sched::BACKGROUND_GROUP};
use crate::server::engine_hub::{
  ControlPlaneResourceCursor, node_engine_hub, recover_control_plane_resources_pass,
};

/// First retry delay after a failed resume pass.
pub const ORG_DESTROY_RESUME_BACKOFF_MIN: Duration = Duration::from_millis(50);
/// Ceiling of the exponential retry delay.
pub const ORG_DESTROY_RESUME_BACKOFF_MAX: Duration = Duration::from_secs(5);
/// Deadline granted to one bounded recovery pass.
#[doc(hidden)]
pub const ORG_DESTROY_RESUME_PASS_TIMEOUT_MS: u64 = 5_000;
/// Maximum durable recovery tasks driven by one GC-holder pass.
const ORG_RECOVERY_TASK_MAX: usize = 16;
/// Tasks requested by one bounded recovery scan page.
const ORG_RECOVERY_PAGE_ROWS: usize = 64;
/// First idle delay after a GC-holder recovery pass found no pending task.
pub const GC_RECOVERY_IDLE_MIN: Duration = Duration::from_secs(5);
/// Ceiling of the exponential idle delay between empty recovery passes.
pub const GC_RECOVERY_IDLE_MAX: Duration = Duration::from_secs(60);
/// Poll interval while a stale `Some(true)` summary catches up to lease loss.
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
  engine: Option<Rc<EngineCtx<B, TenantPlane<B>>>>,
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
  if let Err(err) = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let _guard = guard;
      resume_org_destroy_loop(
        plane,
        engine,
        &stop,
        ORG_DESTROY_RESUME_BACKOFF_MIN,
        ORG_DESTROY_RESUME_BACKOFF_MAX,
      )
      .await;
    }),
  ) {
    log::debug!("tenant retire resume task could not start: {err}");
    return false;
  }
  true
}

/// Spawns the node-wide GC-holder recovery driver on the first worker core.
///
/// The returned handle owns the task, so the worker core keeps it and drains it
/// before closing the tenant plane instead of detaching it.
pub fn spawn_gc_recovery_task<B>(
  engine: Rc<EngineCtx<B, TenantPlane<B>>>,
  stop: &Shutdown,
) -> CoreResult<JoinHandle<()>, ExecError>
where
  B: KvStore + Clone + 'static,
{
  let stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      gc_recovery_loop(engine, &stop).await;
    }),
  )
}

/// Converts a duration into nanoseconds without overflowing `u64`.
fn dur_to_ns(dur: Duration) -> u64 {
  dur
    .as_secs()
    .saturating_mul(1_000_000_000)
    .saturating_add(u64::from(dur.subsec_nanos()))
}

/// Drives recovery only while this compute node owns the live GC lease.
async fn gc_recovery_loop<B>(engine: Rc<EngineCtx<B, TenantPlane<B>>>, stop: &Shutdown)
where
  B: KvStore + Clone + 'static,
{
  let mut cursor = RecoveryCursor::default();
  let mut res_cursor = ControlPlaneResourceCursor::default();
  let mut idle_backoff =
    ExpBackoff::from_duration(GC_RECOVERY_IDLE_MIN, GC_RECOVERY_IDLE_MAX).state();
  let mut res_backoff =
    ExpBackoff::from_duration(GC_RECOVERY_IDLE_MIN, GC_RECOVERY_IDLE_MAX).state();
  let mut local_backoff =
    ExpBackoff::from_duration(GC_RECOVERY_IDLE_MIN, GC_RECOVERY_IDLE_MAX).state();
  let mut tenant_due_ns: Option<u64> = None;
  let mut res_due_ns: Option<u64> = None;
  loop {
    if stop.hit() {
      return;
    }
    let summary = engine.gc_lease_held_summary();
    let held = summary != Some(false) && engine.holds_gc_lease(recovery_budget()).await;
    if held {
      local_backoff.reset();
      let now_ns = try_now_ns().ok();
      let run_tenant = now_ns
        .zip(tenant_due_ns)
        .is_none_or(|(now, due)| now >= due);
      let run_res = now_ns.zip(res_due_ns).is_none_or(|(now, due)| now >= due);
      if run_tenant {
        let pass = cold_pin(|| {
          recover_pending_tenants(
            engine.tenant_plane(),
            Some(&engine),
            stop,
            &mut cursor,
            ORG_RECOVERY_TASK_MAX,
          )
        })
        .await;
        let tenant_delay = if pass.is_some_and(|(pending, _)| pending > 0) {
          idle_backoff.reset();
          GC_RECOVERY_IDLE_MIN
        } else {
          idle_backoff.next_equal_jitter()
        };
        tenant_due_ns = try_now_ns()
          .ok()
          .map(|now| now.saturating_add(dur_to_ns(tenant_delay)));
      }
      if run_res {
        let hub = node_engine_hub();
        let res_pass = cold_pin(|| {
          recover_control_plane_resources_pass(
            engine.tenant_plane(),
            &hub,
            &mut res_cursor,
            ORG_RECOVERY_TASK_MAX,
            || stop.hit() || engine.gc_lease_held_summary() == Some(false),
          )
        })
        .await;
        if res_pass.recovered > 0 {
          log::info!(
            "gc control-plane recovery retired {} interrupted resource(s)",
            res_pass.recovered
          );
        }
        // Exhausted control-plane resource scanning must resume promptly without
        // collapsing the tenant-retirement page rotation backoff.
        let res_delay = if res_pass.budget_exhausted()
          && !stop.hit()
          && engine.gc_lease_held_summary() != Some(false)
        {
          res_backoff.reset();
          ORG_DESTROY_RESUME_BACKOFF_MIN
        } else if res_pass.recovered > 0 {
          res_backoff.reset();
          GC_RECOVERY_IDLE_MIN
        } else {
          res_backoff.next_equal_jitter()
        };
        res_due_ns = try_now_ns()
          .ok()
          .map(|now| now.saturating_add(dur_to_ns(res_delay)));
      }
      let delay = match (try_now_ns().ok(), tenant_due_ns, res_due_ns) {
        (Some(now), Some(t_due), Some(r_due)) => {
          Duration::from_nanos(t_due.min(r_due).saturating_sub(now))
        }
        _ => GC_RECOVERY_IDLE_MIN,
      };
      if !delay.is_zero() && wait_backoff(stop, delay).await {
        return;
      }
    } else {
      idle_backoff.reset();
      res_backoff.reset();
      res_cursor = ControlPlaneResourceCursor::default();
      tenant_due_ns = None;
      res_due_ns = None;
      let delay = if summary == Some(true) {
        GC_LEASE_SUMMARY_POLL
      } else {
        local_backoff.next_equal_jitter()
      };
      if wait_backoff(stop, delay).await {
        return;
      }
    }
  }
}

/// Rebuilds one bounded task budget for GC-lease probing.
fn recovery_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(now_instant() + Duration::from_millis(ORG_DESTROY_RESUME_PASS_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Builds a saturating `DeadlineMs` in the monotonic runtime clock domain.
#[doc(hidden)]
pub fn deadline_after_ms(now_ms: u64, timeout_ms: u64) -> DeadlineMs {
  DeadlineMs::new(now_ms.saturating_add(timeout_ms))
}

#[doc(hidden)]
pub fn recovery_deadline() -> Option<DeadlineMs> {
  try_now_ms()
    .ok()
    .map(|now_ms| deadline_after_ms(now_ms, ORG_DESTROY_RESUME_PASS_TIMEOUT_MS))
}

/// Builds the bounded pass deadline in the wall-clock domain checked by the
/// tenant plane and PG destroy adapters.
///
/// `TenantPlane` and `PgTenantDestroy` compare `DeadlineMs` against the shared
/// wall clock (`anydb_base::now_ms()`), while [`recovery_deadline`] stays in the
/// monotonic runtime domain, so recovery converts the bound at the SPI boundary.
fn destroy_deadline() -> Option<DeadlineMs> {
  try_wall_clock_ms()
    .ok()
    .map(|now_ms| deadline_after_ms(now_ms, ORG_DESTROY_RESUME_PASS_TIMEOUT_MS))
}

fn decode_retire_row(
  raw: RawRow<'_>,
  scratch: &mut RowScratch,
) -> CoreResult<TenantRetireTaskRow, String> {
  scratch.clear();
  decode_static_row_at::<TenantRetireTaskRow>(
    TenantRetireTaskRow::TABLE,
    raw.shard,
    raw.handle,
    raw.val,
    scratch,
  )
  .map_err(|err| err.to_string())
}

async fn scan_pending_retire_tasks<B: KvStore + Clone>(
  plane: &TenantPlane<B>,
  range: RowRange,
) -> CoreResult<RowBatch, String> {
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
  let mut batch = RowBatch::new();
  let read = async {
    let mut scan = txn.scan(TenantRetireTaskRow::TABLE, &range).await?;
    scan.next_batch(&mut batch, range.limit).await
  }
  .await;
  txn.rollback().await.map_err(|err| err.to_string())?;
  read.map_err(|err| err.to_string())?;
  Ok(batch)
}

// Track only one parent per sweep. Observe queued children on the normal scan
// instead of rescanning the task table every time a parent is encountered.
struct Cascade {
  task_id: u64,
  missing: HashSet<TenantId>,
  wrapped: bool,
}

#[derive(Default)]
struct RecoveryCursor {
  start: Vec<u8>,
  end: Vec<u8>,
  parent_end: Vec<u8>,
  child_turn: usize,
  cascade: Option<Cascade>,
}

impl RecoveryCursor {
  async fn page<B: KvStore + Clone>(
    &mut self,
    plane: &TenantPlane<B>,
    limit: usize,
  ) -> CoreResult<RowBatch, String> {
    let shard = ShardKey::from_u64(TenantId::ROOT.get());
    if self.start < self.end {
      let range = RowRange::forward(
        shard.clone(),
        self.start.as_slice(),
        self.end.as_slice(),
        limit,
      );
      let page = scan_pending_retire_tasks(plane, range).await?;
      if !page.is_empty() {
        return Ok(page);
      }
    }
    // Freeze the tail for a finite sweep even if new retirements arrive continuously.
    let tail = scan_pending_retire_tasks(
      plane,
      RowRange::reverse(shard.clone(), Vec::new(), Vec::new(), 1),
    )
    .await?;
    let Some(last) = tail.get(0) else {
      *self = Self::default();
      return Ok(tail);
    };
    let mut end = last.handle.to_vec();
    end.push(0);
    let page = scan_pending_retire_tasks(
      plane,
      RowRange::forward(shard, Vec::new(), end.as_slice(), limit),
    )
    .await?;
    self.start.clear();
    self.end = end;
    // A parent that disappeared before being revisited cannot hold up another one.
    if let Some(probe) = &mut self.cascade {
      if probe.wrapped {
        self.cascade = None;
      } else {
        probe.wrapped = true;
      }
    }
    // A parent probe spans multiple pages and a wrap. Freeze its own round
    // so a stream of new parents cannot keep earlier parents from retrying.
    if self.cascade.is_none() {
      self.parent_end.clone_from(&self.end);
      self.child_turn = self.child_turn.wrapping_add(1);
    }
    Ok(page)
  }

  fn advance(&mut self, handle: &[u8]) {
    self.start.clear();
    self.start.extend_from_slice(handle);
    self.start.push(0);
  }

  fn observe(&mut self, task: &TenantRetireTaskRow) -> Option<Cascade> {
    let probe = self.cascade.as_mut()?;
    if probe.wrapped && task.task_id >= probe.task_id {
      return self
        .cascade
        .take()
        .filter(|old| old.task_id == task.task_id);
    }
    if let Some(tid) = TenantId::new(task.tenant_id) {
      probe.missing.remove(&tid);
    }
    None
  }
}

async fn drive_retire_once<B: KvStore + Clone + 'static>(
  plane: &TenantPlane<B>,
  engine: Option<&EngineCtx<B, TenantPlane<B>>>,
  task: &TenantRetireTaskRow,
  cursor: &mut RecoveryCursor,
) -> CoreResult<bool, String> {
  let checked = cursor.observe(task);
  let target = TenantId::new(task.tenant_id)
    .filter(|id| !id.is_root())
    .ok_or("invalid tenant retire target")?;
  let exists = plane
    .load_tenant(target)
    .await
    .map_err(|err| err.to_string())?
    .is_some();
  if exists {
    let child_li = plane
      .children_of(target)
      .await
      .map_err(|err| err.to_string())?;
    if !child_li.is_empty() {
      // Do not drive another leaf implicitly via retire_step. Its engine may
      // still need to drain databases or finish a deferred retirement.
      let Some(checked) = checked else {
        if cursor.cascade.is_none() && cursor.start <= cursor.parent_end {
          cursor.cascade = Some(Cascade {
            task_id: task.task_id,
            missing: child_li.into_iter().collect(),
            wrapped: false,
          });
        }
        return Ok(false);
      };
      // A failed enqueue must not keep selecting the same child every round.
      let first = cursor.child_turn % child_li.len();
      let Some(&child) = child_li[first..]
        .iter()
        .chain(&child_li[..first])
        .find(|&tid| checked.missing.contains(tid))
      else {
        return Ok(false);
      };
      return plane
        .resume_retire_task(task, Some(child))
        .await
        .map_err(|err| err.to_string());
    }
  }
  // Recheck before engine cleanup and retire stale queue rows for tenants
  // already removed under a different completion token.
  if !plane
    .resume_retire_task(task, None)
    .await
    .map_err(|err| err.to_string())?
  {
    return Ok(false);
  }
  let deadline = destroy_deadline();
  if let Some(engine) = engine
    && exists
    && !TenantPlane::<B>::is_direct_retirement(task)
  {
    PgTenantDestroy::new(engine)
      .prepare_tenant_destroy(target, deadline)
      .await
      .map_err(|err| err.to_string())?;
    StaticTenantDestroy::new(engine)
      .finish_tenant_destroy(target, task.task_id, deadline)
      .await
      .map_err(|err| err.to_string())?;
  } else {
    let hub = node_engine_hub();
    plane
      .finish_tenant_destroy_with_hub(&hub, target, task.task_id, deadline)
      .await
      .map_err(|err| err.to_string())?;
  }
  Ok(true)
}

/// Scans one bounded page, wrapping only after exhausting the suffix. A failed
/// read leaves the cursor at the first unattempted row.
async fn recover_pending_tenants<B: KvStore + Clone + 'static>(
  plane: &TenantPlane<B>,
  engine: Option<&EngineCtx<B, TenantPlane<B>>>,
  stop: &Shutdown,
  cursor: &mut RecoveryCursor,
  limit: usize,
) -> Option<(usize, usize)> {
  let page = match cursor.page(plane, limit).await {
    Ok(page) => page,
    Err(err) => {
      log::warn!("tenant retire recovery scan failed: {err}");
      return None;
    }
  };
  let mut scratch = RowScratch::new();
  let mut progressed = 0;
  for raw in page.iter() {
    if stop.hit() {
      break;
    }
    // The infra summary may lag a lease transfer. Check the live catalog before every claim.
    if let Some(engine) = engine
      && (engine.gc_lease_held_summary() == Some(false)
        || !engine.holds_gc_lease(recovery_budget()).await
        || stop.hit())
    {
      break;
    }
    cursor.advance(raw.handle);
    let task = match decode_retire_row(raw, &mut scratch) {
      Ok(task)
        if task.root_id == TenantId::ROOT.get()
          && task.task_id != 0
          && task.key().to_handle().as_slice() == raw.handle =>
      {
        task
      }
      Ok(_) => {
        log::warn!("tenant retire recovery found an invalid task key");
        continue;
      }
      Err(err) => {
        log::warn!("tenant retire recovery could not decode task: {err}");
        continue;
      }
    };
    match drive_retire_once(plane, engine, &task, cursor).await {
      Ok(true) => progressed += 1,
      Ok(false) => {}
      Err(err) => log::warn!(
        "tenant retire recovery failed for task {} tenant {}: {err}",
        task.task_id,
        task.tenant_id
      ),
    }
  }
  Some((page.len(), progressed))
}

/// Retries pending tenant-retire tasks with exponential backoff until idle.
pub async fn resume_org_destroy_loop<B>(
  plane: TenantPlane<B>,
  engine: Option<Rc<EngineCtx<B, TenantPlane<B>>>>,
  stop: &Shutdown,
  backoff_min: Duration,
  backoff_max: Duration,
) where
  B: KvStore + Clone + 'static,
{
  let mut backoff = ExpBackoff::from_duration(backoff_min, backoff_max).state();
  let mut cursor = RecoveryCursor::default();
  let mut res_cursor = ControlPlaneResourceCursor::default();
  let hub = node_engine_hub();
  while !stop.hit() {
    let pending_res = cold_pin(|| {
      recover_pending_tenants(
        &plane,
        engine.as_deref(),
        stop,
        &mut cursor,
        ORG_RECOVERY_PAGE_ROWS,
      )
    })
    .await;
    let res_pass = cold_pin(|| {
      recover_control_plane_resources_pass(
        &plane,
        &hub,
        &mut res_cursor,
        ORG_RECOVERY_PAGE_ROWS,
        || stop.hit(),
      )
    })
    .await;
    match pending_res {
      Some((0, _)) if res_pass.completed() && res_pass.recovered == 0 && !res_pass.has_deferred => {
        return;
      }
      Some((pending, progressed)) if progressed > 0 || res_pass.recovered > 0 => {
        log::info!(
          "tenant retire resume processed {progressed} of {pending} pending task(s) and {} resource(s)",
          res_pass.recovered
        );
        backoff.reset();
      }
      _ => {}
    }
    let delay = if res_pass.budget_exhausted() {
      backoff_min
    } else {
      backoff.next_equal_jitter()
    };
    if wait_backoff(stop, delay).await {
      return;
    }
  }
}

/// Waits one backoff window, reporting whether shutdown interrupted it.
async fn wait_backoff(stop: &Shutdown, delay: Duration) -> bool {
  matches!(select(stop.wait(), sleep(delay)).await, Either::Left(()))
}
