//! Backoff retry driver for durable org-destroy cleanup tasks.
//!
//! Every worker runtime scans pending org-destroy tasks after startup and
//! keeps retrying them with exponential backoff until every task completes or
//! the worker stops. An offline engine or an incomplete resource manifest
//! leaves the task durable and frozen; the next retry rechecks it instead of
//! reporting success or dropping the task.

use core::cell::Cell;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::EngineCtx;
use anydb_base::TimeoutBudget;
use anydb_kv::KvClient;
use anydb_net::Shutdown;
use anydb_org::TiKvOrgStore;
use hio::{Either, select, time::sleep, try_spawn_local_in};

use super::sched::BACKGROUND_GROUP;

/// First retry delay after a failed resume pass.
pub const ORG_DESTROY_RESUME_BACKOFF_MIN: Duration = Duration::from_millis(50);
/// Ceiling of the exponential retry delay.
pub const ORG_DESTROY_RESUME_BACKOFF_MAX: Duration = Duration::from_secs(5);
/// Deadline granted to one bounded recovery pass.
pub const ORG_DESTROY_RESUME_PASS_TIMEOUT_MS: u64 = 5_000;
/// Maximum durable recovery tasks driven by one GC-holder pass.
const ORG_RECOVERY_TASK_MAX: usize = 16;
/// Tasks requested by one bounded recovery scan page.
const ORG_RECOVERY_PAGE_ROWS: u32 = 16;
/// Idle delay before probing the GC lease again.
const ORG_RECOVERY_IDLE_MS: u64 = 500;

thread_local! {
  /// Whether this worker thread already owns a running resume task.
  static RESUME_ACTIVE: Cell<bool> = const { Cell::new(false) };
}

/// Releases the per-thread resume ownership when a task exits or is dropped.
struct ActiveGuard;

impl Drop for ActiveGuard {
  fn drop(&mut self) {
    RESUME_ACTIVE.with(|active| active.set(false));
  }
}

/// Spawns one background org-destroy resume task per worker thread.
///
/// A module listener and the PostgreSQL worker startup both call this hook;
/// the second call on the same thread is a no-op while a task is active.
pub fn spawn_org_destroy_resume_task<B>(store: TiKvOrgStore<B>, stop: &Shutdown)
where
  B: KvClient,
{
  let claimed = RESUME_ACTIVE.with(|active| {
    if active.get() {
      false
    } else {
      active.set(true);
      true
    }
  });
  if !claimed {
    return;
  }
  let guard = ActiveGuard;
  let stop = stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _guard = guard;
    resume_org_destroy_loop(
      store,
      &stop,
      ORG_DESTROY_RESUME_BACKOFF_MIN,
      ORG_DESTROY_RESUME_BACKOFF_MAX,
    )
    .await;
  }) {
    log::debug!("org destroy resume task could not start: {err}");
  }
}

/// Spawns the node-wide GC-holder recovery driver on the first worker core.
///
/// The worker thread registers every engine's cleanup hooks, so running the
/// durable org-destroy and database-retire recovery here gives all engines a
/// single lease-holder driver without exposing thread-local hooks to Infra.
pub fn spawn_gc_recovery_task<B>(
  store: TiKvOrgStore<B>,
  engine: Rc<EngineCtx<B>>,
  stop: &Shutdown,
) where
  B: KvClient,
{
  let stop = stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    gc_recovery_loop(store, engine, &stop).await;
  }) {
    log::debug!("gc org recovery task could not start: {err}");
  }
}

/// Drives recovery only while this compute node owns the live GC lease.
async fn gc_recovery_loop<B>(
  store: TiKvOrgStore<B>,
  engine: Rc<EngineCtx<B>>,
  stop: &Shutdown,
) where
  B: KvClient,
{
  loop {
    if stop.hit() {
      return;
    }
    if engine.holds_gc_lease(TimeoutBudget::empty()).await {
      recover_pending_org_and_db(&store, stop).await;
    }
    if wait_backoff(stop, Duration::from_millis(ORG_RECOVERY_IDLE_MS)).await {
      return;
    }
  }
}

/// Rebuilds one bounded task budget for a scan page or task step.
fn recovery_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(ORG_DESTROY_RESUME_PASS_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Runs cursor-paged org-destroy and database-retire recovery with fresh
/// budgets per family, page and task.
async fn recover_pending_org_and_db<B>(store: &TiKvOrgStore<B>, stop: &Shutdown)
where
  B: KvClient,
{
  let mut remaining = ORG_RECOVERY_TASK_MAX;
  let mut cursor = Vec::new();
  while remaining > 0 && !stop.hit() {
    let page = match store
      .pending_db_retire_page(&cursor, ORG_RECOVERY_PAGE_ROWS, recovery_budget())
      .await
    {
      Ok(page) => page,
      Err(err) => {
        log::warn!("db retire recovery scan failed: {err}");
        break;
      }
    };
    let next_cursor = page.next_cursor;
    for task in page.task_li {
      if remaining == 0 || stop.hit() {
        break;
      }
      remaining = remaining.saturating_sub(1);
      if let Err(err) = store
        .delete_db(task.org_id, task.db_id, task.generation, recovery_budget())
        .await
      {
        log::warn!(
          "db retire recovery failed for org {:?} db {:?}: {err}",
          task.org_id,
          task.db_id
        );
      }
    }
    let Some(next_cursor) = next_cursor else {
      break;
    };
    cursor = next_cursor;
  }
  let mut cursor = Vec::new();
  while remaining > 0 && !stop.hit() {
    let page = match store
      .pending_destroy_page(&cursor, ORG_RECOVERY_PAGE_ROWS, recovery_budget())
      .await
    {
      Ok(page) => page,
      Err(err) => {
        log::warn!("org destroy recovery scan failed: {err}");
        break;
      }
    };
    let next_cursor = page.next_cursor;
    for task in page.task_li {
      if remaining == 0 || stop.hit() {
        break;
      }
      remaining = remaining.saturating_sub(1);
      if let Err(err) = store.delete_org(task.org_id, recovery_budget()).await {
        log::warn!("org destroy recovery failed for org {:?}: {err}", task.org_id);
      }
    }
    let Some(next_cursor) = next_cursor else {
      break;
    };
    cursor = next_cursor;
  }
}

/// Retries pending org-destroy tasks with exponential backoff until idle.
///
/// The loop logs the number of pending tasks on both progress and failure so
/// operators can distinguish an offline engine from a completed recovery.
pub async fn resume_org_destroy_loop<B>(
  store: TiKvOrgStore<B>,
  stop: &Shutdown,
  backoff_min: Duration,
  backoff_max: Duration,
) where
  B: KvClient,
{
  let mut backoff = backoff_min;
  loop {
    if stop.hit() {
      return;
    }
    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(ORG_DESTROY_RESUME_PASS_TIMEOUT_MS)),
      None,
      None,
    );
    let pending = match store.pending_destroy_li(budget).await {
      Ok(task_li) => task_li.len(),
      Err(err) => {
        log::warn!("org destroy resume could not list pending tasks: {err}");
        if wait_backoff(stop, backoff).await {
          return;
        }
        backoff = backoff.saturating_mul(2).min(backoff_max);
        continue;
      }
    };
    if pending == 0 {
      return;
    }
    match store.resume_org_destroy(budget).await {
      Ok(done) => {
        log::info!("org destroy resume processed {done} of {pending} pending task(s)");
        if done >= pending {
          match store.pending_destroy_li(budget).await {
            Ok(task_li) if task_li.is_empty() => return,
            Ok(task_li) => {
              log::warn!("org destroy resume left {} pending task(s)", task_li.len());
            }
            Err(err) => log::warn!("org destroy resume could not recount pending tasks: {err}"),
          }
        }
        backoff = backoff_min;
      }
      Err(err) => {
        log::warn!("org destroy resume left {pending} pending task(s): {err}");
      }
    }
    if wait_backoff(stop, backoff).await {
      return;
    }
    backoff = backoff.saturating_mul(2).min(backoff_max);
  }
}

/// Waits one backoff window, reporting whether shutdown interrupted it.
async fn wait_backoff(stop: &Shutdown, delay: Duration) -> bool {
  matches!(select(stop.wait(), sleep(delay)).await, Either::Left(()))
}
