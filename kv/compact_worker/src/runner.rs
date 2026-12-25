//! Shared multi-scope async compaction worker loop, dynamic SST ID allocation, and drain release.

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::Poll,
  time::Duration,
};
use std::{
  cell::RefCell,
  collections::BTreeSet,
  rc::Rc,
};

use anydb_kv_compact_spi::{CompactionsStore, map_obj_err};
use anydb_spi_compact::{CompactErr, CompactResult, CompactScheduler, CompactionJob};
use anydb_spi_obj::{ListCursor, ListPageReq, ObjStore};
use hio::{Either, JoinHandle, select, spawn_local, time::sleep};
use hio_sync::Notify;
use sd_reload::DrainGate;

use crate::runner_exec::{CAS_RETRY_LIMIT, JobExecOpts, execute_one_job, now_wall_ms};

const PROBE_PREFIX: &str = "compactions/";
const MAX_BACKOFF_MS: u64 = 5_000;
const LIST_PAGE_LIMIT: usize = 256;
const RECLAIM_RETRY_LIMIT: u32 = 8;
const CLAIM_CAS_RETRY_LIMIT: u32 = 4;

/// Configuration for the shared multi-scope async compaction worker loop.
#[derive(Debug, Clone)]
pub struct LoopCfg {
  /// Stable worker or node identity written into claimed `.compactions` leases.
  pub worker_id: Box<str>,
  /// Idle polling interval in milliseconds when no jobs are claimed.
  pub poll_ms: u64,
  /// Interval in milliseconds between worker progress heartbeats.
  pub heartbeat_ms: u64,
  /// Lease timeout in milliseconds used when reclaiming expired running jobs.
  pub lease_timeout_ms: u64,
  /// Grace window in milliseconds to wait for in-flight jobs before releasing leases.
  pub shutdown_grace_ms: u64,
  /// Maximum concurrent compaction jobs executed by this worker.
  pub max_job_cnt: usize,
  /// LSM level at or above which tombstones may be dropped safely.
  pub bottommost_level: u8,
}

struct ExecTask<O> {
  obj: O,
  scope: Box<str>,
  job: CompactionJob,
  worker_id: Box<str>,
  heartbeat_ms: u64,
  bottommost_level: u8,
  released: Rc<Cell<bool>>,
  err_cnt: Rc<Cell<u64>>,
  last_err: Rc<RefCell<Option<CompactErr>>>,
}

async fn poll_once<F: Future + Unpin>(mut fut: F) -> Option<F::Output> {
  poll_fn(|cx| match Pin::new(&mut fut).poll(cx) {
    Poll::Ready(val) => Poll::Ready(Some(val)),
    Poll::Pending => Poll::Ready(None),
  })
  .await
}

/// Discovers active compaction scopes from `compactions/<scope>/<ver>.acmp` keys.
pub async fn discover_scope_li<O: ObjStore>(obj: &O) -> CompactResult<Vec<String>> {
  let mut scope_set = BTreeSet::new();
  let mut cursor: Option<ListCursor> = None;
  loop {
    let page = obj
      .list_page(&ListPageReq {
        prefix: Box::from(PROBE_PREFIX),
        start_after: cursor.clone(),
        limit: LIST_PAGE_LIMIT,
      })
      .await
      .map_err(map_obj_err)?;
    for meta in &page.item_li {
      if let Some(rest) = meta.key.as_str().strip_prefix(PROBE_PREFIX)
        && let Some((scope, _)) = rest.split_once('/')
        && !scope.is_empty()
      {
        scope_set.insert(scope.to_string());
      }
    }
    if !page.truncated {
      break;
    }
    let Some(next) = page.next_cursor else {
      break;
    };
    cursor = Some(next);
  }
  Ok(scope_set.into_iter().collect())
}

async fn execute_claimed_job<O: ObjStore + Clone>(task: ExecTask<O>) {
  if task.released.get() {
    return;
  }
  let store = CompactionsStore::new(task.obj.clone(), task.scope.as_ref());
  let opts = JobExecOpts {
    bottommost_level: task.bottommost_level,
    heartbeat_ms: task.heartbeat_ms,
    explicit_out_id: None,
    clock_override: None,
    released: Some(&task.released),
    retry_cas: true,
  };
  if let Err(err) = execute_one_job(&store, &task.job, &task.worker_id, &opts).await {
    task.err_cnt.set(task.err_cnt.get().saturating_add(1));
    *task.last_err.borrow_mut() = Some(err);
  }
}

/// Releases all `Running` jobs owned by `worker_id` across discovered and known scopes back to `Submitted`.
pub async fn release_worker_scope_li<O: ObjStore + Clone>(
  obj: &O,
  known_scope_li: &BTreeSet<String>,
  worker_id: &str,
) -> CompactResult<usize> {
  let mut all_scope_li = known_scope_li.clone();
  let mut first_err: Option<CompactErr> = None;
  match discover_scope_li(obj).await {
    Ok(fresh_li) => {
      for scope in fresh_li {
        all_scope_li.insert(scope);
      }
    }
    Err(err) => {
      first_err = Some(err);
    }
  }
  let mut released_cnt = 0_usize;
  for scope in all_scope_li {
    let store = CompactionsStore::new(obj.clone(), scope.as_str());
    for attempt in 0..CAS_RETRY_LIMIT {
      match store.release_worker_jobs(worker_id).await {
        Ok(cnt) => {
          released_cnt = released_cnt.saturating_add(cnt);
          break;
        }
        Err(CompactErr::CasConflict) if attempt + 1 < CAS_RETRY_LIMIT => {
          sleep(Duration::from_millis(u64::from((attempt % 4) + 1))).await;
        }
        Err(err) => {
          if first_err.is_none() {
            first_err = Some(err);
          }
          break;
        }
      }
    }
  }
  if let Some(err) = first_err {
    return Err(err);
  }
  Ok(released_cnt)
}

async fn drain_and_release<O: ObjStore + Clone>(
  obj: &O,
  gate: &DrainGate,
  released: &Cell<bool>,
  known_scope_li: &BTreeSet<String>,
  cfg: &LoopCfg,
) -> CompactResult<usize> {
  gate.begin_drain();
  if gate.in_flight() > 0 && cfg.shutdown_grace_ms > 0 {
    let _ = select(
      gate.drained(),
      sleep(Duration::from_millis(cfg.shutdown_grace_ms)),
    )
    .await;
  }
  released.set(true);
  release_worker_scope_li(obj, known_scope_li, &cfg.worker_id).await
}

async fn reclaim_scope_leases<O: ObjStore>(
  store: &CompactionsStore<O>,
  lease_timeout_ms: u64,
) -> CompactResult<()> {
  for attempt in 0..RECLAIM_RETRY_LIMIT {
    let now_ms = now_wall_ms()?;
    match store.reclaim_stale_jobs(now_ms, lease_timeout_ms).await {
      Ok(_) => return Ok(()),
      Err(CompactErr::CasConflict) if attempt + 1 < RECLAIM_RETRY_LIMIT => {
        sleep(Duration::from_millis(2_u64 << attempt.min(3))).await;
      }
      Err(err) => return Err(err),
    }
  }
  Err(CompactErr::CasConflict)
}

/// Runs the unified multi-scope async compaction worker loop until `stop_fut` resolves.
///
/// On stop, stops claiming new jobs, waits up to `cfg.shutdown_grace_ms` for active tasks via
/// [`DrainGate`], and returns remaining `Running` leases owned by `cfg.worker_id` back to
/// `Submitted` via [`CompactionsStore::release_worker_jobs`].
pub async fn run_worker_loop<O, S>(obj: O, cfg: &LoopCfg, stop_fut: S) -> CompactResult<S::Output>
where
  O: ObjStore + Clone + 'static,
  S: Future,
{
  let mut stop_fut = pin!(stop_fut);
  let gate = DrainGate::new();
  let done_wake = Rc::new(Notify::new());
  let released = Rc::new(Cell::new(false));
  let exec_err_cnt = Rc::new(Cell::new(0_u64));
  let mut prev_err_cnt = 0_u64;
  let last_exec_err = Rc::new(RefCell::new(None));
  let mut known_scope_li = BTreeSet::new();
  let mut handle_li: Vec<JoinHandle<()>> = Vec::new();
  let base_poll_ms = cfg.poll_ms.max(1);
  let mut backoff_ms = base_poll_ms;
  let mut scope_offset = 0_usize;

  let exit_val = loop {
    handle_li.retain(|h| !h.is_finished());

    if let Some(exit_val) = poll_once(stop_fut.as_mut()).await {
      break exit_val;
    }

    let scope_li = match discover_scope_li(&obj).await {
      Ok(list) => {
        backoff_ms = base_poll_ms;
        list
      }
      Err(_) => {
        let wait_dur = Duration::from_millis(backoff_ms);
        backoff_ms = backoff_ms
          .saturating_mul(2)
          .min(MAX_BACKOFF_MS.max(base_poll_ms));
        match select(
          stop_fut.as_mut(),
          select(sleep(wait_dur), done_wake.notified()),
        )
        .await
        {
          Either::Left(exit_val) => break exit_val,
          Either::Right(_) => continue,
        }
      }
    };

    for scope in &scope_li {
      known_scope_li.insert(scope.clone());
    }

    let mut claimed_any = false;
    let mut stop_now: Option<S::Output> = None;
    let scope_cnt = scope_li.len();
    if scope_cnt > 0 {
      let start_idx = scope_offset % scope_cnt;
      scope_offset = scope_offset.wrapping_add(1);
      for step in 0..scope_cnt {
        let scope = &scope_li[(start_idx + step) % scope_cnt];
        let store = CompactionsStore::new(obj.clone(), scope.as_str());
        if reclaim_scope_leases(&store, cfg.lease_timeout_ms)
          .await
          .is_err()
        {
          backoff_ms = backoff_ms
            .saturating_mul(2)
            .min(MAX_BACKOFF_MS.max(base_poll_ms));
          break;
        }

        let mut cas_retries = 0_u32;
        while gate.in_flight() < cfg.max_job_cnt {
          if let Some(exit_val) = poll_once(stop_fut.as_mut()).await {
            stop_now = Some(exit_val);
            break;
          }
          let Some(guard) = gate.enter() else {
            break;
          };
          let claim_ms = match now_wall_ms() {
            Ok(ms) => ms,
            Err(_) => {
              drop(guard);
              backoff_ms = backoff_ms
                .saturating_mul(2)
                .min(MAX_BACKOFF_MS.max(base_poll_ms));
              break;
            }
          };
          match store.claim_job(&cfg.worker_id, claim_ms).await {
            Ok(Some(job)) => {
              claimed_any = true;
              cas_retries = 0;
              backoff_ms = base_poll_ms;
              let task = ExecTask {
                obj: obj.clone(),
                scope: Box::from(scope.as_str()),
                job,
                worker_id: cfg.worker_id.clone(),
                heartbeat_ms: cfg.heartbeat_ms,
                bottommost_level: cfg.bottommost_level,
                released: Rc::clone(&released),
                err_cnt: Rc::clone(&exec_err_cnt),
                last_err: Rc::clone(&last_exec_err),
              };
              let wake_c = Rc::clone(&done_wake);
              let handle = spawn_local(async move {
                let _guard = guard;
                execute_claimed_job(task).await;
                wake_c.notify_one();
              });
              handle_li.push(handle);
            }
            Ok(None) => {
              drop(guard);
              break;
            }
            Err(CompactErr::CasConflict) => {
              drop(guard);
              cas_retries = cas_retries.saturating_add(1);
              if cas_retries > CLAIM_CAS_RETRY_LIMIT {
                backoff_ms = backoff_ms
                  .saturating_mul(2)
                  .min(MAX_BACKOFF_MS.max(base_poll_ms));
                break;
              }
              sleep(Duration::from_millis(2_u64 << (cas_retries - 1).min(4))).await;
            }
            Err(_) => {
              drop(guard);
              backoff_ms = backoff_ms
                .saturating_mul(2)
                .min(MAX_BACKOFF_MS.max(base_poll_ms));
              break;
            }
          }
        }
        if stop_now.is_some() {
          break;
        }
      }
    }

    if let Some(exit_val) = stop_now {
      break exit_val;
    }

    let cur_err_cnt = exec_err_cnt.get();
    if cur_err_cnt > prev_err_cnt {
      prev_err_cnt = cur_err_cnt;
      if last_exec_err.borrow_mut().take().is_some() {
        claimed_any = false;
        backoff_ms = backoff_ms
          .saturating_mul(2)
          .min(MAX_BACKOFF_MS.max(base_poll_ms));
      }
    }

    let wait_ms = if claimed_any { 5 } else { backoff_ms };
    match select(
      stop_fut.as_mut(),
      select(sleep(Duration::from_millis(wait_ms)), done_wake.notified()),
    )
    .await
    {
      Either::Left(exit_val) => break exit_val,
      Either::Right(_) => {}
    }
  };

  let release_res = drain_and_release(&obj, &gate, &released, &known_scope_li, cfg).await;
  for h in handle_li {
    if h.is_finished() {
      let _ = h.await;
    }
  }
  release_res?;
  Ok(exit_val)
}
