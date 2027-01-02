//! Shared multi-scope async compaction worker loop, dynamic SST ID allocation, and drain release.

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::Poll,
  time::Duration,
};
use std::{cell::RefCell, collections::BTreeSet, path::PathBuf, rc::Rc};

use anydb_kv_compact_spi::{ClaimedJob, CompactionsStore, JobExtMeta};
use anydb_spi_compact::{CompactErr, CompactResult, CompactionJob};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{Epoch, JobId};
use hio_ctrl::{BackoffState, ExpBackoff, cas_backoff_wait};
use hio_exec::{Either, JoinHandle, select, sleep, spawn_local, try_now_ms};
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use sd_reload::DrainGate;

pub use crate::runner_exec::{discover_scope_li, release_worker_scope_li};
use crate::{
  gc::{ScopeGcTracker, sweep_discovered_scopes_round},
  manifest_gc::{ManifestGcTracker, MetaGcSweepCtx, sweep_periodic_meta_gc_scopes},
  runner_exec::{
    ClockOverride, JobExecOpts, StagingDir, WorkerRetryingObj, execute_one_job, now_wall_ms,
  },
};

const MAX_BACKOFF_MS: u64 = 5_000;
const MAX_IDLE_BACKOFF_MS: u64 = MAX_BACKOFF_MS * 4;
const MAX_GC_BACKOFF_MS: u64 = 60_000;
const DISCOVER_REFRESH_MIN_MS: u64 = 250;
const CLAIM_CAS_RETRY_LIMIT: u32 = 4;

/// Structured non-fatal background error emitted by compaction worker and SafeGc loops.
#[derive(Debug)]
pub enum WorkerLoopEvent<'a> {
  /// A compaction job failed on `scope` before per-scope backoff was applied.
  JobFailed {
    /// Scope owning the failed job.
    scope: &'a str,
    /// Identifier of the failed job.
    job_id: JobId,
    /// Concrete compaction error returned during execution.
    err: &'a CompactErr,
  },
  /// Scope discovery failed on this poll tick before backoff.
  DiscoveryFailed {
    /// Concrete failure returned while listing or decoding active scopes.
    err: &'a CompactErr,
  },
  /// Reclaiming or claiming a job failed on `scope` before per-scope backoff.
  ClaimFailed {
    /// Scope whose claim/reclaim attempt failed.
    scope: &'a str,
    /// Concrete failure returned by `.compactions` store.
    err: &'a CompactErr,
  },
  /// One scope's `SafeGc` sweep failed cleanly without deleting objects.
  GcScopeFailed {
    /// Scope whose Manifest or object listing failed.
    scope: &'a str,
    /// Concrete `SafeGc` failure for `scope`.
    err: &'a CompactErr,
  },
  /// Background `SafeGc` discovery failed for the entire sweep tick before bounded backoff.
  GcBatchFailed {
    /// Concrete failure returned by [`sweep_discovered_scopes_round`].
    err: &'a CompactErr,
  },
}

/// Batch returned by [`ScopeDiscovery::poll_scopes`]: `(is_full_snapshot, scope_li)`.
pub type ScopeBatch = (bool, Vec<String>);

/// Incremental or full-scan scope discovery source driving [`run_worker_loop_with`].
pub trait ScopeDiscovery {
  /// Polls for active scopes when due.
  ///
  /// Returns `Ok(None)` when no refresh is needed on this tick, `Ok(Some((true, list)))` for an
  /// authoritative full snapshot (allowing vanished scopes to be evicted), or `Ok(Some((false, delta)))`
  /// for an incremental batch of newly discovered scopes.
  fn poll_scopes(
    &mut self,
    last_refresh_ms: Option<u64>,
    now_mono_ms: u64,
    discover_refresh_ms: u64,
  ) -> impl Future<Output = CompactResult<Option<ScopeBatch>>>;

  /// Receives concrete job execution failures before per-scope backoff is applied.
  fn on_job_error(&mut self, _scope: &str, _job_id: JobId, _err: &CompactErr) {}

  /// Receives concrete scope-discovery failures before discovery backoff is applied.
  fn on_discovery_error(&mut self, _err: &CompactErr) {}

  /// Receives concrete job claim/reclaim failures before per-scope backoff is applied.
  fn on_scope_error(&mut self, _scope: &str, _err: &CompactErr) {}
}

struct ObjPrefixDiscovery<O, F> {
  obj: O,
  on_event: Rc<RefCell<F>>,
}

impl<O: ObjStore, F: FnMut(WorkerLoopEvent<'_>)> ScopeDiscovery for ObjPrefixDiscovery<O, F> {
  async fn poll_scopes(
    &mut self,
    last_refresh_ms: Option<u64>,
    now_mono_ms: u64,
    discover_refresh_ms: u64,
  ) -> CompactResult<Option<(bool, Vec<String>)>> {
    let due =
      last_refresh_ms.is_none_or(|last| now_mono_ms.saturating_sub(last) >= discover_refresh_ms);
    if !due {
      return Ok(None);
    }
    Ok(Some((true, discover_scope_li(&self.obj).await?)))
  }

  fn on_job_error(&mut self, scope: &str, job_id: JobId, err: &CompactErr) {
    (self.on_event.borrow_mut())(WorkerLoopEvent::JobFailed { scope, job_id, err });
  }

  fn on_discovery_error(&mut self, err: &CompactErr) {
    (self.on_event.borrow_mut())(WorkerLoopEvent::DiscoveryFailed { err });
  }

  fn on_scope_error(&mut self, scope: &str, err: &CompactErr) {
    (self.on_event.borrow_mut())(WorkerLoopEvent::ClaimFailed { scope, err });
  }
}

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
  /// Local directory holding SST spill files for this loop.
  ///
  /// The standalone compaction daemon always resolves it from `compact.nt work_dir` or the
  /// node data directory; an embedded loop without either leaves it unset and a spill then
  /// fails instead of writing into an arbitrary directory.
  pub staging_dir: Option<PathBuf>,
}

fn jittered_backoff(min_ms: u64, max_ms: u64) -> BackoffState {
  ExpBackoff::from_duration(
    Duration::from_millis(min_ms),
    Duration::from_millis(max_ms.max(min_ms)),
  )
  .state()
}

fn next_delay_ms(backoff: &mut BackoffState) -> u64 {
  u64::try_from(backoff.next_equal_jitter().as_millis())
    .unwrap_or(u64::MAX)
    .max(1)
}

struct ScopeTrack<O> {
  store: CompactionsStore<WorkerRetryingObj<O>>,
  backoff: BackoffState,
  idle_backoff: BackoffState,
  next_retry_ms: u64,
}

impl<O: ObjStore + Clone> ScopeTrack<O> {
  fn new(obj: &O, scope: &str, base_poll_ms: u64) -> Self {
    let min_ms = base_poll_ms.max(1);
    Self {
      store: CompactionsStore::new(WorkerRetryingObj::new(obj.clone()), scope).with_epoch(Epoch(1)),
      backoff: jittered_backoff(min_ms, MAX_BACKOFF_MS),
      idle_backoff: jittered_backoff(min_ms, MAX_IDLE_BACKOFF_MS),
      next_retry_ms: 0,
    }
  }
}

type JobErrEntry = (Box<str>, JobId, CompactErr);
type JobErrQueue = Rc<RefCell<Vec<JobErrEntry>>>;

struct ExecTask<O> {
  store: CompactionsStore<WorkerRetryingObj<O>>,
  scope: Box<str>,
  job: CompactionJob,
  ext: Option<JobExtMeta>,
  worker_id: Box<str>,
  heartbeat_ms: u64,
  bottommost_level: u8,
  released: Rc<Cell<bool>>,
  err_scope_li: JobErrQueue,
  staging_dir: Option<Rc<StagingDir>>,
}

#[inline]
fn now_mono_ms() -> CompactResult<u64> {
  try_now_ms()
    .map_err(|_| CompactErr::Internal(Box::from("hio runtime monotonic clock unavailable")))
}

async fn poll_once<F: Future + Unpin>(mut fut: F) -> Option<F::Output> {
  poll_fn(|cx| match Pin::new(&mut fut).poll(cx) {
    Poll::Ready(val) => Poll::Ready(Some(val)),
    Poll::Pending => Poll::Ready(None),
  })
  .await
}

async fn execute_claimed_job<O: ObjStore + ObjStreamStore + Clone>(task: ExecTask<O>) {
  if task.released.get() {
    return;
  }
  let opts = JobExecOpts {
    bottommost_level: task.bottommost_level,
    heartbeat_ms: task.heartbeat_ms,
    explicit_out_id: None,
    clock_override: ClockOverride::default(),
    released: Some(&task.released),
    retry_cas: true,
    ext: task.ext,
    staging_dir: task.staging_dir.as_deref(),
  };
  if let Err(err) = execute_one_job(&task.store, &task.job, &task.worker_id, &opts).await {
    task
      .err_scope_li
      .borrow_mut()
      .push((task.scope, task.job.id, err));
  }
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

async fn reclaim_and_claim_once<O: ObjStore>(
  store: &mut CompactionsStore<O>,
  worker_id: &str,
  now_ms: u64,
  lease_timeout_ms: u64,
  synced_epoch: &mut bool,
) -> CompactResult<Option<ClaimedJob>> {
  match store
    .reclaim_and_claim_job(worker_id, now_ms, lease_timeout_ms)
    .await
  {
    Err(CompactErr::StaleEpoch { expected, actual }) if !*synced_epoch && expected > actual => {
      *synced_epoch = true;
      store.sync_epoch().await?;
      if store.epoch() < expected {
        return Err(CompactErr::StaleEpoch {
          expected,
          actual: store.epoch(),
        });
      }
      store
        .reclaim_and_claim_job(worker_id, now_ms, lease_timeout_ms)
        .await
    }
    other => other,
  }
}

fn apply_track_failure<O>(track: &mut ScopeTrack<O>, now_mono: u64) {
  let delay_ms = next_delay_ms(&mut track.backoff);
  track.next_retry_ms = now_mono.saturating_add(delay_ms);
}

fn apply_track_idle<O>(track: &mut ScopeTrack<O>, now_mono: u64) {
  track.backoff.reset();
  let delay_ms = next_delay_ms(&mut track.idle_backoff);
  track.next_retry_ms = now_mono.saturating_add(delay_ms);
}

fn record_scope_failure<O: ObjStore + Clone>(
  obj: &O,
  track_map: &mut HashMap<String, ScopeTrack<O>>,
  scope: &str,
  base_poll_ms: u64,
  now_mono: u64,
) {
  let track = match track_map.get_mut(scope) {
    Some(existing) => existing,
    None => track_map
      .entry(scope.to_owned())
      .or_insert_with(|| ScopeTrack::new(obj, scope, base_poll_ms)),
  };
  apply_track_failure(track, now_mono);
}

fn clear_track_backoff<O>(track: &mut ScopeTrack<O>) {
  track.backoff.reset();
  track.idle_backoff.reset();
  track.next_retry_ms = 0;
}

/// Configuration enabling periodic watermark-safe orphan SST GC alongside the worker loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcLoopCfg {
  /// Minimum orphan age in milliseconds after leaving active Manifest/compactions before deletion.
  pub grace_ms: u64,
  /// Interval in milliseconds between background scope GC sweeps (`0` derives from `grace_ms`).
  pub sweep_interval_ms: u64,
  /// Maximum total orphan and manifest-edit tracking entries retained across scopes.
  pub max_entries: usize,
  /// Maximum orphan and manifest-edit tracking entries retained for any single scope.
  pub scope_quota: usize,
}

/// Runs [`run_worker_loop`] concurrently with a periodic watermark-safe [`crate::SafeGc`] sweep loop
/// over discovered Manifest-backed scopes until `stop_fut` resolves, reporting concrete background
/// errors via `on_event` and applying bounded backoff when sweeps fail consecutively.
pub async fn run_worker_and_gc_loop<O, S, F>(
  obj: O,
  cfg: &LoopCfg,
  gc_cfg: GcLoopCfg,
  stop_fut: S,
  on_event: F,
) -> CompactResult<S::Output>
where
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: Future,
  F: FnMut(WorkerLoopEvent<'_>) + 'static,
{
  let sweep_ms = if gc_cfg.sweep_interval_ms > 0 {
    gc_cfg.sweep_interval_ms
  } else {
    (gc_cfg.grace_ms / 2).clamp(250, 30_000)
  };
  let shared_event = Rc::new(RefCell::new(on_event));
  let gc_stopped = Rc::new(Cell::new(false));
  let gc_wake = Rc::new(Notify::new());
  // SafeGc and scope discovery each own the retry budget for their requests.
  let gc_obj = obj.clone();
  let stopped_c = Rc::clone(&gc_stopped);
  let wake_c = Rc::clone(&gc_wake);
  let event_c = Rc::clone(&shared_event);
  let gc_handle = spawn_local(async move {
    let mut tracker = ScopeGcTracker::new(gc_cfg.max_entries).with_scope_quota(gc_cfg.scope_quota);
    let mut manifest_tracker =
      ManifestGcTracker::new(gc_cfg.max_entries).with_scope_quota(gc_cfg.scope_quota);
    let mut gc_backoff = jittered_backoff(sweep_ms, MAX_GC_BACKOFF_MS);
    let mut gc_wait = Duration::from_millis(sweep_ms);
    loop {
      if stopped_c.get() {
        break;
      }
      match select(sleep(gc_wait), wake_c.notified()).await {
        Either::Left(()) => {}
        Either::Right(()) => {
          if stopped_c.get() {
            break;
          }
        }
      }
      if stopped_c.get() {
        break;
      }
      let now_ms = match now_wall_ms() {
        Ok(ms) => ms,
        Err(err) => {
          (event_c.borrow_mut())(WorkerLoopEvent::GcBatchFailed { err: &err });
          gc_wait = gc_backoff.next_equal_jitter();
          continue;
        }
      };
      match sweep_discovered_scopes_round(&gc_obj, now_ms, gc_cfg.grace_ms, &mut tracker).await {
        Ok(round) => {
          let mut failed_sst_scopes = HashSet::with_capacity(round.batch.failed_scope_li.len());
          for (scope, err) in &round.batch.failed_scope_li {
            failed_sst_scopes.insert(scope.clone());
            (event_c.borrow_mut())(WorkerLoopEvent::GcScopeFailed {
              scope: scope.as_ref(),
              err,
            });
          }
          match sweep_periodic_meta_gc_scopes(
            &gc_obj,
            MetaGcSweepCtx {
              scope_li: &round.scope_li,
              manifest_state_map: &round.manifest_state_map,
              failed_sst_scopes: &failed_sst_scopes,
              now_ms,
              min_age_ms: gc_cfg.grace_ms,
            },
            &mut manifest_tracker,
          )
          .await
          {
            Ok(meta_failures) => {
              let has_meta_failures = !meta_failures.is_empty();
              for (scope, err) in &meta_failures {
                (event_c.borrow_mut())(WorkerLoopEvent::GcScopeFailed {
                  scope: scope.as_ref(),
                  err,
                });
              }
              if (round.batch.deleted_cnt == 0
                && round.batch.kept_cnt == 0
                && round.batch.skipped_scope_cnt == 0)
                || !failed_sst_scopes.is_empty()
                || has_meta_failures
              {
                gc_wait = gc_backoff.next_equal_jitter();
              } else {
                gc_backoff.reset();
                gc_wait = Duration::from_millis(sweep_ms);
              }
            }
            Err(err) => {
              (event_c.borrow_mut())(WorkerLoopEvent::GcBatchFailed { err: &err });
              gc_wait = gc_backoff.next_equal_jitter();
            }
          }
        }
        Err(err) => {
          (event_c.borrow_mut())(WorkerLoopEvent::GcBatchFailed { err: &err });
          gc_wait = gc_backoff.next_equal_jitter();
        }
      }
    }
  });

  let discovery = ObjPrefixDiscovery {
    obj: obj.clone(),
    on_event: shared_event,
  };
  let worker_res = run_worker_loop_with(obj, cfg, stop_fut, discovery).await;
  gc_stopped.set(true);
  gc_wake.notify_one();
  let _ = gc_handle.await;
  worker_res
}

/// Runs the unified multi-scope async compaction worker loop until `stop_fut` resolves.
///
/// On stop, stops claiming new jobs, waits up to `cfg.shutdown_grace_ms` for active tasks via
/// [`DrainGate`], and returns remaining `Running` leases owned by `cfg.worker_id` back to
/// `Submitted` via [`CompactionsStore::release_worker_jobs`].
pub async fn run_worker_loop<O, S>(obj: O, cfg: &LoopCfg, stop_fut: S) -> CompactResult<S::Output>
where
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: Future,
{
  let discovery = ObjPrefixDiscovery {
    obj: obj.clone(),
    on_event: Rc::new(RefCell::new(|_ev: WorkerLoopEvent<'_>| {})),
  };
  run_worker_loop_with(obj, cfg, stop_fut, discovery).await
}

/// Runs the multi-scope compaction worker loop driven by a custom [`ScopeDiscovery`] source.
pub async fn run_worker_loop_with<O, S, D>(
  obj: O,
  cfg: &LoopCfg,
  stop_fut: S,
  mut discovery: D,
) -> CompactResult<S::Output>
where
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: Future,
  D: ScopeDiscovery,
{
  let mut stop_fut = pin!(stop_fut);
  let gate = DrainGate::new();
  let done_wake = Rc::new(Notify::new());
  let released = Rc::new(Cell::new(false));
  let err_scope_li: JobErrQueue = Rc::new(RefCell::new(Vec::new()));
  let mut known_scope_set = BTreeSet::new();
  let mut known_scope_li: Vec<String> = Vec::new();
  let mut scope_track_map: HashMap<String, ScopeTrack<O>> = HashMap::new();
  let mut handle_li: Vec<JoinHandle<()>> = Vec::new();
  let base_poll_ms = cfg.poll_ms.max(1);
  let discover_base_ms = base_poll_ms
    .saturating_mul(20)
    .clamp(DISCOVER_REFRESH_MIN_MS, MAX_BACKOFF_MS);
  let mut discover_refresh_ms = discover_base_ms;
  let mut refresh_backoff = jittered_backoff(discover_base_ms, MAX_IDLE_BACKOFF_MS);
  let mut discovery_backoff = jittered_backoff(base_poll_ms, MAX_BACKOFF_MS);
  let mut last_discover_ms: Option<u64> = None;
  let mut scope_offset = 0_usize;
  let staging_dir = cfg
    .staging_dir
    .as_ref()
    .map(|dir| Rc::new(StagingDir::new(dir.clone())));

  let loop_res: CompactResult<S::Output> = loop {
    handle_li.retain(|h| !h.is_finished());

    if let Some(exit_val) = poll_once(stop_fut.as_mut()).await {
      break Ok(exit_val);
    }

    let now_mono = match now_mono_ms() {
      Ok(ms) => ms,
      Err(err) => break Err(err),
    };
    if !err_scope_li.borrow().is_empty() {
      let failed_scopes: Vec<JobErrEntry> = err_scope_li.borrow_mut().drain(..).collect();
      for (scope, job_id, err) in failed_scopes {
        discovery.on_job_error(scope.as_ref(), job_id, &err);
        record_scope_failure(
          &obj,
          &mut scope_track_map,
          scope.as_ref(),
          base_poll_ms,
          now_mono,
        );
      }
    }

    match discovery
      .poll_scopes(last_discover_ms, now_mono, discover_refresh_ms)
      .await
    {
      Ok(Some((true, list))) => {
        last_discover_ms = Some(now_mono);
        discovery_backoff.reset();
        let fresh_set: BTreeSet<String> = list.into_iter().collect();
        scope_track_map.retain(|scope, _| fresh_set.contains(scope));
        let changed = fresh_set != known_scope_set;
        if changed {
          known_scope_li.clear();
          known_scope_li.extend(fresh_set.iter().cloned());
          known_scope_set = fresh_set;
        }
        if changed && !known_scope_set.is_empty() {
          refresh_backoff.reset();
          discover_refresh_ms = discover_base_ms;
        } else {
          discover_refresh_ms = next_delay_ms(&mut refresh_backoff);
        }
      }
      Ok(Some((false, delta))) => {
        last_discover_ms = Some(now_mono);
        discovery_backoff.reset();
        let mut added = false;
        for scope in delta {
          if known_scope_set.insert(scope) {
            added = true;
          }
        }
        if added {
          known_scope_li.clear();
          known_scope_li.extend(known_scope_set.iter().cloned());
          refresh_backoff.reset();
          discover_refresh_ms = discover_base_ms;
        } else {
          discover_refresh_ms = next_delay_ms(&mut refresh_backoff);
        }
      }
      Ok(None) => {}
      Err(err) => {
        discovery.on_discovery_error(&err);
        if known_scope_set.is_empty() {
          let wait_dur = Duration::from_millis(next_delay_ms(&mut discovery_backoff));
          match select(
            stop_fut.as_mut(),
            select(sleep(wait_dur), done_wake.notified()),
          )
          .await
          {
            Either::Left(exit_val) => break Ok(exit_val),
            Either::Right(_) => continue,
          }
        }
        last_discover_ms = Some(now_mono);
      }
    }

    let mut stop_now: Option<S::Output> = None;
    let mut loop_err: Option<CompactErr> = None;
    let scope_cnt = known_scope_li.len();
    if scope_cnt > 0 {
      let start_idx = scope_offset % scope_cnt;
      scope_offset = scope_offset.wrapping_add(1);
      for step in 0..scope_cnt {
        let scope = &known_scope_li[(start_idx + step) % scope_cnt];
        let track = match scope_track_map.get_mut(scope.as_str()) {
          Some(existing) => existing,
          None => scope_track_map
            .entry(scope.clone())
            .or_insert_with(|| ScopeTrack::new(&obj, scope.as_str(), base_poll_ms)),
        };
        let track_check_mono = match now_mono_ms() {
          Ok(ms) => ms,
          Err(err) => {
            loop_err = Some(err);
            break;
          }
        };
        if track.next_retry_ms > track_check_mono {
          continue;
        }

        let mut synced_epoch = false;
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
            Err(err) => {
              drop(guard);
              discovery.on_scope_error(scope.as_str(), &err);
              match now_mono_ms() {
                Ok(cur_mono) => apply_track_failure(track, cur_mono),
                Err(mono_err) => loop_err = Some(mono_err),
              }
              break;
            }
          };
          match reclaim_and_claim_once(
            &mut track.store,
            &cfg.worker_id,
            claim_ms,
            cfg.lease_timeout_ms,
            &mut synced_epoch,
          )
          .await
          {
            Ok(Some(claimed)) => {
              cas_retries = 0;
              clear_track_backoff(track);
              let task = ExecTask {
                store: track.store.clone(),
                scope: Box::from(scope.as_str()),
                job: claimed.job,
                ext: claimed.ext,
                worker_id: cfg.worker_id.clone(),
                heartbeat_ms: cfg.heartbeat_ms,
                bottommost_level: cfg.bottommost_level,
                released: Rc::clone(&released),
                err_scope_li: Rc::clone(&err_scope_li),
                staging_dir: staging_dir.as_ref().map(Rc::clone),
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
              match now_mono_ms() {
                Ok(cur_mono) => apply_track_idle(track, cur_mono),
                Err(mono_err) => loop_err = Some(mono_err),
              }
              break;
            }
            Err(CompactErr::CasConflict) => {
              drop(guard);
              cas_retries = cas_retries.saturating_add(1);
              if cas_retries > CLAIM_CAS_RETRY_LIMIT {
                match now_mono_ms() {
                  Ok(cur_mono) => apply_track_failure(track, cur_mono),
                  Err(mono_err) => loop_err = Some(mono_err),
                }
                break;
              }
              let _ = cas_backoff_wait(cas_retries.saturating_sub(1), None).await;
            }
            Err(err) => {
              drop(guard);
              discovery.on_scope_error(scope.as_str(), &err);
              match now_mono_ms() {
                Ok(cur_mono) => apply_track_failure(track, cur_mono),
                Err(mono_err) => loop_err = Some(mono_err),
              }
              break;
            }
          }
        }
        if stop_now.is_some() || loop_err.is_some() {
          break;
        }
      }
    }

    if let Some(err) = loop_err {
      break Err(err);
    }
    if let Some(exit_val) = stop_now {
      break Ok(exit_val);
    }

    let wait_ms = if gate.in_flight() >= cfg.max_job_cnt {
      discover_refresh_ms
    } else {
      base_poll_ms
    };
    match select(
      stop_fut.as_mut(),
      select(sleep(Duration::from_millis(wait_ms)), done_wake.notified()),
    )
    .await
    {
      Either::Left(exit_val) => break Ok(exit_val),
      Either::Right(_) => {}
    }
  };

  let release_res = drain_and_release(&obj, &gate, &released, &known_scope_set, cfg).await;
  for h in handle_li {
    if !h.is_finished() {
      h.cancel();
    }
    // reason: best-effort join of cancelled shutdown task
    let _ = h.await;
  }
  release_res?;
  loop_res
}
