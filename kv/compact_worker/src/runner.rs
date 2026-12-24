//! Shared multi-scope async compaction worker loop, dynamic SST ID allocation, and drain release.

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::Poll,
  time::Duration,
};
use std::{
  collections::BTreeSet,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_spi::{CompactionsStore, map_obj_err};
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactResult, CompactScheduler, CompactState, CompactionJob, SstId,
};
use anydb_spi_obj::{CodecKind, ListCursor, ListPageReq, ObjErr, ObjStore, PutCond};
use anydb_spi_type::{Epoch, JobId};
use hio::{Either, JoinHandle, select, spawn_local, time::sleep};

use crate::{
  drain::{DrainGate, LocalNotify},
  sst::{decode_sst, encode_sst, merge_sst_li, sst_obj_key},
};

const PROBE_PREFIX: &str = "compactions/";
const MAX_OUT_ID_RETRY: usize = 64;
const MAX_BACKOFF_MS: u64 = 5_000;
const LIST_PAGE_LIMIT: usize = 256;
const CAS_RETRY_LIMIT: u32 = 16;
const MARK_COMPACTED_RETRY_LIMIT: u32 = 32;
const RECLAIM_RETRY_LIMIT: u32 = 8;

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
}

fn now_wall_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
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

async fn next_output_sst_id<O: ObjStore>(
  obj: &O,
  scope: &str,
  job: &CompactionJob,
  state: Option<&CompactState>,
) -> CompactResult<u64> {
  let mut max_id = 0_u64;
  for id in &job.input_sst_li {
    max_id = max_id.max(id.0);
  }
  for id in &job.output_sst_li {
    max_id = max_id.max(id.0);
  }
  if let Some(st) = state {
    for j in &st.job_li {
      for id in &j.input_sst_li {
        max_id = max_id.max(id.0);
      }
      for id in &j.output_sst_li {
        max_id = max_id.max(id.0);
      }
    }
  }
  let sst_prefix = format!("sst/{scope}/");
  let mut cursor: Option<ListCursor> = None;
  loop {
    let page = obj
      .list_page(&ListPageReq {
        prefix: Box::from(sst_prefix.as_str()),
        start_after: cursor.clone(),
        limit: LIST_PAGE_LIMIT,
      })
      .await
      .map_err(map_obj_err)?;
    for meta in &page.item_li {
      if let Some(file) = meta.key.as_str().strip_prefix(&sst_prefix)
        && let Some(num_str) = file.strip_suffix(".asst")
        && let Ok(num) = num_str.parse::<u64>()
      {
        max_id = max_id.max(num);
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
  Ok(max_id.saturating_add(1))
}

async fn mark_compacted_retry<O: ObjStore>(
  store: &CompactionsStore<O>,
  job_id: JobId,
  worker_id: &str,
  epoch: Epoch,
  output_sst_li: Vec<SstId>,
) -> CompactResult<()> {
  for attempt in 0..MARK_COMPACTED_RETRY_LIMIT {
    match store
      .mark_compacted(
        job_id,
        worker_id,
        epoch,
        output_sst_li.clone(),
        now_wall_ms(),
      )
      .await
    {
      Ok(_) => return Ok(()),
      Err(CompactErr::CasConflict) if attempt + 1 < MARK_COMPACTED_RETRY_LIMIT => {
        sleep(Duration::from_millis(u64::from((attempt % 4) + 1))).await;
      }
      Err(err) => return Err(err),
    }
  }
  Err(CompactErr::CasConflict)
}

async fn heartbeat_retry<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  progress: CompactProgress,
) -> CompactResult<()> {
  for attempt in 0..CAS_RETRY_LIMIT {
    match store
      .heartbeat_job(job.id, worker_id, job.epoch, progress.clone())
      .await
    {
      Ok(_) => return Ok(()),
      Err(CompactErr::CasConflict) if attempt + 1 < CAS_RETRY_LIMIT => {
        sleep(Duration::from_millis(u64::from((attempt % 4) + 1))).await;
      }
      Err(err) => return Err(err),
    }
  }
  Err(CompactErr::CasConflict)
}

async fn fail_job<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  reason: &str,
) {
  for attempt in 0..CAS_RETRY_LIMIT {
    match store
      .mark_failed(job.id, worker_id, job.epoch, reason, now_wall_ms())
      .await
    {
      Ok(_) => return,
      Err(CompactErr::CasConflict) if attempt + 1 < CAS_RETRY_LIMIT => {
        sleep(Duration::from_millis(u64::from((attempt % 4) + 1))).await;
      }
      Err(_) => return,
    }
  }
}

async fn execute_claimed_job<O: ObjStore + Clone>(task: ExecTask<O>) {
  if task.released.get() {
    return;
  }
  let store = CompactionsStore::new(task.obj.clone(), task.scope.as_ref());
  let state_opt = store.load_state().await.ok();
  let mut decoded_li = Vec::with_capacity(task.job.input_sst_li.len());
  let mut bytes_done = 0_u64;
  let total_inputs = task.job.input_sst_li.len() as u64;
  let mut last_hb_ms = now_wall_ms();

  for (idx, sst_id) in task.job.input_sst_li.iter().enumerate() {
    if task.released.get() {
      return;
    }
    let key = match sst_obj_key(&task.scope, *sst_id) {
      Ok(k) => k,
      Err(err) => {
        fail_job(&store, &task.job, &task.worker_id, &err.to_string()).await;
        return;
      }
    };
    let raw = match task.obj.get(&key).await {
      Ok(data) => data,
      Err(err) => {
        if !task.released.get() {
          fail_job(&store, &task.job, &task.worker_id, &err.to_string()).await;
        }
        return;
      }
    };
    bytes_done = bytes_done.saturating_add(raw.data.len() as u64);
    let entry_li = match decode_sst(&raw.data) {
      Ok(entry_li) => entry_li,
      Err(err) => {
        fail_job(&store, &task.job, &task.worker_id, &err.to_string()).await;
        return;
      }
    };
    decoded_li.push(entry_li);

    let now_ms = now_wall_ms();
    if idx + 1 < task.job.input_sst_li.len()
      && now_ms.saturating_sub(last_hb_ms) >= task.heartbeat_ms
    {
      if task.released.get() {
        return;
      }
      let est_total = bytes_done
        .saturating_mul(total_inputs)
        .checked_div((idx + 1) as u64)
        .unwrap_or(bytes_done);
      let progress = CompactProgress {
        job_id: task.job.id,
        processed_byte: bytes_done,
        total_byte: est_total,
        output_sst_li: Vec::new(),
        updated_ms: now_ms,
      };
      if heartbeat_retry(&store, &task.job, &task.worker_id, progress)
        .await
        .is_err()
      {
        return;
      }
      last_hb_ms = now_ms;
    }
  }

  if task.released.get() {
    return;
  }

  let drop_tombstone = task.job.target_level >= task.bottommost_level;
  let merged = merge_sst_li(&decoded_li, drop_tombstone);
  let payload = match encode_sst(&merged) {
    Ok(bytes) => bytes,
    Err(err) => {
      fail_job(&store, &task.job, &task.worker_id, &err.to_string()).await;
      return;
    }
  };

  let hb_now = now_wall_ms();
  let pre_put_progress = CompactProgress {
    job_id: task.job.id,
    processed_byte: bytes_done,
    total_byte: bytes_done,
    output_sst_li: Vec::new(),
    updated_ms: hb_now,
  };
  if hb_now.saturating_sub(last_hb_ms) >= task.heartbeat_ms
    && heartbeat_retry(&store, &task.job, &task.worker_id, pre_put_progress)
      .await
      .is_err()
  {
    return;
  }

  if task.released.get() {
    return;
  }

  let mut candidate_id =
    match next_output_sst_id(&task.obj, &task.scope, &task.job, state_opt.as_ref()).await {
      Ok(id) => id,
      Err(err) => {
        if !task.released.get() {
          fail_job(&store, &task.job, &task.worker_id, &err.to_string()).await;
        }
        return;
      }
    };

  let mut out_id = SstId(candidate_id);
  let mut put_ok = false;
  for _ in 0..MAX_OUT_ID_RETRY {
    if task.released.get() {
      return;
    }
    out_id = SstId(candidate_id);
    let out_key = match sst_obj_key(&task.scope, out_id) {
      Ok(k) => k,
      Err(err) => {
        fail_job(&store, &task.job, &task.worker_id, &err.to_string()).await;
        return;
      }
    };
    match task
      .obj
      .put(
        &out_key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
    {
      Ok(_) => {
        put_ok = true;
        break;
      }
      Err(ObjErr::AlreadyExists) => {
        candidate_id = candidate_id.saturating_add(1);
      }
      Err(err) => {
        if !task.released.get() {
          fail_job(&store, &task.job, &task.worker_id, &err.to_string()).await;
        }
        return;
      }
    }
  }
  if !put_ok {
    fail_job(
      &store,
      &task.job,
      &task.worker_id,
      "output SST id allocation exhausted",
    )
    .await;
    return;
  }

  if task.released.get() {
    return;
  }

  let _ = mark_compacted_retry(
    &store,
    task.job.id,
    &task.worker_id,
    task.job.epoch,
    vec![out_id],
  )
  .await;
}

/// Releases all `Running` jobs owned by `worker_id` across discovered and known scopes back to `Submitted`.
pub async fn release_worker_scope_li<O: ObjStore + Clone>(
  obj: &O,
  known_scope_li: &BTreeSet<String>,
  worker_id: &str,
) -> CompactResult<usize> {
  let mut all_scope_li = known_scope_li.clone();
  if let Ok(fresh_li) = discover_scope_li(obj).await {
    for scope in fresh_li {
      all_scope_li.insert(scope);
    }
  }
  let mut released_cnt = 0_usize;
  let mut first_err: Option<CompactErr> = None;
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
  if let Some(err) = first_err
    && released_cnt == 0
  {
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

async fn reclaim_scope_leases<O: ObjStore>(store: &CompactionsStore<O>, lease_timeout_ms: u64) {
  for attempt in 0..RECLAIM_RETRY_LIMIT {
    match store
      .reclaim_stale_jobs(now_wall_ms(), lease_timeout_ms)
      .await
    {
      Ok(_) => break,
      Err(CompactErr::CasConflict) if attempt + 1 < RECLAIM_RETRY_LIMIT => {
        sleep(Duration::from_millis(2)).await;
      }
      Err(_) => break,
    }
  }
}

/// Runs the unified multi-scope async compaction worker loop until `stop_fut` resolves.
///
/// On stop, stops claiming new jobs, waits up to `cfg.shutdown_grace_ms` for active tasks via
/// [`DrainGate`], and returns remaining `Running` leases owned by `cfg.worker_id` back to
/// `Submitted` via [`CompactionsStore::release_worker_jobs`].
pub async fn run_worker_loop<O, S>(
  obj: O,
  cfg: &LoopCfg,
  stop_fut: S,
) -> CompactResult<S::Output>
where
  O: ObjStore + Clone + 'static,
  S: Future,
{
  let mut stop_fut = pin!(stop_fut);
  let gate = DrainGate::new();
  let done_wake = Rc::new(LocalNotify::new());
  let released = Rc::new(Cell::new(false));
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
        reclaim_scope_leases(&store, cfg.lease_timeout_ms).await;

        while gate.in_flight() < cfg.max_job_cnt {
          if let Some(exit_val) = poll_once(stop_fut.as_mut()).await {
            stop_now = Some(exit_val);
            break;
          }
          let Some(guard) = gate.enter() else {
            break;
          };
          match store.claim_job(&cfg.worker_id, now_wall_ms()).await {
            Ok(Some(job)) => {
              claimed_any = true;
              backoff_ms = base_poll_ms;
              let task = ExecTask {
                obj: obj.clone(),
                scope: Box::from(scope.as_str()),
                job,
                worker_id: cfg.worker_id.clone(),
                heartbeat_ms: cfg.heartbeat_ms,
                bottommost_level: cfg.bottommost_level,
                released: Rc::clone(&released),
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
              sleep(Duration::from_millis(2)).await;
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
