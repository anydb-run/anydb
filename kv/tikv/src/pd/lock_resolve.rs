//! Keyspace-scoped GC lock scanning, resolution, and epoch-fenced completion proofs.

use std::{
  cell::RefCell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, TimeoutBudget};
use anydb_grpc::sched::BACKGROUND_GROUP;
use hio::{sync::AbortToken, try_spawn_local_in};
use hipstr::LocalHipStr;

use super::{
  gc::{GcCoordinator, GcPd},
  lock_state::{
    ConfirmedEnd, GcLeaseGuard, GcLeaseStamp, GcLockCfg, GcLockMetric, GcLockProgress, GcLockProof,
    GcLockStore, GcResolveReq, GcTxnResolveReport, NoGcLockStore, NoLeaseGuard,
  },
};
use crate::{
  backend::{
    KvClient, Route, ScanLockReq, ScanLockResp, filter_lock_max_version, locked_key_entry_cnt,
  },
  error::{KvError, KvResult, LockedKey},
  join::JoinGuard,
  lock::{LockResolver, ResolvedLockCache, TxnStatusCache},
};

const INTERNAL_GC_SOURCE: LocalHipStr<'static> = LocalHipStr::borrowed("internal_gc");
/// Region slices scanned before issuing a periodic lease check and progress write.
const PROGRESS_CHECKPOINT_REGION_INTERVAL: usize = 64;
/// Elapsed time before issuing a periodic lease check and progress write.
const PROGRESS_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(1);

/// Tracks dirty lock-resolution progress between batched checkpoints.
struct CheckpointState {
  dirty: bool,
  pending_region_cnt: usize,
  last_at: Instant,
}

impl CheckpointState {
  fn new() -> Self {
    Self {
      dirty: false,
      pending_region_cnt: 0,
      last_at: Instant::now(),
    }
  }

  fn mark(&mut self, region_cnt: usize) {
    self.dirty = true;
    self.pending_region_cnt = self.pending_region_cnt.saturating_add(region_cnt);
  }

  fn should_flush(&self) -> bool {
    self.dirty
      && (self.pending_region_cnt >= PROGRESS_CHECKPOINT_REGION_INTERVAL
        || self.last_at.elapsed() >= PROGRESS_CHECKPOINT_INTERVAL)
  }

  fn reset(&mut self) {
    self.dirty = false;
    self.pending_region_cnt = 0;
    self.last_at = Instant::now();
  }
}

#[derive(Debug, Clone, Default)]
struct SliceReport {
  metric: GcLockMetric,
}

/// Input context shared by concurrent slice tasks.
struct SliceCtx<B: KvClient> {
  backend: B,
  max_version: u64,
  cfg: GcLockCfg,
  budget: TimeoutBudget,
  abort: Option<AbortToken>,
  status_cache: Rc<RefCell<TxnStatusCache>>,
}

impl<B: KvClient> Clone for SliceCtx<B> {
  fn clone(&self) -> Self {
    Self {
      backend: self.backend.clone(),
      max_version: self.max_version,
      cfg: self.cfg,
      budget: self.budget,
      abort: self.abort.clone(),
      status_cache: Rc::clone(&self.status_cache),
    }
  }
}

impl GcCoordinator {
  /// Advances `txn_safe_point` and resolves all locks strictly below the approved
  /// `actual_txn_safe_point`, without advancing `gc_safe_point`.
  pub async fn advance_and_resolve_locks<P: GcPd, B: KvClient, G: GcLeaseGuard, S: GcLockStore>(
    &self,
    pd: &P,
    backend: &B,
    candidate: u64,
    ttl: i64,
    req: GcResolveReq<'_, G, S>,
  ) -> KvResult<GcTxnResolveReport> {
    let adv = self
      .advance_txn(pd, candidate, ttl, req.budget, req.abort)
      .await?;
    let mut resolve_req = req;
    resolve_req.actual_txn_safe_point = adv.new_txn_safe_point;
    let proof = self.resolve_locks_with(backend, resolve_req).await?;
    Ok(GcTxnResolveReport {
      advance: adv,
      proof,
    })
  }

  /// Scans and resolves locks across the whole keyspace using default bounds and
  /// no external lease/progress store.
  pub async fn resolve_locks<B: KvClient>(
    &self,
    backend: &B,
    actual_txn_safe_point: u64,
    cfg: GcLockCfg,
    budget: TimeoutBudget,
    abort: Option<&AbortToken>,
  ) -> KvResult<Option<GcLockProof>> {
    let guard = NoLeaseGuard;
    let store = NoGcLockStore;
    self
      .resolve_locks_with(
        backend,
        GcResolveReq {
          actual_txn_safe_point,
          stamp: GcLeaseStamp {
            keyspace_id: self.keyspace().id().get(),
            owner_id: [0_u8; 16],
            lease_epoch: 0,
          },
          guard: &guard,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg,
          budget,
          abort,
        },
      )
      .await
  }

  /// Scans and resolves every lock strictly older than `actual_txn_safe_point`
  /// (`start_ts <= actual_txn_safe_point - 1`) with epoch-fenced progress.
  ///
  /// When `actual_txn_safe_point == 0`, lock scanning and proof confirmation are
  /// skipped without subtracting.
  pub async fn resolve_locks_with<B: KvClient, G: GcLeaseGuard, S: GcLockStore>(
    &self,
    backend: &B,
    req: GcResolveReq<'_, G, S>,
  ) -> KvResult<Option<GcLockProof>> {
    let ks = self.keyspace().id().get();
    if backend.keyspace().id() != self.keyspace().id() {
      return Err(KvError::InvalidKeyspace(
        "lock resolution backend keyspace mismatch",
      ));
    }
    if req.stamp.keyspace_id != ks {
      return Err(KvError::InvalidKeyspace(
        "lock resolution lease keyspace mismatch",
      ));
    }
    check_cancel_and_budget(req.budget, req.abort)?;
    if req.actual_txn_safe_point == 0 {
      return Ok(None);
    }
    if !req.range_end.is_empty() && req.range_start >= req.range_end {
      return Err(KvError::RegionError(
        "lock resolution range must be non-empty",
      ));
    }
    let max_version = req.actual_txn_safe_point - 1;
    let cfg = req.cfg.normalized();
    verify_lease_live(req.guard, req.stamp, req.budget).await?;

    let mut progress = init_or_resume_progress(ks, max_version, &req).await?;
    if progress.confirmed_end == ConfirmedEnd::Complete {
      verify_lease_live(req.guard, req.stamp, req.budget).await?;
      let proof = proof_from_progress(&progress);
      req.store.save_proof(&proof).await?;
      return Ok(Some(proof));
    }

    let slice_ctx = SliceCtx {
      backend: backend.clone(),
      max_version,
      cfg,
      budget: req.budget,
      abort: req.abort.cloned(),
      status_cache: Rc::new(RefCell::new(TxnStatusCache::new())),
    };
    let mut ckpt = CheckpointState::new();
    if let Err(err) = scan_lock_loop(backend, &slice_ctx, &mut progress, &mut ckpt, &req).await {
      if ckpt.dirty
        && req.abort.is_none_or(|abort| !abort.is_aborted())
        && req.budget.expired_kind(Instant::now()).is_none()
      {
        let _ = req.store.save_progress(&progress).await;
      }
      return Err(err);
    }

    verify_lease_live(req.guard, req.stamp, req.budget).await?;
    if ckpt.dirty {
      req.store.save_progress(&progress).await?;
    }
    let proof = proof_from_progress(&progress);
    req.store.save_proof(&proof).await?;
    Ok(Some(proof))
  }
}

async fn scan_lock_loop<B: KvClient, G: GcLeaseGuard, S: GcLockStore>(
  backend: &B,
  slice_ctx: &SliceCtx<B>,
  progress: &mut GcLockProgress,
  ckpt: &mut CheckpointState,
  req: &GcResolveReq<'_, G, S>,
) -> KvResult<()> {
  let cfg = slice_ctx.cfg;
  while progress.confirmed_end != ConfirmedEnd::Complete {
    check_cancel_and_budget(req.budget, req.abort)?;
    let cursor = match &progress.confirmed_end {
      ConfirmedEnd::Empty => progress.range_start.clone(),
      ConfirmedEnd::Key(key) => key.clone(),
      ConfirmedEnd::Complete => break,
    };
    if reached_range_end(&cursor, &progress.range_end) {
      progress.confirmed_end = ConfirmedEnd::Complete;
      ckpt.mark(0);
      break;
    }

    let window = next_region_window(
      backend,
      &cursor,
      &progress.range_end,
      cfg.region_concurrency,
      req.budget,
    )
    .await?;

    if window.len() == 1 {
      let (slice_start, slice_end) = &window[0];
      let mut last_region_id = 0_u64;
      let mut sub_cursor = slice_start.clone();
      loop {
        check_cancel_and_budget(req.budget, req.abort)?;
        let resp = backend
          .scan_lock(ScanLockReq {
            start: sub_cursor.clone(),
            end: slice_end.clone(),
            max_version: slice_ctx.max_version,
            limit: cfg.scan_lock_limit,
            max_byte: cfg.batch_byte_limit,
            budget: req.budget,
            now: Instant::now(),
            request_source: Some(INTERNAL_GC_SOURCE),
          })
          .await?;
        let scanned_delta = if resp.region_id != 0 && resp.region_id != last_region_id {
          last_region_id = resp.region_id;
          1
        } else if resp.region_id == 0 {
          1
        } else {
          0
        };
        progress.metric.scanned_region_cnt = progress
          .metric
          .scanned_region_cnt
          .saturating_add(scanned_delta);
        progress.metric.rpc_round_cnt = progress.metric.rpc_round_cnt.saturating_add(1);
        let lock_cnt: usize = resp.lock_li.iter().map(locked_key_entry_cnt).sum();
        progress.metric.peak_batch_byte = progress.metric.peak_batch_byte.max(resp.byte_len);
        progress.metric.peak_batch_lock_cnt = progress.metric.peak_batch_lock_cnt.max(lock_cnt);

        let resolved = resolve_lock_page(slice_ctx, resp.lock_li).await?;
        progress.metric.resolved_lock_cnt =
          progress.metric.resolved_lock_cnt.saturating_add(resolved);

        if let Some(next) = resp.next_start {
          sub_cursor = next.clone();
          progress.confirmed_end = ConfirmedEnd::Key(next);
          ckpt.mark(scanned_delta);
          flush_checkpoint_if_due(ckpt, progress, req).await?;
          continue;
        }
        let region_done_end = resp.region_end;
        if reached_slice_end(&region_done_end, slice_end) {
          progress.confirmed_end = next_confirmed_end(slice_end, &progress.range_end);
          ckpt.mark(scanned_delta);
          flush_checkpoint_if_due(ckpt, progress, req).await?;
          break;
        }
        progress.confirmed_end = ConfirmedEnd::Key(region_done_end.clone());
        ckpt.mark(scanned_delta);
        flush_checkpoint_if_due(ckpt, progress, req).await?;
        sub_cursor = region_done_end;
      }
    } else {
      let mut handle_li = JoinGuard::<(usize, KvResult<SliceReport>)>::new();
      let mut result_li: Vec<(usize, KvResult<SliceReport>)> = Vec::with_capacity(window.len());
      for (idx, (slice_start, slice_end)) in window.iter().enumerate() {
        let task_ctx = slice_ctx.clone();
        let start = slice_start.clone();
        let end = slice_end.clone();
        match try_spawn_local_in(BACKGROUND_GROUP, async move {
          (idx, run_slice(&task_ctx, start, end).await)
        }) {
          Ok(handle) => handle_li.push(handle),
          Err(_) => result_li.push((
            idx,
            run_slice(slice_ctx, slice_start.clone(), slice_end.clone()).await,
          )),
        }
      }
      while let Some(joined) = handle_li.join_next().await {
        match joined {
          Ok(item) => result_li.push(item),
          Err(_) => {
            return Err(KvError::RegionError(
              "gc lock resolution slice task aborted",
            ));
          }
        }
      }
      result_li.sort_unstable_by_key(|(idx, _)| *idx);

      let mut window_peak_byte = 0_usize;
      let mut window_peak_lock = 0_usize;
      for (_, res) in &result_li {
        if let Ok(report) = res {
          window_peak_byte = window_peak_byte.saturating_add(report.metric.peak_batch_byte);
          window_peak_lock = window_peak_lock.saturating_add(report.metric.peak_batch_lock_cnt);
        }
      }
      progress.metric.peak_batch_byte = progress.metric.peak_batch_byte.max(window_peak_byte);
      progress.metric.peak_batch_lock_cnt =
        progress.metric.peak_batch_lock_cnt.max(window_peak_lock);

      for (idx, res) in result_li {
        let report = res?;
        progress.metric.merge_sequential(report.metric);
        let slice_end = &window[idx].1;
        progress.confirmed_end = next_confirmed_end(slice_end, &progress.range_end);
        ckpt.mark(report.metric.scanned_region_cnt.max(1));
      }
      flush_checkpoint_if_due(ckpt, progress, req).await?;
    }
  }
  Ok(())
}

async fn flush_checkpoint_if_due<G: GcLeaseGuard, S: GcLockStore>(
  ckpt: &mut CheckpointState,
  progress: &GcLockProgress,
  req: &GcResolveReq<'_, G, S>,
) -> KvResult<()> {
  if !ckpt.should_flush() {
    return Ok(());
  }
  verify_lease_live(req.guard, req.stamp, req.budget).await?;
  req.store.save_progress(progress).await?;
  ckpt.reset();
  Ok(())
}

async fn init_or_resume_progress<G: GcLeaseGuard, S: GcLockStore>(
  ks: u32,
  max_version: u64,
  req: &GcResolveReq<'_, G, S>,
) -> KvResult<GcLockProgress> {
  if let Some(stored) = req.store.load_progress(ks).await? {
    if stored.lease_epoch > req.stamp.lease_epoch {
      return Err(KvError::RegionError("stale gc lease epoch"));
    }
    if stored.txn_safe_point == req.actual_txn_safe_point
      && stored.range_start == req.range_start
      && stored.range_end == req.range_end
    {
      if stored.confirmed_end == ConfirmedEnd::Complete {
        if let Some(proof) = req.store.load_proof(ks).await?
          && proof.txn_safe_point == req.actual_txn_safe_point
          && proof.range_start == req.range_start
          && proof.range_end == req.range_end
          && proof.is_complete()
        {
          return Ok(GcLockProgress {
            lease_epoch: req.stamp.lease_epoch,
            owner_id: req.stamp.owner_id,
            ..stored
          });
        }
      } else {
        return Ok(GcLockProgress {
          lease_epoch: req.stamp.lease_epoch,
          owner_id: req.stamp.owner_id,
          ..stored
        });
      }
    }
  }
  Ok(GcLockProgress {
    keyspace_id: ks,
    lease_epoch: req.stamp.lease_epoch,
    owner_id: req.stamp.owner_id,
    txn_safe_point: req.actual_txn_safe_point,
    max_version,
    range_start: req.range_start.clone(),
    range_end: req.range_end.clone(),
    confirmed_end: ConfirmedEnd::Empty,
    metric: GcLockMetric::default(),
  })
}

async fn run_slice<B: KvClient>(
  ctx: &SliceCtx<B>,
  slice_start: Vec<u8>,
  slice_end: Vec<u8>,
) -> KvResult<SliceReport> {
  let mut metric = GcLockMetric::default();
  let mut last_region_id = 0_u64;
  let mut sub_cursor = slice_start;
  loop {
    check_cancel_and_budget(ctx.budget, ctx.abort.as_ref())?;
    let resp: ScanLockResp = ctx
      .backend
      .scan_lock(ScanLockReq {
        start: sub_cursor.clone(),
        end: slice_end.clone(),
        max_version: ctx.max_version,
        limit: ctx.cfg.scan_lock_limit,
        max_byte: ctx.cfg.batch_byte_limit,
        budget: ctx.budget,
        now: Instant::now(),
        request_source: Some(INTERNAL_GC_SOURCE),
      })
      .await?;
    if resp.region_id != 0 && resp.region_id != last_region_id {
      last_region_id = resp.region_id;
      metric.scanned_region_cnt = metric.scanned_region_cnt.saturating_add(1);
    } else if resp.region_id == 0 {
      metric.scanned_region_cnt = metric.scanned_region_cnt.saturating_add(1);
    }
    metric.rpc_round_cnt = metric.rpc_round_cnt.saturating_add(1);
    let lock_cnt: usize = resp.lock_li.iter().map(locked_key_entry_cnt).sum();
    metric.peak_batch_byte = metric.peak_batch_byte.max(resp.byte_len);
    metric.peak_batch_lock_cnt = metric.peak_batch_lock_cnt.max(lock_cnt);

    let resolved = resolve_lock_page(ctx, resp.lock_li).await?;
    metric.resolved_lock_cnt = metric.resolved_lock_cnt.saturating_add(resolved);

    if let Some(next) = resp.next_start {
      sub_cursor = next;
      continue;
    }
    if reached_slice_end(&resp.region_end, &slice_end) {
      break;
    }
    sub_cursor = resp.region_end;
  }
  Ok(SliceReport { metric })
}

async fn resolve_lock_page<B: KvClient>(
  ctx: &SliceCtx<B>,
  lock_li: Vec<LockedKey>,
) -> KvResult<usize> {
  let mut filtered = Vec::with_capacity(lock_li.len());
  for lock in lock_li {
    if let Some(kept) = filter_lock_max_version(lock, ctx.max_version) {
      filtered.push(kept);
    }
  }
  if filtered.is_empty() {
    return Ok(0);
  }
  let cache = Rc::new(RefCell::new(ResolvedLockCache::new()));
  let mut resolved_cnt = 0_usize;
  if ctx.cfg.resolve_concurrency <= 1 || filtered.len() <= 1 {
    let resolver = LockResolver::with_caches(
      ctx.backend.clone(),
      Rc::clone(&cache),
      Rc::clone(&ctx.status_cache),
    );
    for lock in &filtered {
      check_cancel_and_budget(ctx.budget, ctx.abort.as_ref())?;
      resolver
        .resolve(lock, ctx.budget, Instant::now(), ctx.abort.as_ref())
        .await?;
      resolved_cnt = resolved_cnt.saturating_add(locked_key_entry_cnt(lock));
    }
    return Ok(resolved_cnt);
  }

  for chunk in filtered.chunks(ctx.cfg.resolve_concurrency) {
    check_cancel_and_budget(ctx.budget, ctx.abort.as_ref())?;
    let mut handle_li = JoinGuard::<KvResult<usize>>::new();
    for lock in chunk {
      let resolver = LockResolver::with_caches(
        ctx.backend.clone(),
        Rc::clone(&cache),
        Rc::clone(&ctx.status_cache),
      );
      let lock_owned = lock.clone();
      let budget = ctx.budget;
      let abort = ctx.abort.clone();
      match try_spawn_local_in(BACKGROUND_GROUP, async move {
        resolver
          .resolve(&lock_owned, budget, Instant::now(), abort.as_ref())
          .await?;
        Ok(locked_key_entry_cnt(&lock_owned))
      }) {
        Ok(handle) => handle_li.push(handle),
        Err(_) => {
          let fallback_resolver = LockResolver::with_caches(
            ctx.backend.clone(),
            Rc::clone(&cache),
            Rc::clone(&ctx.status_cache),
          );
          fallback_resolver
            .resolve(lock, ctx.budget, Instant::now(), ctx.abort.as_ref())
            .await?;
          resolved_cnt = resolved_cnt.saturating_add(locked_key_entry_cnt(lock));
        }
      }
    }
    while let Some(joined) = handle_li.join_next().await {
      match joined {
        Ok(Ok(cnt)) => resolved_cnt = resolved_cnt.saturating_add(cnt),
        Ok(Err(err)) => return Err(err),
        Err(_) => return Err(KvError::RegionError("gc lock resolve task aborted")),
      }
    }
  }
  Ok(resolved_cnt)
}

async fn next_region_window<B: KvClient>(
  backend: &B,
  cursor: &[u8],
  range_end: &[u8],
  max_region: usize,
  budget: TimeoutBudget,
) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
  let codec = backend.keyspace();
  let packed_cursor = codec.pack_key(cursor);
  let packed_end = if range_end.is_empty() {
    codec.end_key().to_vec()
  } else {
    codec.pack_key(range_end)
  };
  backend
    .warm_prefix(&packed_cursor, &packed_end, max_region, budget)
    .await?;
  let route_li = backend.route_prefix(&packed_cursor, &packed_end, max_region);
  let mut coalesced: Vec<Route> = Vec::with_capacity(route_li.len());
  for route in route_li {
    if let Some(prev) = coalesced.last_mut()
      && prev.region_id == route.region_id
      && prev.end == route.start
    {
      prev.end = route.end;
      continue;
    }
    coalesced.push(route);
  }
  let mut slice_li = Vec::with_capacity(coalesced.len().min(max_region));
  let mut expected = packed_cursor;
  for route in coalesced.into_iter().take(max_region) {
    if route.start != expected || route.start >= route.end {
      break;
    }
    let start_logical = codec.strip_key(&route.start)?.to_vec();
    let end_logical = if route.end.as_slice() >= codec.end_key() {
      Vec::new()
    } else {
      codec.strip_key(&route.end)?.to_vec()
    };
    expected = route.end;
    slice_li.push((start_logical, end_logical));
  }
  if slice_li.is_empty() {
    slice_li.push((cursor.to_vec(), range_end.to_vec()));
  }
  Ok(slice_li)
}

fn next_confirmed_end(slice_end: &[u8], range_end: &[u8]) -> ConfirmedEnd {
  if reached_slice_end(slice_end, range_end) {
    ConfirmedEnd::Complete
  } else {
    ConfirmedEnd::Key(slice_end.to_vec())
  }
}

fn reached_range_end(cursor: &[u8], range_end: &[u8]) -> bool {
  !range_end.is_empty() && cursor >= range_end
}

fn reached_slice_end(region_end: &[u8], slice_end: &[u8]) -> bool {
  if region_end.is_empty() {
    true
  } else if slice_end.is_empty() {
    false
  } else {
    region_end >= slice_end
  }
}

fn proof_from_progress(progress: &GcLockProgress) -> GcLockProof {
  GcLockProof {
    keyspace_id: progress.keyspace_id,
    lease_epoch: progress.lease_epoch,
    owner_id: progress.owner_id,
    txn_safe_point: progress.txn_safe_point,
    max_version: progress.max_version,
    range_start: progress.range_start.clone(),
    range_end: progress.range_end.clone(),
    confirmed_end: ConfirmedEnd::Complete,
    metric: progress.metric,
  }
}

async fn verify_lease_live<G: GcLeaseGuard>(
  guard: &G,
  stamp: GcLeaseStamp,
  budget: TimeoutBudget,
) -> KvResult<()> {
  if !guard.verify_lease(stamp, budget).await? {
    return Err(KvError::RegionError("gc lease lost or epoch superseded"));
  }
  Ok(())
}

fn check_cancel_and_budget(budget: TimeoutBudget, abort: Option<&AbortToken>) -> KvResult<()> {
  if abort.is_some_and(AbortToken::is_aborted) {
    return Err(KvError::Base(BaseError::Canceled));
  }
  if let Some(kind) = budget.expired_kind(Instant::now()) {
    return Err(KvError::Timeout(kind));
  }
  Ok(())
}
