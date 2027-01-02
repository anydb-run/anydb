//! Single-job streaming execution, incremental checkpointing, SST part upload, and CAS helpers.

mod stage;

use core::{cell::Cell, future::Future};
use std::collections::BTreeSet;

use anydb_kv_compact_spi::{CompactionsStore, JobExtMeta, SubcompactionCheckpoint, map_obj_err};
pub(crate) use anydb_obj_common::{ObjRef, RetryingObj as WorkerRetryingObj};
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactResult, CompactScheduler, CompactionJob, SstId,
};
use anydb_spi_obj::{
  CodecKind, DEFAULT_CHUNK_BYTE, ListPageReq, ObjErr, ObjStore, ObjStreamStore, PutCond, PutMatch,
  StreamPutInit,
};
use hio_ctrl::cas_backoff_wait;
use hio_exec::{Either, select, try_now_ms, try_wall_clock_ms};
use stage::StagedPart;
pub use stage::StagingDir;

use crate::{
  gc::checked_gc_page,
  sst::{
    MergeStream, PartBuildOpts, PartPrepare, StreamCtx, observe_output_sst_usage,
    resolve_input_sst_sizes, sst_obj_key,
  },
  tier::TierSstReport,
  usage_acc::{
    BottommostSpaceAcc, ProdSpaceClassifier, SpaceUsageDelta, bottommost_usage_key,
    encode_bottommost_usage_report, push_or_merge_space_delta,
  },
};

pub(crate) const CAS_RETRY_LIMIT: u32 = 16;
const MAX_OUT_ID_RETRY: usize = 64;
const MARK_COMPACTED_RETRY_LIMIT: u32 = 32;
const PROBE_PREFIX: &str = "compactions/";
const LIST_PAGE_LIMIT: usize = 256;

async fn backoff_cas_sleep(attempt: u32) {
  let _ = cas_backoff_wait(attempt, None).await;
}

async fn retry_cas_op<F, Fut>(retry_cas: bool, limit: u32, mut op: F) -> CompactResult<()>
where
  F: FnMut() -> Fut,
  Fut: Future<Output = CompactResult<()>>,
{
  let max_attempts = if retry_cas { limit.max(1) } else { 1 };
  for attempt in 0..max_attempts {
    match op().await {
      Ok(()) => return Ok(()),
      Err(CompactErr::CasConflict) if retry_cas && attempt + 1 < max_attempts => {
        backoff_cas_sleep(attempt).await;
      }
      Err(err) => return Err(err),
    }
  }
  Err(CompactErr::CasConflict)
}

/// Explicit wall-clock millisecond override separated from monotonic clocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WallMs(pub(crate) u64);

/// Explicit monotonic millisecond override separated from wall clocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MonoMs(pub(crate) u64);

/// Strongly typed dual-domain clock overrides preventing wall/monotonic mixing.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ClockOverride {
  pub(crate) wall: Option<WallMs>,
  pub(crate) mono: Option<MonoMs>,
}

pub(crate) struct JobExecOpts<'a> {
  pub(crate) bottommost_level: u8,
  pub(crate) heartbeat_ms: u64,
  pub(crate) explicit_out_id: Option<u64>,
  pub(crate) clock_override: ClockOverride,
  pub(crate) released: Option<&'a Cell<bool>>,
  pub(crate) retry_cas: bool,
  pub(crate) ext: Option<JobExtMeta>,
  pub(crate) staging_dir: Option<&'a StagingDir>,
}

#[inline]
pub(crate) fn now_wall_ms() -> CompactResult<u64> {
  try_wall_clock_ms().map_err(|_| CompactErr::Internal("hio runtime wall clock unavailable".into()))
}

#[inline]
pub(crate) fn job_wall_ms(clock_override: ClockOverride) -> CompactResult<u64> {
  match clock_override.wall {
    Some(WallMs(ms)) => Ok(ms),
    None => now_wall_ms(),
  }
}

#[inline]
pub(crate) fn job_mono_ms(clock_override: ClockOverride) -> CompactResult<u64> {
  match clock_override.mono {
    Some(MonoMs(ms)) => Ok(ms),
    None => try_now_ms()
      .map_err(|_| CompactErr::Internal("hio runtime monotonic clock unavailable".into())),
  }
}

#[inline]
fn is_released(released: Option<&Cell<bool>>) -> bool {
  released.is_some_and(Cell::get)
}

async fn next_output_sst_id<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
) -> CompactResult<u64> {
  let mut max_id = 0_u64;
  for id in &job.input_sst_li {
    max_id = max_id.max(id.0);
  }
  for id in &job.output_sst_li {
    max_id = max_id.max(id.0);
  }
  store
    .alloc_job_output_sst_id(job.id, worker_id, job.epoch, max_id.saturating_add(1))
    .await
}

async fn mark_compacted_cas<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  output_sst_li: Vec<SstId>,
  opts: &JobExecOpts<'_>,
) -> CompactResult<()> {
  retry_cas_op(opts.retry_cas, MARK_COMPACTED_RETRY_LIMIT, || {
    let outputs = output_sst_li.clone();
    async move {
      let ts = job_wall_ms(opts.clock_override)?;
      store
        .mark_compacted(job.id, worker_id, job.epoch, outputs, ts)
        .await
        .map(|_| ())
    }
  })
  .await
}

pub(crate) async fn heartbeat_cas<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  progress: CompactProgress,
  retry_cas: bool,
) -> CompactResult<()> {
  retry_cas_op(retry_cas, CAS_RETRY_LIMIT, || {
    let p = progress.clone();
    async move {
      store
        .heartbeat_job(job.id, worker_id, job.epoch, p)
        .await
        .map(|_| ())
    }
  })
  .await
}

async fn checkpoint_cas<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  progress: CompactProgress,
  checkpoint: SubcompactionCheckpoint,
  retry_cas: bool,
) -> CompactResult<()> {
  retry_cas_op(retry_cas, CAS_RETRY_LIMIT, || {
    let p = progress.clone();
    let cp = checkpoint.clone();
    async move {
      store
        .checkpoint_subcompaction(job.id, worker_id, job.epoch, p, cp)
        .await
        .map(|_| ())
    }
  })
  .await
}

async fn save_output_sst_stats_cas<O: ObjStore>(
  store: &CompactionsStore<O>,
  out_id: SstId,
  report: &TierSstReport,
  retry_cas: bool,
) -> CompactResult<()> {
  let entry_cnt = report.entry_cnt as u64;
  let tombstone_cnt = report.tombstone_cnt;
  let mvcc_tombstone_cnt = report.mvcc_tombstone_cnt;
  retry_cas_op(retry_cas, CAS_RETRY_LIMIT, || async move {
    store
      .save_output_sst_stats(out_id, entry_cnt, tombstone_cnt, mvcc_tombstone_cnt)
      .await
  })
  .await
}

async fn fail_job<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  reason: &str,
  clock_override: ClockOverride,
  retry_cas: bool,
) -> CompactResult<()> {
  retry_cas_op(retry_cas, CAS_RETRY_LIMIT, || async move {
    let ts = job_wall_ms(clock_override)?;
    store
      .mark_failed(job.id, worker_id, job.epoch, reason, ts)
      .await
      .map(|_| ())
  })
  .await
}

enum PartUploadOutcome {
  Aborted,
  EmptyDone,
  Uploaded {
    out_id: SstId,
    last_key: Vec<u8>,
    report: TierSstReport,
    encoded_bytes: u64,
    done: bool,
  },
}

struct UploadSstPartReq<'a, 'b, F> {
  ctx: &'a StreamCtx<'b>,
  build_opts: PartBuildOpts<'b>,
  on_live: Option<&'a mut F>,
  explicit_id: Option<u64>,
  staging_dir: Option<&'a StagingDir>,
}

async fn upload_sst_part<O: ObjStore + ObjStreamStore, F: FnMut(&[u8], &[u8])>(
  store: &CompactionsStore<O>,
  stream: &mut MergeStream,
  req: UploadSstPartReq<'_, '_, F>,
) -> CompactResult<PartUploadOutcome> {
  let UploadSstPartReq {
    ctx,
    build_opts,
    mut on_live,
    explicit_id,
    staging_dir,
  } = req;
  let prep = stream
    .prepare_next_part(
      store,
      ctx,
      build_opts,
      on_live.as_deref_mut(),
      DEFAULT_CHUNK_BYTE,
    )
    .await?;
  let mut part = match prep {
    PartPrepare::Aborted => return Ok(PartUploadOutcome::Aborted),
    PartPrepare::EmptyDone => return Ok(PartUploadOutcome::EmptyDone),
    PartPrepare::Ready(state) => state,
  };

  // A remote PUT may hold the same volume lock required by the merge cursors.
  let mut staged = StagedPart::new(staging_dir);
  loop {
    if is_released(ctx.released) {
      return Ok(PartUploadOutcome::Aborted);
    }
    match part
      .next_chunk(stream, store, ctx, build_opts, on_live.as_deref_mut())
      .await
    {
      Ok(Some(chunk)) => staged.push(chunk).await.map_err(map_obj_err)?,
      Ok(None) => break,
      Err(_) if is_released(ctx.released) => return Ok(PartUploadOutcome::Aborted),
      Err(err) => return Err(err),
    }
  }
  let last_key = part
    .last_written_key
    .take()
    .ok_or_else(|| CompactErr::Internal(Box::from("uploaded SST part missing last_written_key")))?;
  let scope = store.scope();
  let fence_scope = store.fence_scope();
  let epoch = store.epoch();
  let retry_obj = WorkerRetryingObj::new(ObjRef(store.inner()));

  let mut candidate_id = match explicit_id {
    Some(id) => id,
    None => next_output_sst_id(store, ctx.job, ctx.worker_id).await?,
  };
  for _ in 0..MAX_OUT_ID_RETRY {
    if is_released(ctx.released) {
      return Ok(PartUploadOutcome::Aborted);
    }
    let chosen_id = SstId(candidate_id);
    let out_key = sst_obj_key(scope, chosen_id)?;
    let init = StreamPutInit::new(
      out_key,
      PutCond::fence(fence_scope, epoch)
        .with_match(PutMatch::IfAbsent)
        .with_codec(CodecKind::Raw),
    );
    let upload = staged.upload(&retry_obj, init, ctx.released);
    let result = if ctx.heartbeat_ms == 0 {
      upload.await
    } else {
      match select(upload, stream.renew_during_upload(store, ctx, chosen_id)).await {
        Either::Left(result) => result,
        Either::Right(err) => return Err(err),
      }
    };
    match result {
      Ok(Some(meta)) => {
        return Ok(PartUploadOutcome::Uploaded {
          out_id: chosen_id,
          last_key,
          report: part.report,
          encoded_bytes: meta.size_byte,
          done: part.done,
        });
      }
      Ok(None) => {
        candidate_id = if explicit_id.is_some() {
          candidate_id.saturating_add(1)
        } else {
          store
            .alloc_job_output_sst_id(
              ctx.job.id,
              ctx.worker_id,
              ctx.job.epoch,
              candidate_id.saturating_add(1),
            )
            .await?
        };
      }
      Err(ObjErr::Cancelled) if is_released(ctx.released) => return Ok(PartUploadOutcome::Aborted),
      Err(err) => return Err(map_obj_err(err)),
    }
  }
  Err(CompactErr::CasConflict)
}

fn is_transient_worker_err(err: &CompactErr) -> bool {
  matches!(
    err,
    CompactErr::CasConflict | CompactErr::Unavailable(_) | CompactErr::StaleEpoch { .. }
  )
}

async fn abort_with_fail<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  err: CompactErr,
  opts: &JobExecOpts<'_>,
) -> CompactErr {
  if !is_released(opts.released)
    && !is_transient_worker_err(&err)
    && let Err(fail_err) = fail_job(
      store,
      job,
      worker_id,
      &err.to_string(),
      opts.clock_override,
      opts.retry_cas,
    )
    .await
  {
    if matches!(fail_err, CompactErr::StaleEpoch { .. }) {
      return fail_err;
    }
    return CompactErr::Internal(
      format!("{err} (additionally failed to mark Failed: {fail_err})").into(),
    );
  }
  err
}

/// Shared single execution path for claimed compaction jobs (used by both
/// [`crate::CompactionWorker`] and [`crate::run_worker_loop`]).
pub(crate) async fn execute_one_job<O: ObjStore + ObjStreamStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  opts: &JobExecOpts<'_>,
) -> CompactResult<Option<(SstId, usize)>> {
  if is_released(opts.released) {
    return Ok(None);
  }
  let ext = opts.ext.as_ref();
  let key_range = ext.map(|e| &e.key_range);
  let tier_spec = ext.and_then(|e| e.tier_spec);
  let hard_max_bytes = store.inner().max_stream_obj_bytes();
  let mut max_output_bytes = ext.map_or(0, |e| e.max_output_bytes);
  if let Some(cap) = hard_max_bytes
    && (max_output_bytes == 0 || max_output_bytes > cap)
  {
    max_output_bytes = cap;
  }
  let can_drop_tombstones = ext.is_some_and(|e| e.can_drop_tombstones);
  let input_level_li = ext.map(|e| e.input_level_li.as_slice()).unwrap_or(&[]);
  let ckpt = ext.and_then(|e| e.checkpoint.clone()).unwrap_or_default();

  let mut flushed_li = ckpt.flushed_output_sst_li;
  let mut total_entries = match usize::try_from(ckpt.processed_entry_cnt) {
    Ok(n) => n,
    Err(_) => {
      return Err(abort_with_fail(store, job, worker_id, CompactErr::CorruptFormat, opts).await);
    }
  };
  let mut flushed_bytes = ckpt.flushed_byte;
  let resume_after = ckpt.resume_after_key.as_deref();

  let mvcc_safe_point_ts = ext.and_then(|meta| meta.mvcc_safe_point(store.epoch()));

  let input_size_li =
    match resolve_input_sst_sizes(store.inner(), store.scope(), &job.input_sst_li).await {
      Ok(sizes) => sizes,
      Err(err) => return Err(abort_with_fail(store, job, worker_id, err, opts).await),
    };

  let Some(mut stream) = ({
    let stream_ctx = StreamCtx {
      job,
      worker_id,
      bottommost_level: opts.bottommost_level,
      can_drop_tombstones,
      mvcc_safe_point_ts,
      input_level_li,
      input_size_li: &input_size_li,
      heartbeat_ms: opts.heartbeat_ms,
      clock_override: opts.clock_override,
      released: opts.released,
      retry_cas: opts.retry_cas,
      heartbeat_outputs: &flushed_li,
    };
    match MergeStream::open(store, &stream_ctx, key_range, resume_after).await {
      Ok(s) => s,
      Err(err) => return Err(abort_with_fail(store, job, worker_id, err, opts).await),
    }
  }) else {
    return Ok(None);
  };

  let mut used_explicit = false;
  let mut last_part_bytes = 0_u64;
  let is_bottommost = can_drop_tombstones && job.target_level >= opts.bottommost_level;
  let inline_usage = is_bottommost && resume_after.is_none();
  let mut space_deltas: Vec<SpaceUsageDelta> = Vec::new();
  let classifier = ProdSpaceClassifier;
  let mut space_acc = BottommostSpaceAcc::new(&classifier, |delta| {
    push_or_merge_space_delta(&mut space_deltas, delta);
  });

  loop {
    if is_released(opts.released) {
      return Ok(None);
    }
    let part_explicit = if !used_explicit && flushed_li.is_empty() {
      used_explicit = true;
      opts.explicit_out_id
    } else {
      None
    };
    let upload_res = {
      let stream_ctx = StreamCtx {
        job,
        worker_id,
        bottommost_level: opts.bottommost_level,
        can_drop_tombstones,
        mvcc_safe_point_ts,
        input_level_li,
        input_size_li: &input_size_li,
        heartbeat_ms: opts.heartbeat_ms,
        clock_override: opts.clock_override,
        released: opts.released,
        retry_cas: opts.retry_cas,
        heartbeat_outputs: &flushed_li,
      };
      let mut observe = |key: &[u8], val: &[u8]| space_acc.observe_live(key, val);
      upload_sst_part(
        store,
        &mut stream,
        UploadSstPartReq {
          ctx: &stream_ctx,
          build_opts: PartBuildOpts {
            tier_spec: tier_spec.as_ref(),
            tier_cfg: None,
            max_output_bytes,
            hard_max_bytes,
          },
          on_live: inline_usage.then_some(&mut observe),
          explicit_id: part_explicit,
          staging_dir: opts.staging_dir,
        },
      )
      .await
    };
    let (out_id, last_key, report, encoded_bytes, done) = match upload_res {
      Ok(PartUploadOutcome::Aborted) => return Ok(None),
      Ok(PartUploadOutcome::EmptyDone) => break,
      Ok(PartUploadOutcome::Uploaded {
        out_id,
        last_key,
        report,
        encoded_bytes,
        done,
      }) => (out_id, last_key, report, encoded_bytes, done),
      Err(err) => return Err(abort_with_fail(store, job, worker_id, err, opts).await),
    };

    if is_released(opts.released) {
      return Ok(None);
    }
    if let Err(err) = save_output_sst_stats_cas(store, out_id, &report, opts.retry_cas).await {
      return Err(abort_with_fail(store, job, worker_id, err, opts).await);
    }

    flushed_li.push(out_id);
    total_entries = total_entries.saturating_add(report.entry_cnt);
    last_part_bytes = encoded_bytes;
    flushed_bytes = flushed_bytes.saturating_add(last_part_bytes);

    if !done || max_output_bytes > 0 {
      let ts = job_wall_ms(opts.clock_override)?;
      if let Err(err) = checkpoint_cas(
        store,
        job,
        worker_id,
        CompactProgress {
          job_id: job.id,
          processed_byte: flushed_bytes,
          total_byte: flushed_bytes,
          output_sst_li: flushed_li.clone(),
          updated_ms: ts,
        },
        SubcompactionCheckpoint {
          resume_after_key: Some(last_key),
          flushed_output_sst_li: flushed_li.clone(),
          processed_entry_cnt: total_entries as u64,
          flushed_byte: flushed_bytes,
        },
        opts.retry_cas,
      )
      .await
      {
        return Err(abort_with_fail(store, job, worker_id, err, opts).await);
      }
    }

    if done {
      break;
    }
  }

  if is_released(opts.released) {
    return Ok(None);
  }
  if is_bottommost && resume_after.is_some() && !flushed_li.is_empty() {
    if let Err(err) = observe_output_sst_usage(store, &flushed_li, |key, val| {
      space_acc.observe_live(key, val);
    })
    .await
    {
      return Err(abort_with_fail(store, job, worker_id, err, opts).await);
    }
  }
  space_acc.finish();
  if is_bottommost && !space_deltas.is_empty() {
    let usage_key = match bottommost_usage_key(store.scope(), job.id) {
      Ok(k) => k,
      Err(err) => return Err(abort_with_fail(store, job, worker_id, err, opts).await),
    };
    let report = match encode_bottommost_usage_report(job.id, &space_deltas) {
      Ok(r) => r,
      Err(err) => return Err(abort_with_fail(store, job, worker_id, err, opts).await),
    };
    let cond = PutCond::fence(store.fence_scope(), store.epoch())
      .with_match(PutMatch::Overwrite)
      .with_codec(CodecKind::Raw);
    if let Err(err) = WorkerRetryingObj::new(ObjRef(store.inner()))
      .put(&usage_key, &report, cond)
      .await
      .map_err(map_obj_err)
    {
      return Err(abort_with_fail(store, job, worker_id, err, opts).await);
    }
  }

  let Some(&final_id) = flushed_li.last() else {
    if let Err(err) = mark_compacted_cas(store, job, worker_id, Vec::new(), opts).await {
      return Err(abort_with_fail(store, job, worker_id, err, opts).await);
    }
    return Ok(Some((SstId(0), 0)));
  };

  if opts.explicit_out_id.is_some() && max_output_bytes == 0 {
    let final_ts = job_wall_ms(opts.clock_override)?;
    heartbeat_cas(
      store,
      job,
      worker_id,
      CompactProgress {
        job_id: job.id,
        processed_byte: last_part_bytes,
        total_byte: last_part_bytes,
        output_sst_li: flushed_li.clone(),
        updated_ms: final_ts,
      },
      opts.retry_cas,
    )
    .await?;
  }

  if let Err(err) = mark_compacted_cas(store, job, worker_id, flushed_li, opts).await {
    return Err(abort_with_fail(store, job, worker_id, err, opts).await);
  }

  Ok(Some((final_id, total_entries)))
}

/// Discovers active compaction scopes from `compactions/<scope>/head.acmp` keys.
pub async fn discover_scope_li<O: ObjStore>(obj: &O) -> CompactResult<Vec<String>> {
  let retry_obj = WorkerRetryingObj::new(ObjRef(obj));
  let mut scope_set = BTreeSet::new();
  let mut req = ListPageReq::prefix(PROBE_PREFIX, LIST_PAGE_LIMIT);
  loop {
    let page = checked_gc_page(&retry_obj, &req).await?;
    for meta in &page.item_li {
      if let Some(rest) = meta.key.as_str().strip_prefix(PROBE_PREFIX)
        && let Some(scope) = rest.strip_suffix("/head.acmp")
        && !scope.is_empty()
      {
        scope_set.insert(scope.to_string());
      }
    }
    match page.next_cursor {
      Some(next) => req.start_after = Some(next),
      None => break,
    }
  }
  Ok(scope_set.into_iter().collect())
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
    let mut store = CompactionsStore::new(WorkerRetryingObj::new(obj.clone()), scope.as_str());
    if let Err(err) = store.sync_epoch().await {
      if first_err.is_none() {
        first_err = Some(err);
      }
      continue;
    }
    for attempt in 0..CAS_RETRY_LIMIT {
      match store.release_worker_jobs(worker_id).await {
        Ok(cnt) => {
          released_cnt = released_cnt.saturating_add(cnt);
          break;
        }
        Err(CompactErr::CasConflict) if attempt + 1 < CAS_RETRY_LIMIT => {
          let _ = cas_backoff_wait(attempt, None).await;
        }
        Err(CompactErr::StaleEpoch { expected, actual })
          if attempt + 1 < CAS_RETRY_LIMIT && expected > actual =>
        {
          if let Err(sync_err) = store.sync_epoch().await {
            if first_err.is_none() {
              first_err = Some(sync_err);
            }
            break;
          }
          if store.epoch() < expected {
            if first_err.is_none() {
              first_err = Some(CompactErr::StaleEpoch {
                expected,
                actual: store.epoch(),
              });
            }
            break;
          }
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
