//! Single-job streaming execution, incremental checkpointing, SST part upload, and CAS helpers.

use core::{cell::Cell, time::Duration};

use anydb_kv_compact_spi::{CompactionsStore, JobExtMeta, SubcompactionCheckpoint, map_obj_err};
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactResult, CompactScheduler, CompactionJob, SstId,
};
use anydb_spi_obj::{CodecKind, ObjErr, ObjStore, PutCond, PutMatch};
use hio::time::{sleep, try_now_ms, try_wall_clock_ms};

use crate::sst::{MergeStream, NoSpaceAcc, PartBuildOpts, PartOutcome, StreamCtx, sst_obj_key};

pub(crate) const CAS_RETRY_LIMIT: u32 = 16;
const MAX_OUT_ID_RETRY: usize = 64;
const MARK_COMPACTED_RETRY_LIMIT: u32 = 32;

pub(crate) struct JobExecOpts<'a> {
  pub(crate) bottommost_level: u8,
  pub(crate) heartbeat_ms: u64,
  pub(crate) explicit_out_id: Option<u64>,
  pub(crate) clock_override: Option<u64>,
  pub(crate) released: Option<&'a Cell<bool>>,
  pub(crate) retry_cas: bool,
  pub(crate) ext: Option<JobExtMeta>,
}

#[inline]
pub(crate) fn now_wall_ms() -> CompactResult<u64> {
  try_wall_clock_ms().map_err(|_| CompactErr::Internal("hio runtime wall clock unavailable".into()))
}

#[inline]
pub(crate) fn job_wall_ms(clock_override: Option<u64>) -> CompactResult<u64> {
  match clock_override {
    Some(ms) => Ok(ms),
    None => now_wall_ms(),
  }
}

#[inline]
pub(crate) fn job_mono_ms(clock_override: Option<u64>) -> CompactResult<u64> {
  match clock_override {
    Some(ms) => Ok(ms),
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
  let limit = if opts.retry_cas {
    MARK_COMPACTED_RETRY_LIMIT
  } else {
    1
  };
  for attempt in 0..limit {
    let ts = job_wall_ms(opts.clock_override)?;
    match store
      .mark_compacted(job.id, worker_id, job.epoch, output_sst_li.clone(), ts)
      .await
    {
      Ok(_) => return Ok(()),
      Err(CompactErr::CasConflict) if opts.retry_cas && attempt + 1 < limit => {
        sleep(Duration::from_millis(u64::from((attempt % 4) + 1))).await;
      }
      Err(err) => return Err(err),
    }
  }
  Err(CompactErr::CasConflict)
}

pub(crate) async fn heartbeat_cas<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  progress: CompactProgress,
  retry_cas: bool,
) -> CompactResult<()> {
  let limit = if retry_cas { CAS_RETRY_LIMIT } else { 1 };
  for attempt in 0..limit {
    match store
      .heartbeat_job(job.id, worker_id, job.epoch, progress.clone())
      .await
    {
      Ok(_) => return Ok(()),
      Err(CompactErr::CasConflict) if retry_cas && attempt + 1 < limit => {
        sleep(Duration::from_millis(u64::from((attempt % 4) + 1))).await;
      }
      Err(err) => return Err(err),
    }
  }
  Err(CompactErr::CasConflict)
}

async fn checkpoint_cas<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  progress: CompactProgress,
  checkpoint: SubcompactionCheckpoint,
  retry_cas: bool,
) -> CompactResult<()> {
  let limit = if retry_cas { CAS_RETRY_LIMIT } else { 1 };
  for attempt in 0..limit {
    match store
      .checkpoint_subcompaction(
        job.id,
        worker_id,
        job.epoch,
        progress.clone(),
        checkpoint.clone(),
      )
      .await
    {
      Ok(_) => return Ok(()),
      Err(CompactErr::CasConflict) if retry_cas && attempt + 1 < limit => {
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
  clock_override: Option<u64>,
  retry_cas: bool,
) -> CompactResult<()> {
  let limit = if retry_cas { CAS_RETRY_LIMIT } else { 1 };
  for attempt in 0..limit {
    let ts = job_wall_ms(clock_override)?;
    match store
      .mark_failed(job.id, worker_id, job.epoch, reason, ts)
      .await
    {
      Ok(_) => return Ok(()),
      Err(CompactErr::CasConflict) if retry_cas && attempt + 1 < limit => {
        sleep(Duration::from_millis(u64::from((attempt % 4) + 1))).await;
      }
      Err(err) => return Err(err),
    }
  }
  Err(CompactErr::CasConflict)
}

async fn upload_sst_part<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  payload: &[u8],
  explicit_id: Option<u64>,
  released: Option<&Cell<bool>>,
) -> CompactResult<Option<SstId>> {
  let scope = store.scope();
  let fence_scope = store.fence_scope();
  let epoch = store.epoch();
  if let Some(id) = explicit_id {
    let sid = SstId(id);
    let out_key = sst_obj_key(scope, sid)?;
    store
      .inner()
      .put(
        &out_key,
        payload,
        PutCond::fence(fence_scope, epoch)
          .with_match(PutMatch::IfAbsent)
          .with_codec(CodecKind::Raw),
      )
      .await
      .map_err(map_obj_err)?;
    return Ok(Some(sid));
  }

  if is_released(released) {
    return Ok(None);
  }
  let mut candidate_id = next_output_sst_id(store, job, worker_id).await?;
  for _ in 0..MAX_OUT_ID_RETRY {
    if is_released(released) {
      return Ok(None);
    }
    let chosen_id = SstId(candidate_id);
    let out_key = sst_obj_key(scope, chosen_id)?;
    match store
      .inner()
      .put(
        &out_key,
        payload,
        PutCond::fence(fence_scope, epoch)
          .with_match(PutMatch::IfAbsent)
          .with_codec(CodecKind::Raw),
      )
      .await
    {
      Ok(_) => return Ok(Some(chosen_id)),
      Err(ObjErr::AlreadyExists) => {
        candidate_id = store
          .alloc_job_output_sst_id(job.id, worker_id, job.epoch, candidate_id.saturating_add(1))
          .await?;
      }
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
pub(crate) async fn execute_one_job<O: ObjStore>(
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
  let max_output_bytes = ext.map_or(0, |e| e.max_output_bytes);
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

  let Some(mut stream) = ({
    let stream_ctx = StreamCtx {
      job,
      worker_id,
      bottommost_level: opts.bottommost_level,
      can_drop_tombstones,
      input_level_li,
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

  loop {
    if is_released(opts.released) {
      return Ok(None);
    }
    let part_out = {
      let stream_ctx = StreamCtx {
        job,
        worker_id,
        bottommost_level: opts.bottommost_level,
        can_drop_tombstones,
        input_level_li,
        heartbeat_ms: opts.heartbeat_ms,
        clock_override: opts.clock_override,
        released: opts.released,
        retry_cas: opts.retry_cas,
        heartbeat_outputs: &flushed_li,
      };
      let no_acc: Option<&mut NoSpaceAcc<'_>> = None;
      stream
        .next_part(
          store,
          &stream_ctx,
          PartBuildOpts {
            tier_spec: tier_spec.as_ref(),
            tier_cfg: None,
            max_output_bytes,
          },
          no_acc,
        )
        .await
    };
    let (payload, last_key, report, done) = match part_out {
      Ok(PartOutcome::Aborted) => return Ok(None),
      Ok(PartOutcome::EmptyDone) => break,
      Ok(PartOutcome::Part {
        bytes,
        last_key,
        report,
        done,
      }) => (bytes, last_key, report, done),
      Err(err) => return Err(abort_with_fail(store, job, worker_id, err, opts).await),
    };

    let part_explicit = if !used_explicit && flushed_li.is_empty() {
      used_explicit = true;
      opts.explicit_out_id
    } else {
      None
    };
    let out_id = match upload_sst_part(
      store,
      job,
      worker_id,
      &payload,
      part_explicit,
      opts.released,
    )
    .await
    {
      Ok(Some(id)) => id,
      Ok(None) => return Ok(None),
      Err(err) => return Err(abort_with_fail(store, job, worker_id, err, opts).await),
    };

    flushed_li.push(out_id);
    total_entries = total_entries.saturating_add(report.entry_cnt);
    last_part_bytes = payload.len() as u64;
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
