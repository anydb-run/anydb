//! Single-job streaming execution, incremental checkpointing, SST part upload, and CAS helpers.

use core::{cell::Cell, future::Future, time::Duration};

use anydb_kv_compact_spi::{CompactionsStore, JobExtMeta, SubcompactionCheckpoint, map_obj_err};
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactResult, CompactScheduler, CompactionJob, SstId,
};
use anydb_spi_obj::{
  CodecKind, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  PutMatch, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::time::{sleep, try_now_ms, try_wall_clock_ms};

use crate::{
  sst::{MergeStream, PartBuildOpts, PartOutcome, StreamCtx, resolve_input_sst_sizes, sst_obj_key},
  usage_acc::{
    BottommostSpaceAcc, ProdSpaceClassifier, SpaceUsageDelta, bottommost_usage_key,
    encode_bottommost_usage_report, push_or_merge_space_delta,
  },
};

pub(crate) const CAS_RETRY_LIMIT: u32 = 16;
const MAX_OUT_ID_RETRY: usize = 64;
const MARK_COMPACTED_RETRY_LIMIT: u32 = 32;
const RETRY_MAX_ATTEMPTS: u32 = 5;
const RETRY_BASE_MS: u64 = 2;
const RETRY_MAX_MS: u64 = 128;

pub(crate) struct ObjRef<'a, O>(pub(crate) &'a O);

impl<O> Clone for ObjRef<'_, O> {
  #[inline]
  fn clone(&self) -> Self {
    *self
  }
}

impl<O> Copy for ObjRef<'_, O> {}

impl<O: ObjStore> ObjStore for ObjRef<'_, O> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.0.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.0.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.0.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.0.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

#[inline]
fn is_retryable_obj_err(err: &ObjErr) -> bool {
  match err {
    ObjErr::Io(_) => true,
    ObjErr::Backend(msg) => {
      let lower = msg.to_ascii_lowercase();
      [
        "timeout",
        "timed out",
        "stalled",
        "temporar",
        "unavailable",
        "retry",
        "busy",
        "throttle",
        "overload",
        "connection",
        "reset",
        "broken pipe",
        "eof",
        "offline",
        "unreachable",
        "quorum",
      ]
      .iter()
      .any(|m| lower.contains(m))
    }
    _ => false,
  }
}

fn next_jitter_ms(rng: &Cell<u64>, attempt: u32, base_ms: u64, max_ms: u64) -> u64 {
  let exp = 1_u64 << attempt.min(16);
  let cap = base_ms.max(1).saturating_mul(exp).min(max_ms.max(1));
  let min_wait = (cap / 2).max(1);
  let span = cap.saturating_sub(min_wait).saturating_add(1);
  let mut x = rng.get();
  x ^= x << 13;
  x ^= x >> 7;
  x ^= x << 17;
  if x == 0 {
    x = 0x9E37_79B9_7F4A_7C15;
  }
  rng.set(x);
  min_wait.saturating_add(x % span)
}

#[derive(Clone)]
pub(crate) struct WorkerRetryingObj<O> {
  inner: O,
  rng: Cell<u64>,
}

impl<O> WorkerRetryingObj<O> {
  pub(crate) fn new(inner: O) -> Self {
    let seed = try_now_ms().unwrap_or(0x517c_c1b7_2722_0a95) ^ 0x9E37_79B9_7F4A_7C15;
    Self {
      inner,
      rng: Cell::new(if seed == 0 {
        0x9E37_79B9_7F4A_7C15
      } else {
        seed
      }),
    }
  }
}

macro_rules! worker_retry_op {
  ($self:expr, $op:expr) => {{
    let mut attempt = 0_u32;
    loop {
      match $op.await {
        Ok(val) => return Ok(val),
        Err(err) if is_retryable_obj_err(&err) && attempt + 1 < RETRY_MAX_ATTEMPTS => {
          let wait = next_jitter_ms(&$self.rng, attempt, RETRY_BASE_MS, RETRY_MAX_MS);
          sleep(Duration::from_millis(wait)).await;
          attempt = attempt.saturating_add(1);
        }
        Err(err) => return Err(err),
      }
    }
  }};
}

impl<O: ObjStore> ObjStore for WorkerRetryingObj<O> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let mut saw_transient = false;
    let mut attempt = 0_u32;
    loop {
      match self.inner.put(key, data, cond.clone()).await {
        Ok(meta) => return Ok(meta),
        Err(ObjErr::AlreadyExists) if saw_transient && cond.match_cond == PutMatch::IfAbsent => {
          let remote = match self.head(key).await {
            Ok(meta) => meta,
            Err(ObjErr::NotFound) => return Err(ObjErr::AlreadyExists),
            Err(head_err) => return Err(head_err),
          };
          let same_epoch = cond
            .fence
            .as_ref()
            .is_none_or(|fence| remote.epoch == fence.epoch);
          if same_epoch
            && remote.size_byte == data.len() as u64
            && remote.checksum.verify(data).is_ok()
          {
            return Ok(remote);
          }
          if let Some(ref fence) = cond.fence
            && remote.epoch > fence.epoch
          {
            return Err(ObjErr::StaleEpoch {
              expected: remote.epoch,
              actual: fence.epoch,
            });
          }
          return Err(ObjErr::AlreadyExists);
        }
        Err(err) if is_retryable_obj_err(&err) && attempt + 1 < RETRY_MAX_ATTEMPTS => {
          saw_transient = true;
          let wait = next_jitter_ms(&self.rng, attempt, RETRY_BASE_MS, RETRY_MAX_MS);
          sleep(Duration::from_millis(wait)).await;
          attempt = attempt.saturating_add(1);
        }
        Err(err) => return Err(err),
      }
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    worker_retry_op!(self, self.inner.get(key))
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    worker_retry_op!(self, self.inner.range_read(key, range))
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    worker_retry_op!(self, self.inner.head(key))
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    worker_retry_op!(self, self.inner.delete(key))
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    worker_retry_op!(self, self.inner.delete_if_version(key, expected_version))
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    worker_retry_op!(self, self.inner.list_page(req))
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    worker_retry_op!(self, self.inner.fence_epoch(scope, epoch))
  }
}

pub(crate) async fn backoff_cas_sleep(attempt: u32) {
  let seed = try_now_ms().unwrap_or(0x517c_c1b7_2722_0a95) ^ u64::from(attempt).wrapping_add(1);
  let rng = Cell::new(if seed == 0 {
    0x9E37_79B9_7F4A_7C15
  } else {
    seed
  });
  let wait = next_jitter_ms(&rng, attempt, RETRY_BASE_MS, 32);
  sleep(Duration::from_millis(wait)).await;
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

async fn fail_job<O: ObjStore>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  worker_id: &str,
  reason: &str,
  clock_override: Option<u64>,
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
  let retry_obj = WorkerRetryingObj::new(ObjRef(store.inner()));
  if let Some(id) = explicit_id {
    let sid = SstId(id);
    let out_key = sst_obj_key(scope, sid)?;
    retry_obj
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
    match retry_obj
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

  let mvcc_safe_point_ts = if can_drop_tombstones && job.target_level >= opts.bottommost_level {
    match store.load_mvcc_safe_point().await {
      Ok(ts) => ts,
      Err(err) => return Err(abort_with_fail(store, job, worker_id, err, opts).await),
    }
  } else {
    None
  };

  let retry_obj = WorkerRetryingObj::new(ObjRef(store.inner()));
  let input_size_li =
    match resolve_input_sst_sizes(&retry_obj, store.scope(), &job.input_sst_li).await {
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
  let record_usage =
    can_drop_tombstones && job.target_level >= opts.bottommost_level && resume_after.is_none();
  let mut space_deltas: Vec<SpaceUsageDelta> = Vec::new();
  let classifier = ProdSpaceClassifier;
  let mut space_acc = BottommostSpaceAcc::new(&classifier, |delta| {
    push_or_merge_space_delta(&mut space_deltas, delta);
  });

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
      stream
        .next_part_inner(
          store,
          &stream_ctx,
          PartBuildOpts {
            tier_spec: tier_spec.as_ref(),
            tier_cfg: None,
            max_output_bytes,
          },
          record_usage.then_some(&mut observe),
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
  space_acc.finish();
  if record_usage && !space_deltas.is_empty() {
    let usage_key = match bottommost_usage_key(store.scope(), job.id) {
      Ok(k) => k,
      Err(err) => return Err(abort_with_fail(store, job, worker_id, err, opts).await),
    };
    let report = encode_bottommost_usage_report(job.id, &space_deltas);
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
