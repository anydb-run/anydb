//! Regression coverage for manifest checkpoint reopens and shared compaction SST ID floors.

use core::{cell::Cell, future::Future, time::Duration};
use std::rc::Rc;

use anydb_kv_compact_worker::{LoopCfg, run_worker_loop};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStreamStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use hio::{spawn_local, time::sleep};

use super::*;

type Eng<O> = LsmEngine<O, hio::PlatDriver, PassThroughCache>;

fn boxed(msg: String) -> Box<dyn Error> {
  msg.into()
}

/// Test-only wrapper that tolerates re-opening a shard at its already fenced epoch.
#[derive(Clone)]
struct RelaxedFenceObj(MemObjStore);

impl ObjStore for RelaxedFenceObj {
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

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.0.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.0.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self.0.fence_epoch(scope, epoch).await {
      Err(ObjErr::StaleEpoch { .. }) => Ok(epoch),
      other => other,
    }
  }
}

impl ObjStreamStore for RelaxedFenceObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F: FnMut() -> Fut, Fut: Future<Output = ObjResult<Option<Vec<u8>>>>>(
    &self,
    init: StreamPutInit,
    next_chunk: F,
  ) -> ObjResult<ObjMeta> {
    self.0.put_stream(init, next_chunk).await
  }

  async fn get_stream<F: FnMut(Vec<u8>) -> Fut, Fut: Future<Output = ObjResult<()>>>(
    &self,
    req: StreamGetReq,
    on_chunk: F,
  ) -> ObjResult<u64> {
    self.0.get_stream(req, on_chunk).await
  }
}

/// Test-only wrapper that fails one `head.acmp` commit put and then disarms itself.
#[derive(Clone)]
struct FailOnceCommitHeadObj(MemObjStore, Rc<Cell<bool>>);

impl ObjStore for FailOnceCommitHeadObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.1.get() && key.as_str().ends_with("/head.acmp") {
      self.1.set(false);
      return Err(ObjErr::Backend(Box::from("injected head commit failure")));
    }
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

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.0.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.0.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for FailOnceCommitHeadObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F: FnMut() -> Fut, Fut: Future<Output = ObjResult<Option<Vec<u8>>>>>(
    &self,
    init: StreamPutInit,
    next_chunk: F,
  ) -> ObjResult<ObjMeta> {
    self.0.put_stream(init, next_chunk).await
  }

  async fn get_stream<F: FnMut(Vec<u8>) -> Fut, Fut: Future<Output = ObjResult<()>>>(
    &self,
    req: StreamGetReq,
    on_chunk: F,
  ) -> ObjResult<u64> {
    self.0.get_stream(req, on_chunk).await
  }
}

async fn put_and_flush<O: ObjStore + ObjStreamStore>(
  engine: &Eng<O>,
  key: &[u8],
  value: &[u8],
) -> Result<SstId, Box<dyn Error>> {
  engine.put(key.to_vec(), value.to_vec()).await?;
  let meta = engine.flush().await?.ok_or("expected flushed L0 SST")?;
  Ok(SstId(meta.sst_id))
}

async fn write_three_l0<O: ObjStore + ObjStreamStore>(
  engine: &Eng<O>,
  salt: u8,
) -> Result<(), Box<dyn Error>> {
  for idx in 0..3_u8 {
    engine.put(vec![b'p', idx], vec![b'v', salt, idx]).await?;
    engine
      .flush()
      .await?
      .ok_or("expected flushed L0 SST after each put")?;
  }
  Ok(())
}

async fn verify_three_keys<O: ObjStore>(engine: &Eng<O>, salt: u8) -> Result<(), Box<dyn Error>> {
  for idx in 0..3_u8 {
    let key = [b'p', idx];
    if engine.get(&key).await? != Some(vec![b'v', salt, idx]) {
      return Err(boxed(format!("recovered key p{idx} value mismatch")));
    }
  }
  Ok(())
}

/// Runs the production worker loop until one job reaches `Compacted`, then stops it so the
/// coordinator has not published the worker-allocated output SST ID yet.
async fn run_worker_until_compacted<O: ObjStore + ObjStreamStore + Clone + 'static>(
  obj: O,
  store: &CompactionsStore<O>,
  worker_id: &str,
) -> Result<SstId, Box<dyn Error>> {
  let stop = Shutdown::new();
  let wait = stop.clone();
  let cfg = LoopCfg {
    worker_id: Box::from(worker_id),
    poll_ms: 10,
    heartbeat_ms: 50,
    lease_timeout_ms: 500,
    shutdown_grace_ms: 200,
    max_job_cnt: 1,
    bottommost_level: 1,
    staging_dir: None,
  };
  let handle = spawn_local(async move {
    let _ = run_worker_loop(obj, &cfg, wait.wait()).await;
  });
  let mut compacted = None;
  for _ in 0..2_000 {
    let state = store.load_latest().await?;
    if let Some(job) = state
      .job_li
      .iter()
      .find(|job| job.state == CompactionJobState::Compacted)
    {
      compacted = job.output_sst_li.first().copied();
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
  stop.trigger();
  let _ = handle.await;
  compacted.ok_or_else(|| boxed("worker loop never compacted the scheduled job".into()))
}

/// Schedules one tiered job and lets the production worker allocate an output SST ID above
/// `manifest.next_sst_id` without any coordinator publish, mimicking a pre-commit crash.
async fn schedule_and_worker_compact<O: ObjStore + ObjStreamStore + Clone + 'static>(
  obj: &O,
  shard_id: ShardId,
  engine: &Eng<O>,
  now_ms: u64,
) -> Result<(CompactionsStore<O>, SstId, u64), Box<dyn Error>> {
  let scope = scope_for_shard(shard_id);
  let sched = drive_shard_compaction_once(obj, shard_id, engine, test_policy(), now_ms).await?;
  if !sched.scheduled_job {
    return Err(boxed(format!("expected job submission, got {sched:?}")));
  }
  let manifest_next = engine.manifest_snapshot().next_sst_id;
  let store = CompactionsStore::new(obj.clone(), scope.as_str())
    .with_shard(shard_id)
    .with_epoch(Epoch(1));
  let out_id = run_worker_until_compacted(obj.clone(), &store, "worker-r2l7-05-floor").await?;
  if out_id.0 <= manifest_next {
    return Err(boxed(format!(
      "worker output SST {} must exceed manifest next_sst_id {manifest_next}",
      out_id.0
    )));
  }
  if !sst_exists(obj, &scope, out_id).await? {
    return Err(boxed(format!("worker output SST {out_id:?} missing")));
  }
  Ok((store, out_id, manifest_next))
}

#[test]
fn r2l7_05_checkpoint_reopen_publishes_edit_seq_and_safegc_reclaims_inputs() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    // Inflate the store-wide object generation so the folded manifest checkpoint version ends up
    // far above the logical manifest edit sequence across a reopen.
    let warm = ObjKey::parse("warmup/generation")?;
    for idx in 0..600_u32 {
      obj
        .put(&warm, &idx.to_be_bytes(), PutCond::overwrite())
        .await?;
    }
    let shard_id = ShardId(21);
    let scope = scope_for_shard(shard_id);
    let mut cfg = LsmCfg::new(shard_id.0, Epoch(1));
    cfg.manifest_checkpoint_interval = 4;
    let engine: Eng<MemObjStore> =
      LsmEngine::open_with_cache(cfg, obj.clone(), PassThroughCache).await?;
    let mut pre_ids = Vec::new();
    for round in 0..5_u8 {
      engine.put(b"k1".to_vec(), vec![b'p', round]).await?;
      engine.put(b"k2".to_vec(), vec![b'q', round]).await?;
      engine.put(b"k3".to_vec(), vec![b'r', round]).await?;
      let meta = engine.flush().await?.ok_or("expected pre-restart L0 SST")?;
      pre_ids.push(SstId(meta.sst_id));
    }
    let pre_snap = engine.manifest_snapshot();
    let ckpt_key = ObjKey::parse(&format!("shard/{}/manifest", shard_id.0))?;
    let ckpt_ver = obj.head(&ckpt_key).await?.version;
    assert!(
      ckpt_ver > pre_snap.edit_seq.saturating_add(100),
      "checkpoint version {ckpt_ver} must decouple from edit_seq {}",
      pre_snap.edit_seq
    );
    engine.mark_closed();
    drop(engine);

    let mut cfg2 = LsmCfg::new(shard_id.0, Epoch(2));
    cfg2.manifest_checkpoint_interval = 4;
    let engine2: Eng<MemObjStore> =
      LsmEngine::open_with_cache(cfg2, obj.clone(), PassThroughCache).await?;
    let obj_ver = engine2
      .manifest_obj_ver()
      .ok_or("expected persisted manifest object version")?;
    let reopened = engine2.manifest_snapshot();
    assert!(
      obj_ver > reopened.edit_seq.saturating_add(100),
      "reopened manifest_obj_ver {obj_ver} must stay above edit_seq {}",
      reopened.edit_seq
    );
    let mut post_ids = Vec::new();
    for round in 0..3_u8 {
      engine2.put(b"k1".to_vec(), vec![b'n', round]).await?;
      engine2.put(b"k4".to_vec(), vec![b'x', round]).await?;
      let meta = engine2
        .flush()
        .await?
        .ok_or("expected post-reopen L0 SST")?;
      post_ids.push(SstId(meta.sst_id));
    }

    let policy = test_policy();
    let now_ms = 1_000_000_u64;
    let sched = drive_shard_compaction_once(&obj, shard_id, &engine2, policy, now_ms).await?;
    assert!(
      sched.scheduled_job && sched.committed_jobs == 0,
      "unexpected coordinator report: {sched:?}"
    );
    let store = CompactionsStore::new(obj.clone(), scope.as_str())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));
    let out_id = run_worker_until_compacted(obj.clone(), &store, "worker-r2l7-05-ckpt").await?;
    let commit = drive_shard_compaction_once(&obj, shard_id, &engine2, policy, now_ms + 20).await?;
    assert!(
      commit.committed_jobs == 1 && commit.watermark_advanced,
      "expected publish plus watermark advance: {commit:?}"
    );
    let state = store.load_latest().await?;
    let job = state
      .job_li
      .iter()
      .find(|job| job.state == CompactionJobState::Committed)
      .ok_or("expected one committed compaction job")?;
    let live = engine2.manifest_snapshot();
    let published = job
      .published_manifest_ver
      .ok_or("missing published manifest version")?;
    assert_eq!(
      published, live.edit_seq,
      "published_manifest_ver {published} must equal live edit_seq {}",
      live.edit_seq
    );
    assert!(
      published < obj_ver,
      "published_manifest_ver {published} must stay below checkpoint version {obj_ver}"
    );
    let mut expected_inputs = pre_ids
      .iter()
      .copied()
      .chain(post_ids.iter().copied())
      .collect::<Vec<SstId>>();
    expected_inputs.sort();
    let mut actual_inputs = job.input_sst_li.clone();
    actual_inputs.sort();
    assert_eq!(actual_inputs, expected_inputs);

    let mut tracker = ScopeGcTracker::default();
    let grace_ms = 50;
    let first = sweep_discovered_scopes_round(&obj, now_ms + 30, grace_ms, &mut tracker)
      .await?
      .batch;
    assert_eq!(
      first.deleted_cnt, 0,
      "first SafeGc pass must only record the grace window"
    );
    let second = sweep_discovered_scopes_round(&obj, now_ms + 100, grace_ms, &mut tracker)
      .await?
      .batch;
    assert_eq!(
      second.deleted_cnt,
      job.input_sst_li.len(),
      "expected SafeGc to delete {} retired inputs, deleted {}",
      job.input_sst_li.len(),
      second.deleted_cnt
    );
    for id in &job.input_sst_li {
      assert!(
        !sst_exists(&obj, &scope, *id).await?,
        "retired input SST {id:?} survived SafeGc"
      );
    }
    assert!(
      sst_exists(&obj, &scope, out_id).await?,
      "compacted output SST {out_id:?} was deleted by SafeGc"
    );
    let checks = [
      (&b"k1"[..], vec![b'n', 2_u8]),
      (&b"k2"[..], vec![b'q', 4_u8]),
      (&b"k3"[..], vec![b'r', 4_u8]),
      (&b"k4"[..], vec![b'x', 2_u8]),
    ];
    for (key, want) in checks {
      assert_eq!(
        engine2.get(key).await?,
        Some(want),
        "unexpected compacted value for {key:?}"
      );
    }
    engine2.mark_closed();
    Ok(())
  }))
}

#[test]
fn r2l7_05_same_epoch_restart_skips_unpublished_worker_sst_id() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = RelaxedFenceObj(MemObjStore::new());
    let shard_id = ShardId(22);
    let scope = scope_for_shard(shard_id);
    let engine: Eng<RelaxedFenceObj> = LsmEngine::open_with_cache(
      LsmCfg::new(shard_id.0, Epoch(1)),
      obj.clone(),
      PassThroughCache,
    )
    .await?;
    write_three_l0(&engine, b'a').await?;
    let (_store, out_id, manifest_next) =
      schedule_and_worker_compact(&obj, shard_id, &engine, 4_000_000).await?;
    engine.mark_closed();
    drop(engine);

    let reopened: Eng<RelaxedFenceObj> = LsmEngine::open_with_cache(
      LsmCfg::new(shard_id.0, Epoch(1)),
      obj.clone(),
      PassThroughCache,
    )
    .await?;
    let reopened_next = reopened.manifest_snapshot().next_sst_id;
    assert_eq!(
      reopened_next, manifest_next,
      "same-epoch reopen must keep next_sst_id {manifest_next}, got {reopened_next}"
    );
    let flushed = put_and_flush(&reopened, b"post-restart", b"pv").await?;
    assert!(
      flushed.0 > out_id.0,
      "post-restart flush SST {} must skip unpublished worker output {}",
      flushed.0,
      out_id.0
    );
    assert!(
      sst_exists(&obj, &scope, out_id).await?,
      "unpublished worker output SST {out_id:?} was overwritten"
    );
    let commit =
      drive_shard_compaction_once(&obj, shard_id, &reopened, test_policy(), 4_000_020).await?;
    assert_eq!(
      commit.committed_jobs, 1,
      "expected pending job to publish after recovery: {commit:?}"
    );
    verify_three_keys(&reopened, b'a').await?;
    assert_eq!(
      reopened.get(b"post-restart").await?.as_deref(),
      Some(b"pv".as_slice()),
      "missing post-restart key after commit"
    );
    reopened.mark_closed();
    Ok(())
  }))
}

#[test]
fn r2l7_05_epoch_restart_skips_unpublished_worker_sst_id() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = ShardId(23);
    let scope = scope_for_shard(shard_id);
    let engine: Eng<MemObjStore> = LsmEngine::open_with_cache(
      LsmCfg::new(shard_id.0, Epoch(1)),
      obj.clone(),
      PassThroughCache,
    )
    .await?;
    write_three_l0(&engine, b'b').await?;
    let (_store, out_id, manifest_next) =
      schedule_and_worker_compact(&obj, shard_id, &engine, 4_500_000).await?;
    engine.mark_closed();
    drop(engine);

    let reopened: Eng<MemObjStore> = LsmEngine::open_with_cache(
      LsmCfg::new(shard_id.0, Epoch(2)),
      obj.clone(),
      PassThroughCache,
    )
    .await?;
    let reopened_next = reopened.manifest_snapshot().next_sst_id;
    assert!(
      reopened_next > out_id.0 && reopened_next > manifest_next,
      "epoch reopen must reserve above worker output {} and manifest {manifest_next}, got {reopened_next}",
      out_id.0
    );
    let flushed = put_and_flush(&reopened, b"post-restart", b"pv").await?;
    assert!(
      flushed.0 > out_id.0,
      "post-restart flush SST {} must skip unpublished worker output {}",
      flushed.0,
      out_id.0
    );
    assert!(
      sst_exists(&obj, &scope, out_id).await?,
      "unpublished worker output SST {out_id:?} was overwritten"
    );
    let commit =
      drive_shard_compaction_once(&obj, shard_id, &reopened, test_policy(), 4_500_020).await?;
    assert_eq!(
      commit.committed_jobs, 1,
      "expected pending job to publish after recovery: {commit:?}"
    );
    verify_three_keys(&reopened, b'b').await?;
    assert_eq!(
      reopened.get(b"post-restart").await?.as_deref(),
      Some(b"pv".as_slice()),
      "missing post-restart key after commit"
    );
    reopened.mark_closed();
    Ok(())
  }))
}

#[test]
fn r2l7_05_flush_batch_exhaustion_reserves_above_worker_sst_id() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = ShardId(24);
    let scope = scope_for_shard(shard_id);
    let engine: Eng<MemObjStore> = LsmEngine::open_with_cache(
      LsmCfg::new(shard_id.0, Epoch(1)),
      obj.clone(),
      PassThroughCache,
    )
    .await?;
    write_three_l0(&engine, b'c').await?;
    let (_store, out_id, _manifest_next) =
      schedule_and_worker_compact(&obj, shard_id, &engine, 5_000_000).await?;

    let mut high_water = 0_u64;
    for round in 0..24_u16 {
      let key = format!("bulk-{round:04}");
      let sst = put_and_flush(&engine, key.as_bytes(), b"payload").await?;
      assert_ne!(
        sst, out_id,
        "flush reused unpublished worker output SST {sst:?}"
      );
      high_water = high_water.max(sst.0);
    }
    assert!(
      high_water > out_id.0,
      "exhausted reservation never advanced past worker output {}",
      out_id.0
    );
    assert!(
      sst_exists(&obj, &scope, out_id).await?,
      "unpublished worker output SST {out_id:?} was overwritten"
    );
    let commit =
      drive_shard_compaction_once(&obj, shard_id, &engine, test_policy(), 5_000_020).await?;
    assert_eq!(
      commit.committed_jobs, 1,
      "expected pending job to publish after batch reservations: {commit:?}"
    );
    verify_three_keys(&engine, b'c').await?;
    for round in 0..24_u16 {
      let key = format!("bulk-{round:04}");
      assert_eq!(
        engine.get(key.as_bytes()).await?.as_deref(),
        Some(b"payload".as_slice()),
        "missing bulk key {key} after compaction"
      );
    }
    engine.mark_closed();
    Ok(())
  }))
}

#[test]
fn r2l7_05_empty_done_replay_is_idempotent() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let fail_head_put = Rc::new(Cell::new(false));
    let obj = FailOnceCommitHeadObj(MemObjStore::new(), Rc::clone(&fail_head_put));
    let shard_id = ShardId(25);
    let scope = scope_for_shard(shard_id);
    let engine: Eng<FailOnceCommitHeadObj> = LsmEngine::open_with_cache(
      LsmCfg::new(shard_id.0, Epoch(1)),
      obj.clone(),
      PassThroughCache,
    )
    .await?;

    // Three L0 SSTs whose entries are all tombstoned force an EmptyDone compaction.
    engine.put(b"k1".to_vec(), b"v1".to_vec()).await?;
    engine.flush().await?.ok_or("expected first L0 SST")?;
    engine.delete(b"k1".to_vec()).await?;
    engine.flush().await?.ok_or("expected second L0 SST")?;
    engine.delete(b"k2".to_vec()).await?;
    engine.flush().await?.ok_or("expected third L0 SST")?;

    let policy = test_policy();
    let sched = drive_shard_compaction_once(&obj, shard_id, &engine, policy, 1_000).await?;
    assert!(
      sched.scheduled_job,
      "expected job submission, got {sched:?}"
    );
    let store = CompactionsStore::new(obj.clone(), scope.as_str())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));
    let mut worker = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: Box::from("worker-r2l7-05-empty"),
        bottommost_level: 1,
        next_output_sst_id: 1,
      },
    );
    let WorkerOutcome::Compacted {
      job_id,
      output_sst_id,
      entry_cnt,
    } = worker.run_once(1_010).await?
    else {
      return Err(boxed("expected empty-done compaction".into()));
    };
    assert_eq!(output_sst_id, SstId(0));
    assert_eq!(entry_cnt, 0);
    let compacted = store.load_latest().await?;
    let job = compacted
      .job_li
      .iter()
      .find(|job| job.id == job_id)
      .ok_or("missing compacted job")?;
    assert!(!job.input_sst_li.is_empty());
    assert!(job.output_sst_li.is_empty());

    // Fail the coordinator head commit after the engine manifest already dropped the inputs.
    fail_head_put.set(true);
    let first_commit = drive_shard_compaction_once(&obj, shard_id, &engine, policy, 1_020).await;
    assert!(
      first_commit.is_err(),
      "expected injected head commit failure, got {first_commit:?}"
    );
    assert!(
      engine.manifest_snapshot().sst_li.is_empty(),
      "first commit must already drop input SSTs from the engine manifest"
    );
    let stuck = store.load_latest().await?;
    let stuck_job = stuck
      .job_li
      .iter()
      .find(|job| job.id == job_id)
      .ok_or("missing compacted job after failed commit")?;
    assert_eq!(stuck_job.state, CompactionJobState::Compacted);

    // Replay must detect the already-published manifest and commit without a version conflict.
    let replay = drive_shard_compaction_once(&obj, shard_id, &engine, policy, 1_030).await?;
    assert_eq!(
      replay.committed_jobs, 1,
      "expected idempotent replay to commit one job: {replay:?}"
    );
    assert!(
      engine.manifest_snapshot().sst_li.is_empty(),
      "replay must keep the engine manifest free of input SSTs"
    );
    assert_eq!(
      engine.get(b"k1").await?,
      None,
      "dropped key k1 resurfaced after replay"
    );
    let final_state = store.load_latest().await?;
    let done_job = final_state
      .job_li
      .iter()
      .find(|job| job.id == job_id)
      .ok_or("missing committed job after replay")?;
    assert_eq!(done_job.state, CompactionJobState::Committed);
    assert!(done_job.output_sst_li.is_empty());
    engine.mark_closed();
    Ok(())
  }))
}
