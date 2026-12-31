//! Regression tests for configurable SST staging spill directories and per-core scratch IDs.

use core::{cell::Cell, error::Error, future::Future, pin::Pin};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  thread,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactionWorker, GcLoopCfg, LoopCfg, WorkerCfg, WorkerOutcome, run_worker_and_gc_loop,
  sst_obj_key,
};
use anydb_kv_format::{CodecKind, EntryKind, MIN_BLOCK_SIZE, SstBuilder};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, MAX_INFLIGHT_CHUNKS, ObjStreamStore, PutCond, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{Runtime, spawn_local, time::sleep};
use hio_sync::Notify;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const SCOPE: &str = "shard/gv3-47";
const KEY_CNT: usize = 64;
const VAL_BYTE: usize = 64 * 1024;

fn temp_dir(tag: &str) -> TestResult<PathBuf> {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |dur| dur.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-gv3-47-{tag}-{}-{nanos}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

/// Deterministic incompressible value so the merged output exceeds the in-memory window.
fn noise(len: usize, seed: u64) -> Vec<u8> {
  let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
  let mut out = vec![0_u8; len];
  for byte in out.iter_mut() {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    *byte = (state >> 24) as u8;
  }
  out
}

async fn plan_large_job() -> TestResult<MemObjStore> {
  let obj = MemObjStore::new();
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_level(0)?
    .with_compression(CodecKind::Raw);
  for i in 0..KEY_CNT {
    let key = format!("gv3-47:{i:04}").into_bytes();
    let val = noise(VAL_BYTE, i as u64 + 1);
    builder.push(&key, EntryKind::Put, &val)?;
  }
  let built = builder.finish()?;
  let input_key = sst_obj_key(SCOPE, SstId(1))?;
  let total_len = built.bytes.len();
  let off = Cell::new(0_usize);
  obj
    .put_stream(StreamPutInit::new(input_key, PutCond::if_absent()), || {
      let cur = off.get();
      let chunk = (cur < total_len).then(|| {
        let next_end = cur.saturating_add(DEFAULT_CHUNK_BYTE).min(total_len);
        off.set(next_end);
        built.bytes[cur..next_end].to_vec()
      });
      async move { Ok(chunk) }
    })
    .await?;

  let store = CompactionsStore::new(obj.clone(), SCOPE).with_manifest_fence(1, 100);
  let fence = CompactionManifestFence {
    compactor_epoch: Epoch(1),
    manifest_ver: 1,
    min_l0_ulid_ms: 100,
  };
  let _job = store
    .plan_job_with_meta(PlanJobOpts {
      shard: ShardId::new(47),
      input_sst_li: vec![SstId(1)],
      target_level: 1,
      fence,
      tier_spec: None,
      key_range: CompactionRange::full(),
      max_output_bytes: 0,
      can_drop_tombstones: false,
      input_level_li: vec![(0, SstId(1))],
      now_ms: 100,
    })
    .await?;
  Ok(obj)
}

async fn run_worker_compaction(staging: PathBuf) -> TestResult<Vec<u8>> {
  let obj = plan_large_job().await?;
  let store = CompactionsStore::new(obj.clone(), SCOPE).with_manifest_fence(1, 100);
  let mut worker = CompactionWorker::new(
    store,
    WorkerCfg {
      worker_id: "w-gv3-47-staging".into(),
      bottommost_level: 6,
      next_output_sst_id: 100,
    },
  )
  .with_staging_dir(staging);
  let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(200).await? else {
    return Err("expected compaction output for the planned job".into());
  };
  read_output(&obj, output_sst_id).await
}

async fn read_output(obj: &MemObjStore, output_sst_id: SstId) -> TestResult<Vec<u8>> {
  let out_key = sst_obj_key(SCOPE, output_sst_id)?;
  let mut out_bytes = Vec::new();
  obj
    .get_stream(StreamGetReq::new(out_key), |chunk| {
      out_bytes.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await?;
  Ok(out_bytes)
}

fn loop_cfg(staging_dir: Option<PathBuf>) -> LoopCfg {
  LoopCfg {
    worker_id: Box::from("w-gv3-47-loop"),
    poll_ms: 10,
    heartbeat_ms: 1_000,
    lease_timeout_ms: 5_000,
    shutdown_grace_ms: 500,
    max_job_cnt: 1,
    bottommost_level: 6,
    staging_dir,
  }
}

fn gc_cfg() -> GcLoopCfg {
  GcLoopCfg {
    grace_ms: 60_000,
    sweep_interval_ms: 60_000,
    max_entries: 1_024,
    scope_quota: 256,
  }
}

fn run_in_new_thread<T, F>(tag: &str, body: F) -> TestResult<T>
where
  T: Send + 'static,
  F: FnOnce() -> Pin<Box<dyn Future<Output = TestResult<T>>>> + Send + 'static,
{
  thread::spawn(move || -> Result<T, String> {
    let rt = Runtime::new().map_err(|err| err.to_string())?;
    rt.block_on(body()).map_err(|err| err.to_string())
  })
  .join()
  .map_err(|_| format!("{tag} worker thread panicked"))?
  .map_err(|err| -> Box<dyn Error> { format!("{tag} worker thread failed: {err}").into() })
}

#[test]
fn stage_source_uses_per_core_cell_counter_without_global_staging_state() -> TestResult {
  let source = fs::read_to_string(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/runner_exec/stage.rs"
  ))?;
  let runner_exec = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/runner_exec.rs"))?;
  assert!(
    !source.contains("AtomicU64"),
    "stage.rs must not use AtomicU64"
  );
  assert!(
    !source.contains("temp_dir"),
    "stage.rs must not hardcode temp_dir"
  );
  assert!(
    !source.contains("STAGING_DIR"),
    "stage.rs must not keep a thread-local staging directory"
  );
  assert!(
    !source.contains("configure_staging_dir") && !source.contains("configured_staging_dir"),
    "stage.rs must not expose process-global staging setters"
  );
  assert!(
    source.contains("Cell<u64>"),
    "stage.rs must use a per-core Cell<u64>"
  );
  assert!(
    runner_exec.contains("StagedPart::new(staging_dir)"),
    "runner_exec must pass staging_dir explicitly to StagedPart::new"
  );
  Ok(())
}

#[test]
fn large_part_spills_into_worker_staging_dir_on_new_thread() -> TestResult {
  let dir = temp_dir("configured")?;
  let staging = dir.join("nested/staging");
  let staging_thread = staging.clone();
  let out_bytes = run_in_new_thread("worker", move || {
    Box::pin(async move { run_worker_compaction(staging_thread).await })
  })?;
  let window_byte = MAX_INFLIGHT_CHUNKS * DEFAULT_CHUNK_BYTE;
  assert!(
    out_bytes.len() > window_byte,
    "output SST {} must exceed the {window_byte}-byte head window",
    out_bytes.len()
  );
  assert!(
    staging.is_dir(),
    "configured staging directory must be created for spilled SST bytes"
  );
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn non_directory_staging_target_rejects_large_spill() -> TestResult {
  let dir = temp_dir("not-dir")?;
  let target = dir.join("staging-file");
  fs::write(&target, b"not a directory")?;
  let target_thread = target.clone();
  let rejected = run_in_new_thread("not-dir", move || {
    Box::pin(async move {
      let res = run_worker_compaction(target_thread.clone()).await;
      Ok(res.is_err())
    })
  })?;
  assert!(
    rejected,
    "spilling into a regular file must fail validation"
  );
  assert_eq!(fs::read(&target)?, b"not a directory");
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

async fn run_loop_until_compacted(staging: PathBuf) -> TestResult<()> {
  let obj = plan_large_job().await?;
  let stop = Rc::new(Notify::new());
  let stop_c = Rc::clone(&stop);
  let obj_c = obj.clone();
  let handle = spawn_local(async move {
    run_worker_and_gc_loop(
      obj_c,
      &loop_cfg(Some(staging)),
      gc_cfg(),
      stop_c.notified(),
      |_| {},
    )
    .await
  });
  let store = CompactionsStore::new(obj.clone(), SCOPE);
  let deadline = Instant::now() + Duration::from_secs(10);
  loop {
    let state = store.load_state().await?;
    if state
      .job_li
      .first()
      .is_some_and(|job| job.state == CompactionJobState::Compacted)
    {
      break;
    }
    if Instant::now() >= deadline {
      stop.notify_one();
      let _ = handle.await;
      return Err("timed out waiting for loop compaction with staging dir".into());
    }
    sleep(Duration::from_millis(10)).await;
  }
  stop.notify_one();
  handle.await??;
  Ok(())
}

#[test]
fn loop_worker_spills_into_staging_dir_on_new_thread() -> TestResult {
  let dir = temp_dir("loop")?;
  let staging = dir.join("loop/staging");
  let staging_thread = staging.clone();
  run_in_new_thread("loop", move || {
    Box::pin(async move { run_loop_until_compacted(staging_thread).await })
  })?;
  assert!(
    staging.is_dir(),
    "loop worker must create and spill into the configured staging directory"
  );
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
