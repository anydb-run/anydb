//! Regression tests for GV4_25 resurrection and output-part splitting of one MVCC user key.

#[path = "support/sst_decode.rs"]
mod sst_decode;

use std::{cell::Cell, collections::BTreeSet, error::Error, rc::Rc};

use anydb_kv_compact_sched::{CompactionScheduler, SchedPolicy, SstMeta, SubcompactCfg};
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, JobTierSpec, PlanJobOpts};
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome, sst_obj_key};
use anydb_kv_format::{EntryKind, FilterKeyDomain, MIN_BLOCK_SIZE, SstBuilder};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence,
  PublishedManifestProof, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId, TSO_LOGICAL_BIT, tso_to_hlc_u64};
use hio::Runtime;
use sst_decode::decode_sst;

const DOMAIN: FilterKeyDomain = FilterKeyDomain::UserKeyPrefix;
const TRAILER_LEN: usize = 13;

type TestResult = Result<(), Box<dyn Error>>;
type FixtureRow = (Vec<u8>, u64, Vec<u8>);

fn ts_ms(ms: u64) -> u64 {
  ms << TSO_LOGICAL_BIT
}

fn mvcc_key(user: &[u8], ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user.len() + TRAILER_LEN);
  out.extend_from_slice(user);
  let hlc = tso_to_hlc_u64(ts);
  out.extend_from_slice(&(!hlc.physical_ms).to_be_bytes());
  out.extend_from_slice(&(!hlc.logical).to_be_bytes());
  out.push(0x01);
  out
}

type BuiltSst = (Vec<u8>, Vec<u8>, Vec<u8>, u64);

fn build_sst(level: u8, rows: &[FixtureRow]) -> Result<BuiltSst, Box<dyn Error>> {
  let mut encoded: Vec<(Vec<u8>, Vec<u8>)> = rows
    .iter()
    .map(|(user, ts, val)| (mvcc_key(user, *ts), val.clone()))
    .collect();
  encoded.sort_by(|a, b| DOMAIN.cmp_keys(&a.0, &b.0));
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_level(level)?
    .with_key_domain(DOMAIN);
  for (key, val) in &encoded {
    builder.push(key, EntryKind::Put, val)?;
  }
  let built = builder.finish()?;
  Ok((built.bytes, built.min_key, built.max_key, built.entry_cnt))
}

async fn put_input<B: ObjStore>(
  obj: &B,
  scope: &str,
  id: SstId,
  bytes: &[u8],
) -> Result<(), Box<dyn Error>> {
  obj
    .put(&sst_obj_key(scope, id)?, bytes, PutCond::if_absent())
    .await?;
  Ok(())
}

fn user_of_key(key: &[u8]) -> Result<&[u8], &'static str> {
  key
    .len()
    .checked_sub(TRAILER_LEN)
    .map(|split| &key[..split])
    .ok_or("mvcc key shorter than trailer")
}

#[derive(Clone, Default)]
struct FailNthSstStreamObj {
  inner: MemObjStore,
  sst_stream_cnt: Rc<Cell<usize>>,
  fail_on_stream: Rc<Cell<Option<usize>>>,
}

impl ObjStore for FailNthSstStreamObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for FailNthSstStreamObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    if init.key.as_str().contains("/sst/") {
      let next = self.sst_stream_cnt.get() + 1;
      self.sst_stream_cnt.set(next);
      if self.fail_on_stream.get() == Some(next) {
        self.fail_on_stream.set(None);
        return Err(ObjErr::Backend("injected output part failure".into()));
      }
    }
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

fn plan_opts(input_id: SstId, max_output_bytes: u64) -> PlanJobOpts {
  PlanJobOpts {
    shard: ShardId::new(425),
    input_sst_li: vec![input_id],
    target_level: 2,
    fence: CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 100,
      min_l0_ulid_ms: 50,
    },
    tier_spec: Some(JobTierSpec::for_level(2).with_key_domain(DOMAIN)),
    key_range: CompactionRange::full(),
    max_output_bytes,
    can_drop_tombstones: false,
    input_level_li: vec![(1, input_id)],
    now_ms: 100,
  }
}

#[test]
fn gv4_25_subcompaction_no_longer_resurrects_deleted_user_key() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "shard/4251";
    let safe_point = ts_ms(150);
    let old_rows: Vec<FixtureRow> = vec![
      (b"m".to_vec(), ts_ms(100), b"old\x01".to_vec()),
      (b"z".to_vec(), ts_ms(100), b"z-tail\x01".to_vec()),
    ];
    let new_rows: Vec<FixtureRow> = vec![
      (b"a".to_vec(), ts_ms(120), b"a-live\x01".to_vec()),
      (b"m".to_vec(), ts_ms(120), vec![0]),
    ];
    let (old_bytes, old_min, old_max, old_cnt) = build_sst(0, &old_rows)?;
    let (new_bytes, new_min, new_max, new_cnt) = build_sst(0, &new_rows)?;
    put_input(&obj, scope, SstId(1), &old_bytes).await?;
    put_input(&obj, scope, SstId(2), &new_bytes).await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 50);
    let policy = SchedPolicy {
      l0_trigger_cnt: 2,
      level_base_byte: 1_000_000,
      level_ratio: 10,
      tombstone_pct: 100,
      max_level: 2,
    };
    let scheduler =
      CompactionScheduler::new(store.clone(), policy, DOMAIN).with_gc_safe_point(safe_point);
    let snap = vec![
      SstMeta {
        id: SstId(1),
        level: 0,
        size_byte: old_bytes.len() as u64,
        entry_cnt: old_cnt,
        tombstone_cnt: 0,
        min_key: old_min,
        max_key: old_max,
      },
      SstMeta {
        id: SstId(2),
        level: 0,
        size_byte: new_bytes.len() as u64,
        entry_cnt: new_cnt,
        tombstone_cnt: 1,
        min_key: new_min,
        max_key: new_max,
      },
    ];
    let (group_id, jobs) = scheduler
      .schedule_subcompactions(
        &snap,
        SubcompactCfg {
          target_subjob_cnt: 2,
          min_subcompaction_bytes: 1,
          max_output_sst_bytes: 0,
        },
        None,
        100,
      )
      .await?
      .ok_or("expected subcompaction jobs")?;
    assert_eq!(jobs.len(), 2);
    for job in &jobs {
      let ext = store
        .load_job_ext(job.id)
        .await?
        .ok_or("missing job metadata")?;
      assert!(ext.can_drop_tombstones);
      assert_eq!(ext.mvcc_safe_point(store.epoch()), Some(safe_point));
      ext.key_range.validate_subcompaction_boundary(DOMAIN)?;
    }

    let mut runner = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-gv4-25-sub".into(),
        bottommost_level: 1,
        next_output_sst_id: 100,
      },
    );
    for _ in &jobs {
      let WorkerOutcome::Compacted { .. } = runner.run_once(150).await? else {
        return Err("expected compacted subcompaction output".into());
      };
    }

    let committed = scheduler
      .commit_subcompaction_group(
        group_id,
        |anchor, _ins, outs, base_ver| async move {
          Ok(PublishedManifestProof {
            shard: anchor.shard,
            job_id: anchor.id,
            job_epoch: anchor.epoch,
            base_manifest_ver: base_ver,
            published_manifest_ver: base_ver + 1,
            output_sst_li: outs,
          })
        },
        200,
      )
      .await?
      .ok_or("expected committed subcompaction group")?;
    assert_eq!(committed.len(), 2);

    let mut m_entries = Vec::new();
    for job in &committed {
      for &out_id in &job.output_sst_li {
        let raw = obj.get(&sst_obj_key(scope, out_id)?).await?.data;
        for entry in decode_sst(&raw)? {
          if user_of_key(&entry.key)? == b"m" {
            m_entries.push(entry.clone());
          }
          if let Some(val) = &entry.value {
            assert!(
              !val.windows(3).any(|w| w == b"old"),
              "deleted value must never appear in output SSTs"
            );
          }
        }
      }
    }
    assert!(
      m_entries.is_empty(),
      "deleted user key m must have no surviving versions: {m_entries:?}"
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

fn split_fixture_rows() -> Vec<FixtureRow> {
  let mut rows = Vec::with_capacity(55);
  let pad = |idx: u32| {
    let mut val = format!("v{idx:04}").into_bytes();
    val.resize(199, b'p');
    val.push(0x01);
    val
  };
  for idx in 0..50_u32 {
    rows.push((b"a".to_vec(), ts_ms(1_000 - u64::from(idx)), pad(idx)));
  }
  for idx in 0..5_u32 {
    rows.push((b"b".to_vec(), ts_ms(500 - u64::from(idx)), pad(100 + idx)));
  }
  rows
}

async fn run_baseline_split(
  scope: &str,
  input: &[u8],
  max_output_bytes: u64,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  let obj = MemObjStore::new();
  put_input(&obj, scope, SstId(1), input).await?;
  let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 50);
  let job = store
    .plan_job_at_safe_point(plan_opts(SstId(1), max_output_bytes), None)
    .await?;
  let mut worker = CompactionWorker::new(
    store.clone(),
    WorkerCfg {
      worker_id: "w-gv4-25-base".into(),
      bottommost_level: 2,
      next_output_sst_id: 20,
    },
  );
  let WorkerOutcome::Compacted { job_id, .. } = worker.run_once(200).await? else {
    return Err("expected baseline compacted output".into());
  };
  assert_eq!(job_id, job.id);
  let state = store.load_state().await?;
  let done = state
    .job_li
    .iter()
    .find(|j| j.id == job.id)
    .ok_or("missing baseline job")?;
  let mut parts = Vec::with_capacity(done.output_sst_li.len());
  for &out_id in &done.output_sst_li {
    parts.push(obj.get(&sst_obj_key(scope, out_id)?).await?.data);
  }
  Ok(parts)
}

#[test]
fn gv4_25_output_part_split_keeps_user_key_chain_and_resumes_byte_identical() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let scope = "shard/4252";
    let rows = split_fixture_rows();
    let (input, ..) = build_sst(1, &rows)?;
    let max_output_bytes = 2_000;

    let baseline = run_baseline_split("gv4-25-baseline", &input, max_output_bytes).await?;
    let base_users = |raw: &[u8]| -> Result<BTreeSet<Vec<u8>>, Box<dyn Error>> {
      let mut users = BTreeSet::new();
      for entry in decode_sst(raw)? {
        users.insert(user_of_key(&entry.key)?.to_vec());
      }
      Ok(users)
    };

    let fault_obj = FailNthSstStreamObj::default();
    put_input(&fault_obj, scope, SstId(1), &input).await?;
    let store = CompactionsStore::new(fault_obj.clone(), scope).with_manifest_fence(1, 50);
    let job = store
      .plan_job_at_safe_point(plan_opts(SstId(1), max_output_bytes), None)
      .await?;

    fault_obj.fail_on_stream.set(Some(2));
    let mut worker1 = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-gv4-25-crash".into(),
        bottommost_level: 2,
        next_output_sst_id: 20,
      },
    );
    let err = worker1
      .run_once(110)
      .await
      .err()
      .ok_or("expected part 2 failure")?;
    assert!(matches!(err, CompactErr::Unavailable(_)), "part 2: {err}");

    let ext = store
      .load_job_ext(job.id)
      .await?
      .ok_or("missing job metadata")?;
    let ckpt = ext.checkpoint.ok_or("missing part 1 checkpoint")?;
    assert_eq!(ckpt.flushed_output_sst_li, vec![SstId(20)]);
    assert_eq!(store.reclaim_stale_jobs(2_000, 500).await?, vec![job.id]);

    let mut worker2 = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-gv4-25-resume".into(),
        bottommost_level: 2,
        next_output_sst_id: 30,
      },
    );
    let WorkerOutcome::Compacted { job_id, .. } = worker2.run_once(2_100).await? else {
      return Err("expected resumed compacted output".into());
    };
    assert_eq!(job_id, job.id);

    let state = store.load_state().await?;
    let done = state
      .job_li
      .iter()
      .find(|j| j.id == job.id)
      .ok_or("missing resumed job")?;
    assert_eq!(done.state, CompactionJobState::Compacted);
    assert_eq!(done.output_sst_li.len(), 2);

    let mut resumed_parts = Vec::with_capacity(done.output_sst_li.len());
    for &out_id in &done.output_sst_li {
      resumed_parts.push(fault_obj.get(&sst_obj_key(scope, out_id)?).await?.data);
    }

    // Both single-pass and resumed runs split strictly between user keys.
    let expected_users = [
      BTreeSet::from([b"a".to_vec()]),
      BTreeSet::from([b"b".to_vec()]),
    ];
    assert_eq!(baseline.len(), 2);
    assert_eq!(resumed_parts.len(), baseline.len());
    for idx in 0..baseline.len() {
      assert_eq!(base_users(&baseline[idx])?, expected_users[idx]);
      assert_eq!(base_users(&resumed_parts[idx])?, expected_users[idx]);
    }
    let base_a_cnt = decode_sst(&baseline[0])?
      .iter()
      .filter(|entry| user_of_key(&entry.key).ok() == Some(b"a".as_slice()))
      .count();
    assert_eq!(base_a_cnt, 50);
    assert_eq!(
      resumed_parts, baseline,
      "resumed parts must match byte for byte"
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

/// Rows where user key `a` exceeds `max_output_bytes` and holds a sub-safe-point
/// tombstone plus a deeper version that must be folded away.
fn safe_point_split_fixture_rows() -> Vec<FixtureRow> {
  let mut rows = Vec::with_capacity(57);
  let pad = |idx: u32| {
    let mut val = format!("w{idx:04}").into_bytes();
    val.resize(199, b'p');
    val.push(0x01);
    val
  };
  for idx in 0..50_u32 {
    rows.push((b"a".to_vec(), ts_ms(1_000 - u64::from(idx)), pad(idx)));
  }
  rows.push((b"a".to_vec(), ts_ms(120), vec![0]));
  rows.push((b"a".to_vec(), ts_ms(110), pad(200)));
  for idx in 0..5_u32 {
    rows.push((b"b".to_vec(), ts_ms(500 - u64::from(idx)), pad(100 + idx)));
  }
  rows
}

#[test]
fn gv4_25_safepoint_fold_split_resume_matches_single_pass() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let rows = safe_point_split_fixture_rows();
    let (input, ..) = build_sst(1, &rows)?;
    let max_output_bytes = 2_000;
    let safe_point = ts_ms(150);
    let opts = |input_id: SstId| {
      let mut opts = plan_opts(input_id, max_output_bytes);
      opts.can_drop_tombstones = true;
      opts
    };

    let base_obj = MemObjStore::new();
    let base_scope = "gv4-25-sp-baseline";
    put_input(&base_obj, base_scope, SstId(1), &input).await?;
    let base_store = CompactionsStore::new(base_obj.clone(), base_scope).with_manifest_fence(1, 50);
    assert_eq!(
      base_store.publish_mvcc_safe_point(safe_point).await?,
      safe_point
    );
    let base_job = base_store
      .plan_job_at_safe_point(opts(SstId(1)), Some(safe_point))
      .await?;
    let mut base_worker = CompactionWorker::new(
      base_store.clone(),
      WorkerCfg {
        worker_id: "w-gv4-25-sp-base".into(),
        bottommost_level: 2,
        next_output_sst_id: 20,
      },
    );
    let WorkerOutcome::Compacted { job_id, .. } = base_worker.run_once(200).await? else {
      return Err("expected baseline compacted output".into());
    };
    assert_eq!(job_id, base_job.id);
    let base_state = base_store.load_state().await?;
    let base_done = base_state
      .job_li
      .iter()
      .find(|j| j.id == base_job.id)
      .ok_or("missing baseline job")?;
    let mut baseline_parts = Vec::with_capacity(base_done.output_sst_li.len());
    for &out_id in &base_done.output_sst_li {
      baseline_parts.push(base_obj.get(&sst_obj_key(base_scope, out_id)?).await?.data);
    }
    assert_eq!(baseline_parts.len(), 2);
    let base_part0 = decode_sst(&baseline_parts[0])?;
    assert_eq!(base_part0.len(), 50);
    assert!(
      base_part0
        .iter()
        .all(|entry| user_of_key(&entry.key).ok() == Some(b"a".as_slice()))
    );
    let base_part1 = decode_sst(&baseline_parts[1])?;
    assert_eq!(base_part1.len(), 5);
    assert!(
      base_part1
        .iter()
        .all(|entry| user_of_key(&entry.key).ok() == Some(b"b".as_slice()))
    );

    let fault_obj = FailNthSstStreamObj::default();
    let scope = "gv4-25-sp-crash";
    put_input(&fault_obj, scope, SstId(1), &input).await?;
    let store = CompactionsStore::new(fault_obj.clone(), scope).with_manifest_fence(1, 50);
    assert_eq!(store.publish_mvcc_safe_point(safe_point).await?, safe_point);
    let job = store
      .plan_job_at_safe_point(opts(SstId(1)), Some(safe_point))
      .await?;
    fault_obj.fail_on_stream.set(Some(2));
    let mut worker1 = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-gv4-25-sp-crash".into(),
        bottommost_level: 2,
        next_output_sst_id: 20,
      },
    );
    let err = worker1
      .run_once(110)
      .await
      .err()
      .ok_or("expected part 2 failure")?;
    assert!(matches!(err, CompactErr::Unavailable(_)), "part 2: {err}");

    let ext = store
      .load_job_ext(job.id)
      .await?
      .ok_or("missing job metadata")?;
    let ckpt = ext.checkpoint.ok_or("missing part 1 checkpoint")?;
    assert_eq!(ckpt.flushed_output_sst_li, vec![SstId(20)]);
    assert_eq!(ckpt.processed_entry_cnt, 50);
    assert_eq!(ckpt.resume_after_key, Some(mvcc_key(b"a", ts_ms(110))));
    assert_eq!(store.reclaim_stale_jobs(2_000, 500).await?, vec![job.id]);

    let mut worker2 = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-gv4-25-sp-resume".into(),
        bottommost_level: 2,
        next_output_sst_id: 30,
      },
    );
    let WorkerOutcome::Compacted { job_id, .. } = worker2.run_once(2_100).await? else {
      return Err("expected resumed compacted output".into());
    };
    assert_eq!(job_id, job.id);
    let state = store.load_state().await?;
    let done = state
      .job_li
      .iter()
      .find(|j| j.id == job.id)
      .ok_or("missing resumed job")?;
    assert_eq!(done.state, CompactionJobState::Compacted);
    assert_eq!(done.output_sst_li.len(), 2);
    let mut resumed_parts = Vec::with_capacity(done.output_sst_li.len());
    for &out_id in &done.output_sst_li {
      resumed_parts.push(fault_obj.get(&sst_obj_key(scope, out_id)?).await?.data);
    }
    assert_eq!(
      resumed_parts, baseline_parts,
      "resumed parts must match byte for byte under safe-point folding"
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}
