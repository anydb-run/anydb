#[path = "support/gc_manifest.rs"]
mod gc_manifest;
#[path = "support/sst_decode.rs"]
mod sst_decode;

use std::{
  cell::Cell,
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
};

use anydb_kv_compact_sched::{
  CompactionScheduler, SchedPolicy, SstMeta, SubcompactCfg, TierPolicy,
};
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactionWorker, SafeGc, ScopeGcTracker, WorkerCfg, WorkerOutcome, sst_obj_key,
};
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
use anydb_spi_type::{Epoch, ShardId};
use gc_manifest::put_gc_manifest;
use hio::Runtime;
use sst_decode::decode_sst;

#[derive(Clone, Default)]
struct FailNthSstPutObj {
  inner: MemObjStore,
  sst_put_cnt: Rc<Cell<usize>>,
  fail_on_sst_put: Rc<Cell<Option<usize>>>,
}

impl ObjStore for FailNthSstPutObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/sst/") {
      let next = self.sst_put_cnt.get() + 1;
      self.sst_put_cnt.set(next);
      if self.fail_on_sst_put.get() == Some(next) {
        self.fail_on_sst_put.set(None);
        return Err(ObjErr::Backend(
          "injected mid-subcompaction network drop".into(),
        ));
      }
    }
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

impl ObjStreamStore for FailNthSstPutObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    if init.key.as_str().contains("/sst/") {
      let next = self.sst_put_cnt.get() + 1;
      self.sst_put_cnt.set(next);
      if self.fail_on_sst_put.get() == Some(next) {
        self.fail_on_sst_put.set(None);
        return Err(ObjErr::Backend(
          "injected mid-subcompaction network drop".into(),
        ));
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

#[test]
fn m06_parallel_subcompactions_match_single_worker_and_commit_atomically() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::default();
    let scope = "m06-parallel";
    let mut oracle: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    let mut metas = Vec::new();
    let pad = vec![b'z'; 160];

    // Seed 6 overlapping >64 KiB SSTs spanning keys k:0000..k:0900.
    for way in 1..=6_u64 {
      let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0).unwrap();
      let start = ((way - 1) * 100) as u32;
      let end = start + 400;
      let mut min_k = Vec::new();
      let mut max_k = Vec::new();
      for i in start..end {
        let key = format!("k:{i:04}").into_bytes();
        if min_k.is_empty() {
          min_k = key.clone();
        }
        max_k = key.clone();
        let (kind, val) = if (i + way as u32).is_multiple_of(9) {
          oracle.insert(key.clone(), None);
          (EntryKind::Delete, Vec::new())
        } else {
          let mut v = format!("w{way}-k{i:04}-").into_bytes();
          v.extend_from_slice(&pad);
          oracle.insert(key.clone(), Some(v.clone()));
          (EntryKind::Put, v)
        };
        builder.push(&key, kind, &val).unwrap();
      }
      let built = builder.finish().unwrap();
      let id = SstId(way);
      obj
        .put(
          &sst_obj_key(scope, id).unwrap(),
          &built.bytes,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
      metas.push(SstMeta {
        id,
        level: 0,
        size_byte: built.bytes.len() as u64,
        entry_cnt: built.entry_cnt,
        tombstone_cnt: 0,
        min_key: min_k,
        max_key: max_k,
      });
    }

    // Reference single-worker whole-range output on a separate store/scope.
    let ref_store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 50);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 50,
    };
    let ref_inputs: Vec<SstId> = (1..=6).map(SstId).collect();
    ref_store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: ref_inputs.clone(),
        target_level: 2,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: ref_inputs.into_iter().map(|id| (0, id)).collect(),
        now_ms: 90,
      })
      .await
      .unwrap();
    let mut ref_worker = CompactionWorker::new(
      ref_store,
      WorkerCfg {
        worker_id: "w-ref".into(),
        bottommost_level: 6,
        next_output_sst_id: 50,
      },
    );
    let WorkerOutcome::Compacted {
      output_sst_id: ref_out_id,
      ..
    } = ref_worker.run_once(95).await.unwrap()
    else {
      panic!("expected reference compaction output");
    };
    let ref_rows = decode_sst(
      &obj
        .get(&sst_obj_key(scope, ref_out_id).unwrap())
        .await
        .unwrap()
        .data,
    )
    .unwrap();
    type KvPair = (Vec<u8>, Option<Vec<u8>>);
    let oracle_rows: Vec<KvPair> = oracle.into_iter().collect();
    let ref_pairs: Vec<KvPair> = ref_rows.into_iter().map(|e| (e.key, e.value)).collect();
    assert_eq!(ref_pairs, oracle_rows);

    // Parallel subcompaction execution across 3 distinct workers on clean scope.
    let par_scope = "m06-par-exec";
    for way in 1..=6_u64 {
      let bytes = obj
        .get(&sst_obj_key(scope, SstId(way)).unwrap())
        .await
        .unwrap()
        .data;
      obj
        .put(
          &sst_obj_key(par_scope, SstId(way)).unwrap(),
          &bytes,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
    }
    let store = CompactionsStore::new(obj.clone(), par_scope).with_manifest_fence(1, 50);
    let sched = CompactionScheduler::new(
      store.clone(),
      SchedPolicy::default(),
      FilterKeyDomain::FullKey,
    );
    let (group_id, subjobs) = sched
      .schedule_subcompactions(
        &metas,
        SubcompactCfg {
          target_subjob_cnt: 3,
          min_subcompaction_bytes: 1024,
          max_output_sst_bytes: 24 * 1024,
        },
        Some(&TierPolicy::default()),
        100,
      )
      .await
      .unwrap()
      .unwrap();
    assert_eq!(subjobs.len(), 3);

    // Execute across 3 independent worker instances.
    let mut workers = [
      CompactionWorker::new(
        store.clone(),
        WorkerCfg {
          worker_id: "w-p0".into(),
          bottommost_level: 6,
          next_output_sst_id: 100,
        },
      ),
      CompactionWorker::new(
        store.clone(),
        WorkerCfg {
          worker_id: "w-p1".into(),
          bottommost_level: 6,
          next_output_sst_id: 200,
        },
      ),
      CompactionWorker::new(
        store.clone(),
        WorkerCfg {
          worker_id: "w-p2".into(),
          bottommost_level: 6,
          next_output_sst_id: 300,
        },
      ),
    ];

    for w in &mut workers {
      assert!(matches!(
        w.run_once(110).await.unwrap(),
        WorkerOutcome::Compacted { .. }
      ));
    }

    // Commit group atomically into Manifest ver 2.
    let committed = sched
      .commit_subcompaction_group(
        group_id,
        |anchor, ins, outs, base_ver| async move {
          assert_eq!(
            ins,
            vec![SstId(1), SstId(2), SstId(3), SstId(4), SstId(5), SstId(6)]
          );
          assert!(outs.len() >= 3);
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
      .await
      .unwrap()
      .unwrap();
    assert_eq!(committed.len(), 3);

    // Reconstruct every entry across all committed partial SSTs in partition order and compare byte-for-byte.
    let mut par_pairs = Vec::new();
    let mut prev_max: Option<Vec<u8>> = None;
    for job in &committed {
      for &out_id in &job.output_sst_li {
        let raw = obj
          .get(&sst_obj_key(par_scope, out_id).unwrap())
          .await
          .unwrap();
        let rows = decode_sst(&raw.data).unwrap();
        if let (Some(prev), Some(first)) = (prev_max.as_deref(), rows.first()) {
          assert!(
            first.key.as_slice() > prev,
            "subcompaction partitions/parts must remain strictly non-overlapping and sorted"
          );
        }
        if let Some(last) = rows.last() {
          prev_max = Some(last.key.clone());
        }
        for r in rows {
          par_pairs.push((r.key, r.value));
        }
      }
    }
    assert_eq!(par_pairs, ref_pairs);
  }));
}

#[test]
fn m06_incremental_checkpoint_crash_resume_and_safegc_watermark_reclaim() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let fault_obj = FailNthSstPutObj::default();
    let scope = "m06-resume";

    // Build 1 multi-block input SST (> 120 KiB) so max_output_bytes splits it into >= 3 SST chunks.
    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0).unwrap();
    let mut oracle = Vec::new();
    let pad = vec![b'r'; 220];
    for i in 0..500_u32 {
      let key = format!("res:{i:04}").into_bytes();
      let mut val = format!("v:{i:04}:").into_bytes();
      val.extend_from_slice(&pad);
      oracle.push((key.clone(), Some(val.clone())));
      builder.push(&key, EntryKind::Put, &val).unwrap();
    }
    let built = builder.finish().unwrap();
    fault_obj
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &built.bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    // Also plant an unreferenced orphan SST (id 999) from an older crashed run before checkpoint.
    fault_obj
      .put(
        &sst_obj_key(scope, SstId(999)).unwrap(),
        b"orphan",
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let store = CompactionsStore::new(fault_obj.clone(), scope).with_manifest_fence(1, 10);
    let job = store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: vec![SstId(1)],
        target_level: 2,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 1,
          min_l0_ulid_ms: 10,
        },
        tier_spec: Some(TierPolicy::default().resolve(2)),
        key_range: CompactionRange::full(),
        max_output_bytes: 32 * 1024,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 100,
      })
      .await
      .unwrap();

    // Reset SST PUT counter and fail on PUT #2 after Part #1 succeeds and checkpoints!
    fault_obj.sst_put_cnt.set(0);
    fault_obj.fail_on_sst_put.set(Some(2));

    let mut w1 = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-crash".into(),
        bottommost_level: 6,
        next_output_sst_id: 20,
      },
    );
    let err = w1.run_once(110).await.unwrap_err();
    assert!(matches!(err, CompactErr::Unavailable(_)));

    // Wait! Because execute_one_job failed on network error, fail_job marks Failed in run_once;
    // simulate mid-run crash before mark_failed by re-submitting checkpointed work via reclaim!
    // Even better: test explicit checkpoint + reclaim directly on a crashed running lease!
    let store2 = CompactionsStore::new(fault_obj.clone(), "81").with_manifest_fence(1, 10);
    fault_obj
      .put(
        &sst_obj_key("81", SstId(1)).unwrap(),
        &built.bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    fault_obj
      .put(
        &sst_obj_key("81", SstId(15)).unwrap(),
        b"orphan",
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let live_job = store2
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: vec![SstId(1)],
        target_level: 2,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 1,
          min_l0_ulid_ms: 10,
        },
        tier_spec: Some(TierPolicy::default().resolve(2)),
        key_range: CompactionRange::full(),
        max_output_bytes: 32 * 1024,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 100,
      })
      .await
      .unwrap();

    // Claim and run Part 1 + checkpoint using fault injection, while preserving Submitted/reclaimable state:
    // Verify checkpoint created during w1 crash above actually persisted Part 1 + resume_after_key!
    let failed_ext = store.load_job_ext(job.id).await.unwrap().unwrap();
    let ckpt1 = failed_ext
      .checkpoint
      .expect("Part 1 checkpoint must persist before Part 2 put fails");
    assert_eq!(ckpt1.flushed_output_sst_li, vec![SstId(20)]);
    let resume_key = ckpt1
      .resume_after_key
      .as_deref()
      .expect("checkpoint must record resume_after_key");
    assert!(
      resume_key.starts_with(b"res:")
        && resume_key > b"res:0000".as_slice()
        && resume_key < b"res:0499".as_slice(),
      "expected res:* mid-range resume key, got {:?}",
      resume_key
    );

    // Now simulate process SIGKILL mid-flight on `live_job` by seeding Part 1 output + checkpoint
    // via worker running until network fault on Part 2 WITHOUT calling mark_failed (or via lease reclaim).
    // Note: if worker process dies (`SIGKILL`), `mark_failed` never runs, lease expires -> reclaim_stale_jobs!
    let part1_bytes = fault_obj
      .get(&sst_obj_key(scope, SstId(20)).unwrap())
      .await
      .unwrap()
      .data;
    fault_obj
      .put(
        &sst_obj_key("81", SstId(20)).unwrap(),
        &part1_bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let c_dead = store2.claim_job("w-sigkill", 150).await.unwrap().unwrap();
    assert_eq!(c_dead.id, live_job.id);
    store2
      .checkpoint_subcompaction(
        c_dead.id,
        "w-sigkill",
        c_dead.epoch,
        anydb_spi_compact::CompactProgress {
          job_id: c_dead.id,
          processed_byte: part1_bytes.len() as u64,
          total_byte: built.bytes.len() as u64,
          output_sst_li: vec![SstId(20)],
          updated_ms: 160,
        },
        ckpt1.clone(),
      )
      .await
      .unwrap();

    // Reclaim expired lease (process crashed mid-subcompaction).
    let reclaimed = store2.reclaim_stale_jobs(2000, 500).await.unwrap();
    assert_eq!(reclaimed, vec![c_dead.id]);

    // SafeGc must protect checkpointed SstId(20) and input SstId(1), while sweeping orphan SstId(15).
    put_gc_manifest(&fault_obj, 81, 1, 1000, &[SstId(1)]).await;
    let gc = SafeGc::new(store2.clone());
    let mut tracker = ScopeGcTracker::default();
    let _ = gc
      .sweep_scope_if_manifest(2500, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    let gc_rep = gc
      .sweep_scope_if_manifest(3000, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(gc_rep.deleted_sst_li, vec![SstId(15)]);
    assert_eq!(gc_rep.kept_cnt, 2);

    // Worker 2 resumes from persisted checkpoint cleanly using explicit next SST ID 21.
    let mut w2 = CompactionWorker::new(
      store2.clone(),
      WorkerCfg {
        worker_id: "w-resume".into(),
        bottommost_level: 6,
        next_output_sst_id: 21,
      },
    );
    let WorkerOutcome::Compacted { entry_cnt, .. } = w2.run_once(2100).await.unwrap() else {
      panic!("expected resumed compaction success");
    };
    assert_eq!(entry_cnt, oracle.len());

    let state = store2.load_state().await.unwrap();
    let done_job = state.job_li.iter().find(|j| j.id == c_dead.id).unwrap();
    assert_eq!(done_job.state, CompactionJobState::Compacted);
    assert!(done_job.output_sst_li.len() >= 2);
    assert_eq!(done_job.output_sst_li[0], SstId(20));

    // Reconstruct every resumed SST in output_sst_li: zero duplicates, zero missing keys!
    let mut resumed_rows = Vec::new();
    let mut seen_keys = BTreeSet::new();
    for &out_id in &done_job.output_sst_li {
      let data = fault_obj
        .get(&sst_obj_key("81", out_id).unwrap())
        .await
        .unwrap()
        .data;
      for row in decode_sst(&data).unwrap() {
        assert!(
          seen_keys.insert(row.key.clone()),
          "duplicate key after resume"
        );
        resumed_rows.push((row.key, row.value));
      }
    }
    assert_eq!(resumed_rows, oracle);
  }));
}
