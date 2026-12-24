use std::{cell::{Cell, RefCell}, rc::Rc, time::Duration};

use anydb_kv_compact_sched::{CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  CompactionWorker, LocalNotify, LoopCfg, SafeGc, SstEntry, WorkerCfg, WorkerOutcome, decode_sst,
  encode_sst, run_worker_loop, sst_obj_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence, GcWatermark,
  PublishedManifestProof, SstId,
};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{spawn_local, time::sleep};

#[test]
fn end_to_end_remote_compaction_reclaim_and_safe_gc() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let obj = MemObjStore::new();
    let scope = "shard-n1";

    // Write two overlapping L0 SSTs: k1 overwritten, k2 deleted via tombstone.
    let sst1 = encode_sst(&[
      SstEntry {
        key: b"k1".to_vec(),
        seq: 1,
        value: Some(b"v1-old".to_vec()),
      },
      SstEntry {
        key: b"k2".to_vec(),
        seq: 2,
        value: Some(b"v2".to_vec()),
      },
    ])
    .unwrap();
    let sst2 = encode_sst(&[
      SstEntry {
        key: b"k1".to_vec(),
        seq: 5,
        value: Some(b"v1-new".to_vec()),
      },
      SstEntry {
        key: b"k2".to_vec(),
        seq: 6,
        value: None,
      },
      SstEntry {
        key: b"k3".to_vec(),
        seq: 7,
        value: Some(b"v3".to_vec()),
      },
    ])
    .unwrap();
    let orphan = encode_sst(&[]).unwrap();

    obj
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &sst1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(2)).unwrap(),
        &sst2,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(99)).unwrap(),
        &orphan,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let coord_store = CompactionsStore::new(obj.clone(), scope);
    let sched = CompactionScheduler::new(
      coord_store.clone(),
      SchedPolicy {
        l0_trigger_cnt: 2,
        max_level: 1,
        ..SchedPolicy::default()
      },
    );
    let snap = LevelSnapshot {
      sst_li: vec![
        SstMeta {
          id: SstId(1),
          level: 0,
          size_byte: sst1.len() as u64,
          entry_cnt: 2,
          tombstone_cnt: 0,
        },
        SstMeta {
          id: SstId(2),
          level: 0,
          size_byte: sst2.len() as u64,
          entry_cnt: 3,
          tombstone_cnt: 1,
        },
      ],
    };

    let job = sched.maybe_schedule(&snap, 1000).await.unwrap().unwrap();

    // Simulate worker-1 claiming the job and crashing before completion.
    let _crashed = coord_store
      .claim_job("worker-1", 1010)
      .await
      .unwrap()
      .unwrap();
    let reclaimed = sched.reclaim_expired(2010, 500).await.unwrap();
    assert_eq!(reclaimed, vec![job.id]);

    // Stateless worker-2 picks up the reclaimed job and finishes compaction.
    let mut worker2 = CompactionWorker::new(
      coord_store.clone(),
      WorkerCfg {
        worker_id: "worker-2".into(),
        bottommost_level: 1,
        next_output_sst_id: 10,
      },
    );
    let outcome = worker2.run_once(2020).await.unwrap();
    let (out_id, entry_cnt) = match outcome {
      WorkerOutcome::Compacted {
        output_sst_id,
        entry_cnt,
        ..
      } => (output_sst_id, entry_cnt),
      WorkerOutcome::Idle => panic!("expected Compacted outcome"),
    };
    assert_eq!(out_id, SstId(10));
    assert_eq!(entry_cnt, 2); // k2 tombstone dropped at bottommost level

    let merged_raw = obj.get(&sst_obj_key(scope, out_id).unwrap()).await.unwrap();
    let merged = decode_sst(&merged_raw.data).unwrap();
    assert_eq!(merged[0].key, b"k1");
    assert_eq!(merged[0].value.as_deref(), Some(b"v1-new".as_slice()));
    assert_eq!(merged[1].key, b"k3");
    assert_eq!(merged[1].value.as_deref(), Some(b"v3".as_slice()));

    // Failed manifest publish leaves job Compacted and prevents SafeGc from deleting its SSTs.
    let failed_publish = sched
      .commit_ready(
        |_, _| async { Err(CompactErr::Unavailable("manifest publish failed".into())) },
        2040,
      )
      .await;
    assert!(matches!(failed_publish, Err(CompactErr::Unavailable(_))));
    let pending_state = coord_store.load_state().await.unwrap();
    assert_eq!(pending_state.job_li[0].state, CompactionJobState::Compacted);

    let gc = SafeGc::new(coord_store.clone());
    let pre_commit_gc = gc
      .sweep_sst(
        &[(SstId(1), 100), (SstId(2), 100), (SstId(10), 100)],
        &[],
        5000,
        1000,
      )
      .await
      .unwrap();
    assert!(pre_commit_gc.deleted_sst_li.is_empty());
    assert_eq!(pre_commit_gc.kept_cnt, 3);

    // Commit result only after manifest publication produces PublishedManifestProof.
    let committed = sched
      .commit_ready(
        |job, base_ver| async move {
          Ok(PublishedManifestProof {
            shard: job.shard,
            job_id: job.id,
            job_epoch: job.epoch,
            base_manifest_ver: base_ver,
            published_manifest_ver: base_ver.saturating_add(1),
            output_sst_li: job.output_sst_li,
          })
        },
        2050,
      )
      .await
      .unwrap();
    assert_eq!(committed.len(), 1);
    assert_eq!(committed[0].published_manifest_ver, Some(1));

    // Idempotent replay with identical proof is accepted.
    let replay_proof = PublishedManifestProof {
      shard: committed[0].shard,
      job_id: committed[0].id,
      job_epoch: committed[0].epoch,
      base_manifest_ver: 0,
      published_manifest_ver: 1,
      output_sst_li: committed[0].output_sst_li.clone(),
    };
    let replayed = sched.commit_job(replay_proof, 2060).await.unwrap();
    assert_eq!(replayed.published_manifest_ver, Some(1));

    coord_store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 1,
      })
      .await
      .unwrap();
    coord_store
      .set_protected_sst_li(vec![SstId(1)])
      .await
      .unwrap();

    // Safe GC keeps protected SST 1 & live SST 10, removes orphan SST 99 past grace window.
    let report = gc
      .sweep_sst(
        &[(SstId(1), 100), (SstId(10), 100), (SstId(99), 100)],
        &[SstId(10)],
        5000,
        1000,
      )
      .await
      .unwrap();
    assert_eq!(report.deleted_sst_li, vec![SstId(99)]);
    assert_eq!(report.kept_cnt, 2);
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(1)).unwrap())
        .await
        .is_ok()
    );
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(99)).unwrap())
        .await
        .is_err()
    );
  });
}

#[test]
fn if19_commit_ready_keeps_each_job_baseline_immutable() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj, "shard-if19-sched").with_manifest_fence(7, 100);
    let sched = CompactionScheduler::new(store.clone(), SchedPolicy::default());
    let fence7 = anydb_spi_compact::CompactionManifestFence {
      compactor_epoch: anydb_spi_type::Epoch(1),
      manifest_ver: 7,
      min_l0_ulid_ms: 100,
    };

    let job_a = store
      .plan_jobs(
        anydb_spi_type::ShardId::new(1),
        vec![SstId(1), SstId(2)],
        1,
        fence7,
        10,
      )
      .await
      .unwrap();
    let job_b = store
      .plan_jobs(
        anydb_spi_type::ShardId::new(1),
        vec![SstId(1), SstId(3)],
        1,
        fence7,
        11,
      )
      .await
      .unwrap();

    let ca = store.claim_job("w1", 20).await.unwrap().unwrap();
    let cb = store.claim_job("w2", 21).await.unwrap().unwrap();
    assert_eq!(ca.id, job_a.id);
    assert_eq!(cb.id, job_b.id);

    store
      .mark_compacted(ca.id, "w1", ca.epoch, vec![SstId(10)], 30)
      .await
      .unwrap();
    store
      .mark_compacted(cb.id, "w2", cb.epoch, vec![SstId(11)], 31)
      .await
      .unwrap();

    let seen_bases = Rc::new(RefCell::new(Vec::new()));
    let seen_ref = Rc::clone(&seen_bases);
    let res = sched
      .commit_ready(
        move |job, base_ver| {
          seen_ref.borrow_mut().push((job.id, base_ver));
          async move {
            Ok(PublishedManifestProof {
              shard: job.shard,
              job_id: job.id,
              job_epoch: job.epoch,
              base_manifest_ver: base_ver,
              published_manifest_ver: base_ver.saturating_add(1),
              output_sst_li: job.output_sst_li,
            })
          }
        },
        40,
      )
      .await
      .unwrap();

    // Job A commits 7->8; stale Job B keeps original baseline 7 immutable and transitions to Failed.
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].id, job_a.id);
    assert_eq!(*seen_bases.borrow(), vec![(job_a.id, 7)]);

    let state = store.load_state().await.unwrap();
    let a = state.job_li.iter().find(|j| j.id == job_a.id).unwrap();
    let b = state.job_li.iter().find(|j| j.id == job_b.id).unwrap();
    assert_eq!(a.state, CompactionJobState::Committed);
    assert_eq!(a.manifest_ver, 7);
    assert_eq!(a.published_manifest_ver, Some(8));
    assert_eq!(b.state, CompactionJobState::Failed);
    assert_eq!(b.manifest_ver, 7);
    assert_eq!(b.published_manifest_ver, None);
  });
}

#[test]
fn if104_stale_compacted_job_does_not_block_newer_baseline_and_leaves_gc_protection() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let obj = MemObjStore::new();
    let scope = "shard-if104-hol";
    let sst_bytes = encode_sst(&[]).unwrap();
    for id in [10_u64, 11, 12] {
      obj
        .put(
          &sst_obj_key(scope, SstId(id)).unwrap(),
          &sst_bytes,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
    }

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(7, 100);
    let sched = CompactionScheduler::new(store.clone(), SchedPolicy::default());
    let fence7 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 7,
      min_l0_ulid_ms: 100,
    };

    let job_a = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence7, 10)
      .await
      .unwrap();
    let job_b = store
      .plan_jobs(ShardId::new(1), vec![SstId(1), SstId(2)], 1, fence7, 11)
      .await
      .unwrap();

    let ca = store.claim_job("w1", 20).await.unwrap().unwrap();
    let cb = store.claim_job("w2", 21).await.unwrap().unwrap();
    store
      .mark_compacted(ca.id, "w1", ca.epoch, vec![SstId(10)], 30)
      .await
      .unwrap();
    store
      .mark_compacted(cb.id, "w2", cb.epoch, vec![SstId(11)], 31)
      .await
      .unwrap();

    // Job A advances manifest 7 -> 8.
    let committed_a = store
      .commit_job(
        PublishedManifestProof {
          shard: ca.shard,
          job_id: ca.id,
          job_epoch: ca.epoch,
          base_manifest_ver: 7,
          published_manifest_ver: 8,
          output_sst_li: vec![SstId(10)],
        },
        35,
      )
      .await
      .unwrap();
    assert_eq!(committed_a.published_manifest_ver, Some(8));

    // Plan and compact Job C at baseline 8 while stale B (baseline 7) sits ahead in job_li.
    let fence8 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 8,
      min_l0_ulid_ms: 100,
    };
    let job_c = store
      .plan_jobs(ShardId::new(1), vec![SstId(3)], 1, fence8, 40)
      .await
      .unwrap();
    let cc = store.claim_job("w3", 41).await.unwrap().unwrap();
    assert_eq!(cc.id, job_c.id);
    store
      .mark_compacted(cc.id, "w3", cc.epoch, vec![SstId(12)], 42)
      .await
      .unwrap();

    let manifest_ver = Rc::new(Cell::new(8_u64));
    let published_jobs = Rc::new(RefCell::new(Vec::new()));

    // Run 2 rounds of commit_ready: B must not block C, and C must succeed exactly once.
    for ts in [50_u64, 60] {
      let mv = Rc::clone(&manifest_ver);
      let pj = Rc::clone(&published_jobs);
      let round_res = sched
        .commit_ready(
          move |job, base_ver| {
            let mv = Rc::clone(&mv);
            let pj = Rc::clone(&pj);
            async move {
              if base_ver != mv.get() {
                return Err(CompactErr::ManifestVersionMismatch {
                  expected: mv.get(),
                  actual: base_ver,
                });
              }
              let next_ver = mv.get().saturating_add(1);
              mv.set(next_ver);
              pj.borrow_mut().push(job.id);
              Ok(PublishedManifestProof {
                shard: job.shard,
                job_id: job.id,
                job_epoch: job.epoch,
                base_manifest_ver: base_ver,
                published_manifest_ver: next_ver,
                output_sst_li: job.output_sst_li,
              })
            }
          },
          ts,
        )
        .await
        .unwrap();
      if ts == 50 {
        assert_eq!(round_res.len(), 1);
        assert_eq!(round_res[0].id, job_c.id);
      } else {
        assert!(round_res.is_empty());
      }
    }

    assert_eq!(*published_jobs.borrow(), vec![job_c.id]);
    assert_eq!(manifest_ver.get(), 9);

    let state = store.load_state().await.unwrap();
    let b = state.job_li.iter().find(|j| j.id == job_b.id).unwrap();
    let c = state.job_li.iter().find(|j| j.id == job_c.id).unwrap();
    assert_eq!(b.state, CompactionJobState::Failed);
    assert_eq!(b.manifest_ver, 7);
    assert_eq!(b.published_manifest_ver, None);
    assert_eq!(c.state, CompactionJobState::Committed);
    assert_eq!(c.published_manifest_ver, Some(9));

    // SafeGc must drop stale abandoned B's output (SstId(11)) while keeping live SstId(12).
    let gc = SafeGc::new(store.clone());
    let sweep = gc
      .sweep_sst(
        &[(SstId(11), 100), (SstId(12), 100)],
        &[SstId(12)],
        5000,
        1000,
      )
      .await
      .unwrap();
    assert_eq!(sweep.deleted_sst_li, vec![SstId(11)]);
    assert_eq!(sweep.kept_cnt, 1);
    assert!(obj.head(&sst_obj_key(scope, SstId(11)).unwrap()).await.is_err());
    assert!(obj.head(&sst_obj_key(scope, SstId(12)).unwrap()).await.is_ok());
    let _ = job_a;
  });
}

#[derive(Clone)]
struct FaultyWritebackObj {
  inner: MemObjStore,
  fail_compactions_put: Rc<Cell<bool>>,
  block_get_key: Rc<RefCell<Option<Box<str>>>>,
  get_gate: Rc<LocalNotify>,
}

impl FaultyWritebackObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail_compactions_put: Rc::new(Cell::new(false)),
      block_get_key: Rc::new(RefCell::new(None)),
      get_gate: Rc::new(LocalNotify::new()),
    }
  }
}

impl ObjStore for FaultyWritebackObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("compactions/") && self.fail_compactions_put.replace(false) {
      return Err(ObjErr::Backend("simulated metadata writeback failure".into()));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let blocked = self
      .block_get_key
      .borrow()
      .as_deref()
      .is_some_and(|target| target == key.as_str());
    if blocked {
      self.get_gate.notified().await;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn if104_publish_success_writeback_failure_protects_output_and_catches_up() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let obj = FaultyWritebackObj::new();
    let scope = "shard-if104-writeback";
    let sst_bytes = encode_sst(&[]).unwrap();
    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(20)).unwrap(),
        &sst_bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(7, 100);
    let sched = CompactionScheduler::new(store.clone(), SchedPolicy::default());
    let fence7 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 7,
      min_l0_ulid_ms: 100,
    };
    let job_p = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence7, 10)
      .await
      .unwrap();
    let cp = store.claim_job("w-p", 20).await.unwrap().unwrap();
    store
      .mark_compacted(cp.id, "w-p", cp.epoch, vec![SstId(20)], 30)
      .await
      .unwrap();

    // Unknown publish error must never be swallowed or abandon the job.
    let err_res = sched
      .commit_ready(
        |_, _| async { Err(CompactErr::Unavailable("transient publish error".into())) },
        35,
      )
      .await;
    assert!(matches!(err_res, Err(CompactErr::Unavailable(_))));
    assert_eq!(
      store.load_state().await.unwrap().job_li[0].state,
      CompactionJobState::Compacted
    );

    // Simulate external manifest 7 -> 8 succeeding while .compactions writeback fails.
    obj.fail_compactions_put.set(true);
    let ext_manifest_ver = Rc::new(Cell::new(7_u64));
    let ext_published_job = Rc::new(Cell::new(None));

    let mv = Rc::clone(&ext_manifest_ver);
    let pj = Rc::clone(&ext_published_job);
    let wb_err = sched
      .commit_ready(
        move |job, base_ver| {
          let mv = Rc::clone(&mv);
          let pj = Rc::clone(&pj);
          async move {
            if pj.get() == Some(job.id) && mv.get() == base_ver.saturating_add(1) {
              return Ok(PublishedManifestProof {
                shard: job.shard,
                job_id: job.id,
                job_epoch: job.epoch,
                base_manifest_ver: base_ver,
                published_manifest_ver: mv.get(),
                output_sst_li: job.output_sst_li,
              });
            }
            assert_eq!(base_ver, mv.get());
            let next_ver = base_ver.saturating_add(1);
            mv.set(next_ver);
            pj.set(Some(job.id));
            Ok(PublishedManifestProof {
              shard: job.shard,
              job_id: job.id,
              job_epoch: job.epoch,
              base_manifest_ver: base_ver,
              published_manifest_ver: next_ver,
              output_sst_li: job.output_sst_li,
            })
          }
        },
        40,
      )
      .await;
    assert!(matches!(wb_err, Err(CompactErr::Unavailable(_))));
    assert_eq!(ext_manifest_ver.get(), 8);

    // SafeGc must still protect the published output while metadata catchup is pending.
    let gc = SafeGc::new(store.clone());
    let sweep = gc
      .sweep_sst(&[(SstId(20), 100)], &[], 5000, 1000)
      .await
      .unwrap();
    assert!(sweep.deleted_sst_li.is_empty());
    assert_eq!(sweep.kept_cnt, 1);
    assert!(obj.head(&sst_obj_key(scope, SstId(20)).unwrap()).await.is_ok());

    // Round 2 catches up metadata idempotently without re-advancing manifest.
    let mv = Rc::clone(&ext_manifest_ver);
    let pj = Rc::clone(&ext_published_job);
    let catchup = sched
      .commit_ready(
        move |job, base_ver| {
          let mv = Rc::clone(&mv);
          let pj = Rc::clone(&pj);
          async move {
            assert_eq!(pj.get(), Some(job.id));
            assert_eq!(mv.get(), base_ver.saturating_add(1));
            Ok(PublishedManifestProof {
              shard: job.shard,
              job_id: job.id,
              job_epoch: job.epoch,
              base_manifest_ver: base_ver,
              published_manifest_ver: mv.get(),
              output_sst_li: job.output_sst_li,
            })
          }
        },
        50,
      )
      .await
      .unwrap();
    assert_eq!(catchup.len(), 1);
    assert_eq!(catchup[0].id, job_p.id);
    assert_eq!(catchup[0].state, CompactionJobState::Committed);
    assert_eq!(catchup[0].published_manifest_ver, Some(8));
    assert_eq!(ext_manifest_ver.get(), 8);
  });
}

#[test]
fn if132_shared_runner_multi_scope_distinct_worker_id_and_dynamic_sst() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let obj = MemObjStore::new();
    for (scope, shard_num, existing_max) in [("shard:1", 1_u64, 10_u64), ("shard:2", 2_u64, 20_u64)] {
      let sst1 = encode_sst(&[SstEntry {
        key: b"k1".to_vec(),
        seq: 1,
        value: Some(b"old".to_vec()),
      }])
      .unwrap();
      let sst2 = encode_sst(&[SstEntry {
        key: b"k1".to_vec(),
        seq: 2,
        value: Some(b"new".to_vec()),
      }])
      .unwrap();
      obj
        .put(
          &sst_obj_key(scope, SstId(1)).unwrap(),
          &sst1,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
      obj
        .put(
          &sst_obj_key(scope, SstId(existing_max)).unwrap(),
          &sst2,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
      let store = CompactionsStore::new(obj.clone(), scope);
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 1,
        min_l0_ulid_ms: 100,
      };
      store
        .plan_jobs(
          ShardId::new(shard_num),
          vec![SstId(1), SstId(existing_max)],
          6,
          fence,
          100,
        )
        .await
        .unwrap();
    }

    let stop1 = Rc::new(LocalNotify::new());
    let stop2 = Rc::new(LocalNotify::new());
    let stop1_c = Rc::clone(&stop1);
    let stop2_c = Rc::clone(&stop2);
    let obj1 = obj.clone();
    let obj2 = obj.clone();

    let h1 = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("node-alpha"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 2_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 2,
        bottommost_level: 6,
      };
      run_worker_loop(obj1, &cfg, stop1_c.notified()).await
    });
    let h2 = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("node-beta"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 2_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 2,
        bottommost_level: 6,
      };
      run_worker_loop(obj2, &cfg, stop2_c.notified()).await
    });

    let s1 = CompactionsStore::new(obj.clone(), "shard:1");
    let s2 = CompactionsStore::new(obj.clone(), "shard:2");
    for _ in 0..200 {
      let st1 = s1.load_state().await.unwrap();
      let st2 = s2.load_state().await.unwrap();
      if st1.job_li[0].state == CompactionJobState::Compacted
        && st2.job_li[0].state == CompactionJobState::Compacted
      {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    stop1.notify_one();
    stop2.notify_one();
    h1.await.unwrap().unwrap();
    h2.await.unwrap().unwrap();

    let st1 = s1.load_state().await.unwrap();
    let st2 = s2.load_state().await.unwrap();
    assert_eq!(st1.job_li[0].state, CompactionJobState::Compacted);
    assert_eq!(st2.job_li[0].state, CompactionJobState::Compacted);
    assert_eq!(st1.job_li[0].output_sst_li, vec![SstId(11)]);
    assert_eq!(st2.job_li[0].output_sst_li, vec![SstId(21)]);
    for job in [&st1.job_li[0], &st2.job_li[0]] {
      assert!(matches!(
        job.worker_id.as_deref(),
        Some("node-alpha") | Some("node-beta")
      ));
    }
  });
}

#[test]
fn if132_shared_runner_graceful_drain_releases_running_jobs_to_submitted() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let obj = FaultyWritebackObj::new();
    let scope = "shard:3";
    let sst1 = encode_sst(&[SstEntry {
      key: b"k".to_vec(),
      seq: 1,
      value: Some(b"v1".to_vec()),
    }])
    .unwrap();
    let key1 = sst_obj_key(scope, SstId(1)).unwrap();
    obj.inner.put(&key1, &sst1, PutCond::if_absent()).await.unwrap();
    *obj.block_get_key.borrow_mut() = Some(Box::from(key1.as_str()));

    let store = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    store
      .plan_jobs(ShardId::new(3), vec![SstId(1)], 6, fence, 100)
      .await
      .unwrap();

    let stop1 = Rc::new(LocalNotify::new());
    let stop1_c = Rc::clone(&stop1);
    let obj1 = obj.clone();
    let h1 = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("drain-node-1"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 5_000,
        shutdown_grace_ms: 20,
        max_job_cnt: 1,
        bottommost_level: 6,
      };
      run_worker_loop(obj1, &cfg, stop1_c.notified()).await
    });

    for _ in 0..200 {
      let st = store.load_state().await.unwrap();
      if st.job_li[0].state == CompactionJobState::Running {
        break;
      }
      sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(
      store.load_state().await.unwrap().job_li[0].worker_id.as_deref(),
      Some("drain-node-1")
    );

    // Trigger stop while job is stalled; drain must return job to Submitted rather than Failed.
    stop1.notify_one();
    h1.await.unwrap().unwrap();

    let after_drain = store.load_state().await.unwrap();
    assert_eq!(after_drain.job_li[0].state, CompactionJobState::Submitted);
    assert_eq!(after_drain.job_li[0].worker_id, None);
    assert_eq!(after_drain.job_li[0].err_msg, None);

    // Unblock I/O and start a restarted worker; job must be reclaimed and completed cleanly.
    *obj.block_get_key.borrow_mut() = None;
    obj.get_gate.notify_one();

    let stop2 = Rc::new(LocalNotify::new());
    let stop2_c = Rc::clone(&stop2);
    let obj2 = obj.clone();
    let h2 = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("drain-node-2"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 5_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
      };
      run_worker_loop(obj2, &cfg, stop2_c.notified()).await
    });

    for _ in 0..200 {
      let st = store.load_state().await.unwrap();
      if st.job_li[0].state == CompactionJobState::Compacted {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    stop2.notify_one();
    h2.await.unwrap().unwrap();

    let final_st = store.load_state().await.unwrap();
    assert_eq!(final_st.job_li[0].state, CompactionJobState::Compacted);
    assert_eq!(
      final_st.job_li[0].worker_id.as_deref(),
      Some("drain-node-2")
    );
    assert_eq!(final_st.job_li[0].output_sst_li, vec![SstId(2)]);
  });
}
