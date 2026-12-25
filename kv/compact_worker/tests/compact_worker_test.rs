use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

#[path = "support/sst_decode.rs"]
mod sst_decode;
#[path = "support/sst_encode.rs"]
mod sst_encode;

use anydb_kv_compact_sched::{CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  CompactionWorker, LiveSstSnapshot, SafeGc, WorkerCfg, WorkerOutcome, sst_obj_key,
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
use sst_decode::decode_sst;
use sst_encode::{SstEntry, encode_sst};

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
    let orphan = encode_sst(&[SstEntry {
      key: b"orphan".to_vec(),
      seq: 1,
      value: Some(b"x".to_vec()),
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
          min_key: b"k1".to_vec(),
          max_key: b"k2".to_vec(),
        },
        SstMeta {
          id: SstId(2),
          level: 0,
          size_byte: sst2.len() as u64,
          entry_cnt: 3,
          tombstone_cnt: 1,
          min_key: b"k1".to_vec(),
          max_key: b"k3".to_vec(),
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
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: Vec::new(),
            manifest_ver: 0,
            next_sst_id: 100,
          })
        },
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
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: vec![SstId(10)],
            manifest_ver: 1,
            next_sst_id: 100,
          })
        },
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

    // Job A commits 7->8; Job B is verified with its immutable baseline 7, rejected by commit_job,
    // and transitions to Failed.
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].id, job_a.id);
    assert_eq!(*seen_bases.borrow(), vec![(job_a.id, 7), (job_b.id, 7)]);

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
    let sst_bytes = encode_sst(&[SstEntry {
      key: b"k".to_vec(),
      seq: 1,
      value: Some(b"v".to_vec()),
    }])
    .unwrap();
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
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: vec![SstId(12)],
            manifest_ver: 9,
            next_sst_id: 13,
          })
        },
        5000,
        1000,
      )
      .await
      .unwrap();
    assert_eq!(sweep.deleted_sst_li, vec![SstId(11)]);
    assert_eq!(sweep.kept_cnt, 1);
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(11)).unwrap())
        .await
        .is_err()
    );
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(12)).unwrap())
        .await
        .is_ok()
    );
    let _ = job_a;
  });
}

#[derive(Clone)]
struct FaultyWritebackObj {
  inner: MemObjStore,
  fail_compactions_put: Rc<Cell<bool>>,
}

impl FaultyWritebackObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail_compactions_put: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for FaultyWritebackObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("compactions/") && self.fail_compactions_put.replace(false) {
      return Err(ObjErr::Backend(
        "simulated metadata writeback failure".into(),
      ));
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
    let sst_bytes = encode_sst(&[SstEntry {
      key: b"k".to_vec(),
      seq: 1,
      value: Some(b"v".to_vec()),
    }])
    .unwrap();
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
    let gc = SafeGc::new(store.clone());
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

    // Before scheduling commit_ready: SafeGc must protect Compacted output past grace window.
    let pre_sched_gc = gc
      .sweep_sst(
        &[(SstId(20), 100)],
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: Vec::new(),
            manifest_ver: 7,
            next_sst_id: 21,
          })
        },
        5000,
        1000,
      )
      .await
      .unwrap();
    assert!(pre_sched_gc.deleted_sst_li.is_empty());
    assert_eq!(pre_sched_gc.kept_cnt, 1);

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

    let after_unknown_err_gc = gc
      .sweep_sst(
        &[(SstId(20), 100)],
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: Vec::new(),
            manifest_ver: 7,
            next_sst_id: 21,
          })
        },
        5000,
        1000,
      )
      .await
      .unwrap();
    assert!(after_unknown_err_gc.deleted_sst_li.is_empty());
    assert_eq!(after_unknown_err_gc.kept_cnt, 1);

    // Simulate external manifest 7 -> 8 succeeding while .compactions writeback fails.
    obj.fail_compactions_put.set(true);
    let ext_manifest_ver = Rc::new(Cell::new(7_u64));
    let ext_published_job = Rc::new(Cell::new(None));
    let publish_call_cnt = Rc::new(Cell::new(0_usize));

    let mv = Rc::clone(&ext_manifest_ver);
    let pj = Rc::clone(&ext_published_job);
    let pc = Rc::clone(&publish_call_cnt);
    let wb_err = sched
      .commit_ready(
        move |job, base_ver| {
          let mv = Rc::clone(&mv);
          let pj = Rc::clone(&pj);
          let pc = Rc::clone(&pc);
          async move {
            pc.set(pc.get() + 1);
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
    assert_eq!(publish_call_cnt.get(), 1);

    // Insert a newer plan_jobs(8) while job_p is still Compacted with baseline 7.
    let fence8 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 8,
      min_l0_ulid_ms: 100,
    };
    let job_q = store
      .plan_jobs(ShardId::new(1), vec![SstId(2)], 1, fence8, 45)
      .await
      .unwrap();
    assert_eq!(job_q.manifest_ver, 8);

    // SafeGc must still protect job_p's published output even after plan_jobs(8) advanced fence.
    let pre_catchup_gc = gc
      .sweep_sst(
        &[(SstId(20), 100)],
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: Vec::new(),
            manifest_ver: 7,
            next_sst_id: 21,
          })
        },
        5000,
        1000,
      )
      .await
      .unwrap();
    assert!(pre_catchup_gc.deleted_sst_li.is_empty());
    assert_eq!(pre_catchup_gc.kept_cnt, 1);
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(20)).unwrap())
        .await
        .is_ok()
    );

    // Round 2 catches up metadata idempotently without re-advancing manifest or discarding job_p.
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
    assert_eq!(catchup[0].manifest_ver, 7);
    assert_eq!(catchup[0].published_manifest_ver, Some(8));
    assert_eq!(ext_manifest_ver.get(), 8);

    let after_catchup_state = store.load_state().await.unwrap();
    assert_eq!(after_catchup_state.manifest_fence.manifest_ver, 8);

    // Re-running commit_ready must not republish or commit again.
    let replay_cnt = Rc::new(Cell::new(0_usize));
    let rc_ref = Rc::clone(&replay_cnt);
    let second = sched
      .commit_ready(
        move |_, _| {
          rc_ref.set(rc_ref.get() + 1);
          async { Err(CompactErr::Internal("must not be called".into())) }
        },
        60,
      )
      .await
      .unwrap();
    assert!(second.is_empty());
    assert_eq!(replay_cnt.get(), 0);

    // Post-catchup GC protects live SST 20 and only reclaims once omitted from live_sst_li and unpinned by watermark.
    let keep_live = gc
      .sweep_sst(
        &[(SstId(20), 100)],
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: vec![SstId(20)],
            manifest_ver: 8,
            next_sst_id: 21,
          })
        },
        5000,
        1000,
      )
      .await
      .unwrap();
    assert!(keep_live.deleted_sst_li.is_empty());
    assert_eq!(keep_live.kept_cnt, 1);

    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 8,
      })
      .await
      .unwrap();
    let post_commit_gc = gc
      .sweep_sst(
        &[(SstId(20), 100)],
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: Vec::new(),
            manifest_ver: 9,
            next_sst_id: 21,
          })
        },
        5000,
        1000,
      )
      .await
      .unwrap();
    assert_eq!(post_commit_gc.deleted_sst_li, vec![SstId(20)]);
  });
}
