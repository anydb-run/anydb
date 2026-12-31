use std::{cell::RefCell, rc::Rc};

use anydb_spi_type::ShardId;
use hio::Runtime;

#[path = "support/gc_manifest.rs"]
mod gc_manifest;
#[path = "support/sst_decode.rs"]
mod sst_decode;
#[path = "support/sst_encode.rs"]
mod sst_encode;

use anydb_kv_compact_sched::{CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  CompactionWorker, SafeGc, ScopeGcTracker, WorkerCfg, WorkerOutcome, sst_obj_key,
};
use anydb_kv_format::FilterKeyDomain;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{ObjErr, ObjStore, PutCond};
use gc_manifest::put_gc_manifest;
use sst_decode::decode_sst;
use sst_encode::{SstEntry, encode_sst};

#[test]
fn end_to_end_remote_compaction_reclaim_and_safe_gc() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "31";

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
        &sst_obj_key(scope, SstId(9)).unwrap(),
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
      FilterKeyDomain::FullKey,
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

    put_gc_manifest(&obj, 31, 0, 100, &[]).await;
    let gc = SafeGc::new(coord_store.clone());
    let mut tracker = ScopeGcTracker::default();
    let pre_commit_gc = gc
      .sweep_scope_if_manifest(5_000, 1_000, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert!(pre_commit_gc.deleted_sst_li.is_empty());
    assert_eq!(pre_commit_gc.kept_cnt, 4);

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

    put_gc_manifest(&obj, 31, 1, 100, &[SstId(10)]).await;
    // Unpinning the committed job starts a fresh grace window for retired input 2, while orphan 9
    // has already outlived its window.
    let unpin_gc = gc
      .sweep_scope_if_manifest(6_000, 1_000, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(unpin_gc.deleted_sst_li, vec![SstId(9)]);
    assert_eq!(unpin_gc.kept_cnt, 3);

    // Safe GC keeps protected SST 1 & live SST 10 and reclaims retired input 2 past its window.
    let report = gc
      .sweep_scope_if_manifest(7_000, 1_000, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(report.deleted_sst_li, vec![SstId(2)]);
    assert_eq!(report.kept_cnt, 2);
    let key1 = sst_obj_key(scope, SstId(1)).unwrap();
    let meta1 = obj.head(&key1).await.unwrap();
    assert_eq!(meta1.key, key1);
    assert!(meta1.size_byte > 0);
    assert!(matches!(
      obj.head(&sst_obj_key(scope, SstId(2)).unwrap()).await,
      Err(ObjErr::NotFound)
    ));
    assert!(matches!(
      obj.head(&sst_obj_key(scope, SstId(9)).unwrap()).await,
      Err(ObjErr::NotFound)
    ));
  }));
}

#[test]
fn if19_commit_ready_keeps_each_job_baseline_immutable() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj, "shard-if19-sched").with_manifest_fence(7, 100);
    let sched = CompactionScheduler::new(
      store.clone(),
      SchedPolicy::default(),
      FilterKeyDomain::FullKey,
    );
    let fence7 = anydb_spi_compact::CompactionManifestFence {
      compactor_epoch: anydb_spi_type::Epoch(1),
      manifest_ver: 7,
      min_l0_ulid_ms: 100,
    };

    let job_a = store
      .plan_jobs(ShardId::new(1), vec![SstId(1), SstId(2)], 1, fence7, 10)
      .await
      .unwrap();
    let job_b = store
      .plan_jobs(ShardId::new(1), vec![SstId(1), SstId(3)], 1, fence7, 11)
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
  }));
}
