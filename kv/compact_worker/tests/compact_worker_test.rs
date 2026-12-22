use anydb_kv_compact_sched::{CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_kv_compact_spi::{CompactionsStore, GcWatermark, SstId};
use anydb_kv_compact_worker::{
  CompactionWorker, SafeGc, SstEntry, WorkerCfg, WorkerOutcome, decode_sst, encode_sst, sst_obj_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjStore, PutMode};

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
        PutMode::IfAbsent,
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(2)).unwrap(),
        &sst2,
        PutMode::IfAbsent,
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(99)).unwrap(),
        &orphan,
        PutMode::IfAbsent,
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
    let merged = decode_sst(&merged_raw).unwrap();
    assert_eq!(merged[0].key, b"k1");
    assert_eq!(merged[0].value.as_deref(), Some(b"v1-new".as_slice()));
    assert_eq!(merged[1].key, b"k3");
    assert_eq!(merged[1].value.as_deref(), Some(b"v3".as_slice()));

    // Commit result and protect SST 1 via active snapshot watermark.
    let committed = sched.commit_ready().await.unwrap();
    assert_eq!(committed.len(), 1);
    coord_store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 1,
        protected_sst_li: vec![SstId(1)],
      })
      .await
      .unwrap();

    // Safe GC keeps protected SST 1 & live SST 10, removes orphan SST 99 past grace window.
    let gc = SafeGc::new(coord_store);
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
