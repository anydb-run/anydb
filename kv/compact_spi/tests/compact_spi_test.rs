use anydb_kv_compact_spi::{
  CompactErr, CompactionStatus, CompactionsStore, GcWatermark, SstId, decode_state, encode_state,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::Epoch;

#[test]
fn job_lifecycle_heartbeat_reclaim_and_watermark() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let mut store = CompactionsStore::new(MemObjStore::new(), "shard-1");
    assert_eq!(store.advance_epoch(Epoch(2)).await.unwrap(), Epoch(2));

    let submitted = store
      .submit_job(vec![SstId(10), SstId(11)], 1, 100)
      .await
      .unwrap();
    assert_eq!(submitted.status, CompactionStatus::Submitted);

    let claimed = store.claim_job("worker-a", 120).await.unwrap().unwrap();
    assert_eq!(claimed.id, submitted.id);
    assert_eq!(claimed.status, CompactionStatus::Running);
    assert_eq!(claimed.worker_id.as_deref(), Some("worker-a"));

    // Another worker cannot claim or heartbeat worker-a's job.
    assert!(store.claim_job("worker-b", 130).await.unwrap().is_none());
    assert!(matches!(
      store
        .heartbeat_job(submitted.id, "worker-b", vec![], 140)
        .await,
      Err(CompactErr::JobNotOwned)
    ));

    // Heartbeat persists partial progress.
    let hb = store
      .heartbeat_job(submitted.id, "worker-a", vec![SstId(100)], 200)
      .await
      .unwrap();
    assert_eq!(hb.output_sst_li, vec![SstId(100)]);

    // Stale lease reclaim moves job back to Submitted for worker-b.
    assert!(store.reclaim_stale_jobs(250, 100).await.unwrap().is_empty());
    let reclaimed = store.reclaim_stale_jobs(310, 100).await.unwrap();
    assert_eq!(reclaimed, vec![submitted.id]);

    let reclaimed_claim = store.claim_job("worker-b", 320).await.unwrap().unwrap();
    assert_eq!(reclaimed_claim.worker_id.as_deref(), Some("worker-b"));
    assert_eq!(reclaimed_claim.output_sst_li, vec![SstId(100)]);

    let compacted = store
      .mark_compacted(submitted.id, "worker-b", vec![SstId(100), SstId(101)], 350)
      .await
      .unwrap();
    assert_eq!(compacted.status, CompactionStatus::Compacted);

    let committed = store.commit_job(submitted.id).await.unwrap();
    assert_eq!(committed.status, CompactionStatus::Committed);

    let wm = GcWatermark {
      min_wal_seq: 42,
      min_manifest_ver: 9,
      protected_sst_li: vec![SstId(100), SstId(101)],
    };
    assert_eq!(store.update_gc_watermark(wm.clone()).await.unwrap(), wm);
    assert_eq!(store.load_latest().await.unwrap().watermark, wm);
  });
}

#[test]
fn cas_conflict_and_corrupt_codec_rejected() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let store = CompactionsStore::new(MemObjStore::new(), "shard-cas");
    let snap = store.load_latest().await.unwrap();
    let _committed = store
      .commit_state(snap.version, snap.clone())
      .await
      .unwrap();

    // Writing again against the stale snapshot version triggers CasConflict.
    assert!(matches!(
      store.commit_state(snap.version, snap).await,
      Err(CompactErr::CasConflict)
    ));

    let latest = store.load_latest().await.unwrap();
    let mut raw = encode_state(&latest).unwrap();
    raw[10] ^= 0x55;
    assert!(matches!(decode_state(&raw), Err(CompactErr::CorruptFormat)));
    assert!(matches!(
      decode_state(b"NOPE12345678"),
      Err(CompactErr::CorruptFormat)
    ));
  });
}
