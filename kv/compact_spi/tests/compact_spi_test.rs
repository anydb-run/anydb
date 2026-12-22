use std::{future::Future, rc::Rc, thread, time::Duration};

use anydb_kv_compact_spi::{
  CompactErr, CompactionStatus, CompactionsStore, GcWatermark, SpiCompactionsStore, SstId,
  decode_state, encode_state,
};
use anydb_mock_compact::conformance;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::SstId as SpiSstId;
use anydb_spi_obj::Epoch;
use anydb_spi_type::ShardId;
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

#[derive(Clone)]
struct TestWake;

impl RemoteWake for TestWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    Ok(())
  }
}

struct TestDriver;

impl IoDriver for TestDriver {
  type Wake = TestWake;

  fn local_wake(&self) -> Self::Wake {
    TestWake
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      thread::sleep(dur);
    }
    Ok(0)
  }

  fn reclaim_idle(&self) {}
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let exec = Executor::new(Rc::new(TestDriver));
  exec.block_on(fut)
}

#[test]
fn job_lifecycle_heartbeat_reclaim_and_watermark() {
  block_on(async {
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
    assert_eq!(claimed.epoch, Epoch(3));

    // Another worker cannot claim or heartbeat worker-a's job.
    assert!(store.claim_job("worker-b", 130).await.unwrap().is_none());
    assert!(matches!(
      store
        .heartbeat_job(submitted.id, "worker-b", claimed.epoch, vec![], 140)
        .await,
      Err(CompactErr::JobNotOwned)
    ));

    // Wrong epoch is rejected even for the owning worker.
    assert!(matches!(
      store
        .heartbeat_job(submitted.id, "worker-a", submitted.epoch, vec![], 150)
        .await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(3),
        actual: Epoch(2),
      })
    ));

    // Heartbeat persists partial progress.
    let hb = store
      .heartbeat_job(
        submitted.id,
        "worker-a",
        claimed.epoch,
        vec![SstId(100)],
        200,
      )
      .await
      .unwrap();
    assert_eq!(hb.output_sst_li, vec![SstId(100)]);

    // Stale lease reclaim moves job back to Submitted and bumps its fencing epoch.
    assert!(store.reclaim_stale_jobs(250, 100).await.unwrap().is_empty());
    let reclaimed = store.reclaim_stale_jobs(310, 100).await.unwrap();
    assert_eq!(reclaimed, vec![submitted.id]);

    // Zombie worker-a carrying old epoch 3 is rejected on all mutating calls.
    assert!(matches!(
      store
        .heartbeat_job(submitted.id, "worker-a", claimed.epoch, vec![], 315)
        .await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(4),
        actual: Epoch(3),
      })
    ));
    assert!(matches!(
      store
        .mark_compacted(
          submitted.id,
          "worker-a",
          claimed.epoch,
          vec![SstId(999)],
          315
        )
        .await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(4),
        actual: Epoch(3),
      })
    ));
    assert!(matches!(
      store
        .mark_failed(submitted.id, "worker-a", claimed.epoch, "zombie", 315)
        .await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(4),
        actual: Epoch(3),
      })
    ));

    let reclaimed_claim = store.claim_job("worker-b", 320).await.unwrap().unwrap();
    assert_eq!(reclaimed_claim.worker_id.as_deref(), Some("worker-b"));
    assert_eq!(reclaimed_claim.epoch, Epoch(5));
    assert_eq!(reclaimed_claim.output_sst_li, vec![SstId(100)]);

    let compacted = store
      .mark_compacted(
        submitted.id,
        "worker-b",
        reclaimed_claim.epoch,
        vec![SstId(100), SstId(101)],
        350,
      )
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

    // Watermark regression on either min_wal_seq or min_manifest_ver is rejected.
    assert!(matches!(
      store
        .update_gc_watermark(GcWatermark {
          min_wal_seq: 41,
          min_manifest_ver: 10,
          protected_sst_li: vec![],
        })
        .await,
      Err(CompactErr::WatermarkRegression)
    ));
    assert!(matches!(
      store
        .update_gc_watermark(GcWatermark {
          min_wal_seq: 42,
          min_manifest_ver: 8,
          protected_sst_li: vec![],
        })
        .await,
      Err(CompactErr::WatermarkRegression)
    ));
    assert_eq!(store.load_latest().await.unwrap().watermark, wm);
  });
}

#[test]
fn cas_conflict_and_corrupt_codec_rejected() {
  block_on(async {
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

#[test]
fn spi_compact_scheduler_conformance() {
  block_on(async {
    let mut inner = CompactionsStore::new(MemObjStore::new(), "shard-conf");
    assert_eq!(inner.advance_epoch(Epoch(3)).await.unwrap(), Epoch(3));
    let adapter = SpiCompactionsStore::new(inner, 5, 1_000);
    conformance::verify_compact_scheduler(
      &adapter,
      ShardId::new(2),
      vec![SpiSstId(10), SpiSstId(11)],
      vec![SpiSstId(20)],
      "worker-conf",
    )
    .await
    .unwrap();
  });
}
