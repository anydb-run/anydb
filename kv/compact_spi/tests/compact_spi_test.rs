use std::{future::Future, rc::Rc, thread, time::Duration};

use anydb_kv_compact_spi::{
  COMPACTIONS_MAGIC, COMPACTIONS_VER, CompactionsStore, HEADER_LEN, decode_state, encode_state,
};
use anydb_mock_compact::conformance;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactScheduler, CompactionJobState, CompactionManifestFence,
  GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_type::{Epoch, ShardId};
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

    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(2),
      manifest_ver: 0,
      min_l0_ulid_ms: 0,
    };
    let submitted = store
      .plan_jobs(ShardId::new(1), vec![SstId(10), SstId(11)], 1, fence, 100)
      .await
      .unwrap();
    assert_eq!(submitted.state, CompactionJobState::Submitted);

    let claimed = store.claim_job("worker-a", 120).await.unwrap().unwrap();
    assert_eq!(claimed.id, submitted.id);
    assert_eq!(claimed.state, CompactionJobState::Running);
    assert_eq!(claimed.worker_id.as_deref(), Some("worker-a"));
    assert_eq!(claimed.epoch, Epoch(3));

    // Another worker cannot claim or heartbeat worker-a's job.
    assert!(store.claim_job("worker-b", 130).await.unwrap().is_none());
    assert!(matches!(
      store
        .heartbeat_job(
          submitted.id,
          "worker-b",
          claimed.epoch,
          CompactProgress {
            job_id: submitted.id,
            processed_byte: 0,
            total_byte: 0,
            output_sst_li: vec![],
            updated_ms: 140,
          },
        )
        .await,
      Err(CompactErr::NotOwned)
    ));

    // Wrong epoch is rejected even for the owning worker.
    assert!(matches!(
      store
        .heartbeat_job(
          submitted.id,
          "worker-a",
          submitted.epoch,
          CompactProgress {
            job_id: submitted.id,
            processed_byte: 0,
            total_byte: 0,
            output_sst_li: vec![],
            updated_ms: 150,
          },
        )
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
        CompactProgress {
          job_id: submitted.id,
          processed_byte: 10,
          total_byte: 20,
          output_sst_li: vec![SstId(100)],
          updated_ms: 200,
        },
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
        .heartbeat_job(
          submitted.id,
          "worker-a",
          claimed.epoch,
          CompactProgress {
            job_id: submitted.id,
            processed_byte: 0,
            total_byte: 0,
            output_sst_li: vec![],
            updated_ms: 315,
          },
        )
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
    assert_eq!(compacted.state, CompactionJobState::Compacted);

    let proof = PublishedManifestProof {
      shard: ShardId::new(1),
      job_id: submitted.id,
      job_epoch: reclaimed_claim.epoch,
      base_manifest_ver: 0,
      published_manifest_ver: 1,
      output_sst_li: vec![SstId(100), SstId(101)],
    };
    let committed = store.commit_job(proof.clone(), 360).await.unwrap();
    assert_eq!(committed.state, CompactionJobState::Committed);
    assert_eq!(committed.published_manifest_ver, Some(1));
    assert_eq!(store.load_latest().await.unwrap().manifest_fence.manifest_ver, 1);

    // Idempotent replay with identical proof leaves state version untouched.
    let before_replay_ver = store.load_latest().await.unwrap().version;
    let replayed = store.commit_job(proof, 365).await.unwrap();
    assert_eq!(replayed.published_manifest_ver, Some(1));
    assert_eq!(store.load_latest().await.unwrap().version, before_replay_ver);

    let wm = GcWatermark {
      min_wal_seq: 42,
      min_manifest_ver: 9,
    };
    assert_eq!(store.update_gc_watermark(wm).await.unwrap(), wm);
    assert_eq!(store.load_latest().await.unwrap().watermark, wm);

    // Watermark regression on either min_wal_seq or min_manifest_ver is rejected.
    assert!(matches!(
      store
        .update_gc_watermark(GcWatermark {
          min_wal_seq: 41,
          min_manifest_ver: 10,
        })
        .await,
      Err(CompactErr::WatermarkRegression)
    ));
    assert!(matches!(
      store
        .update_gc_watermark(GcWatermark {
          min_wal_seq: 42,
          min_manifest_ver: 8,
        })
        .await,
      Err(CompactErr::WatermarkRegression)
    ));
    assert_eq!(store.load_latest().await.unwrap().watermark, wm);
  });
}

#[test]
fn cas_conflict_corrupt_codec_and_header_fencing_verified() {
  block_on(async {
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj.clone(), "shard-cas")
      .with_manifest_fence(7, 500);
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
    let raw = encode_state(&latest).unwrap();
    assert_eq!(&raw[..4], &COMPACTIONS_MAGIC);
    assert_eq!(u16::from_le_bytes([raw[4], raw[5]]), COMPACTIONS_VER);
    assert_eq!(
      u64::from_le_bytes(raw[8..16].try_into().unwrap()),
      latest.epoch.0
    );
    assert_eq!(u64::from_le_bytes(raw[16..24].try_into().unwrap()), 7);
    assert_eq!(u64::from_le_bytes(raw[24..32].try_into().unwrap()), 500);
    assert!(raw.len() >= HEADER_LEN);

    let mut tampered_hdr = raw.clone();
    tampered_hdr[16] ^= 0x01;
    assert!(matches!(
      decode_state(&tampered_hdr),
      Err(CompactErr::CorruptFormat)
    ));
    assert!(matches!(
      decode_state(b"NOPE12345678"),
      Err(CompactErr::CorruptFormat)
    ));

    // A separate store instance advancing epoch fences the prior instance via CAS header.
    let mut store2 = CompactionsStore::new(obj, "shard-cas");
    assert_eq!(store2.advance_epoch(Epoch(2)).await.unwrap(), Epoch(2));
    assert!(matches!(
      store.load_record().await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(2),
        actual: Epoch(1),
      })
    ));
  });
}

#[test]
fn spi_compact_scheduler_conformance() {
  block_on(async {
    let mut store = CompactionsStore::new(MemObjStore::new(), "shard-conf")
      .with_manifest_fence(5, 1_000);
    assert_eq!(store.advance_epoch(Epoch(3)).await.unwrap(), Epoch(3));
    conformance::verify_compact_scheduler(
      &store,
      ShardId::new(2),
      vec![SstId(10), SstId(11)],
      vec![SstId(20)],
      "worker-conf",
    )
    .await
    .unwrap();
  });
}
