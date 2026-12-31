use anydb_spi_obj::CodecKind;
#[path = "support/ul1_19.rs"]
mod ul1_19;
#[path = "support/ul1_29.rs"]
mod ul1_29;

use std::{cell::Cell, future::Future, rc::Rc, thread, time::Duration};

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
  exec.block_on(Box::pin(fut))
}

#[test]
fn job_lifecycle_heartbeat_reclaim_and_watermark() {
  block_on(Box::pin(async {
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
    assert_eq!(
      store
        .load_latest()
        .await
        .unwrap()
        .manifest_fence
        .manifest_ver,
      1
    );

    // Idempotent replay with identical proof leaves state version untouched.
    let before_replay_ver = store.load_latest().await.unwrap().version;
    let replayed = store.commit_job(proof, 365).await.unwrap();
    assert_eq!(replayed.published_manifest_ver, Some(1));
    assert_eq!(
      store.load_latest().await.unwrap().version,
      before_replay_ver
    );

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
  }));
}

#[test]
fn cas_conflict_corrupt_codec_and_header_fencing_verified() {
  block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj.clone(), "shard-cas").with_manifest_fence(7, 500);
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
      u64::from_le_bytes(raw[6..14].try_into().unwrap()),
      latest.epoch.0
    );
    assert_eq!(u64::from_le_bytes(raw[14..22].try_into().unwrap()), 7);
    assert_eq!(u64::from_le_bytes(raw[22..30].try_into().unwrap()), 500);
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
  }));
}

#[test]
fn spi_compact_scheduler_conformance() {
  block_on(Box::pin(async {
    let mut store =
      CompactionsStore::new(MemObjStore::new(), "shard-conf").with_manifest_fence(5, 1_000);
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
  }));
}

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  put_cnt: Rc<Cell<usize>>,
}

impl CountingObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      put_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn puts(&self) -> usize {
    self.put_cnt.get()
  }
}

impl anydb_spi_obj::ObjStore for CountingObjStore {
  async fn put(
    &self,
    key: &anydb_spi_obj::ObjKey,
    data: &[u8],
    cond: anydb_spi_obj::PutCond,
  ) -> anydb_spi_obj::ObjResult<anydb_spi_obj::ObjMeta> {
    assert_eq!(cond.codec, CodecKind::Raw);
    self.put_cnt.set(self.put_cnt.get() + 1);
    self.inner.put(key, data, cond).await
  }

  async fn get(
    &self,
    key: &anydb_spi_obj::ObjKey,
  ) -> anydb_spi_obj::ObjResult<anydb_spi_obj::ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(
    &self,
    key: &anydb_spi_obj::ObjKey,
    range: anydb_spi_obj::RangeSpec,
  ) -> anydb_spi_obj::ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(
    &self,
    key: &anydb_spi_obj::ObjKey,
  ) -> anydb_spi_obj::ObjResult<anydb_spi_obj::ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(
    &self,
    key: &anydb_spi_obj::ObjKey,
    cond: anydb_spi_obj::DeleteCond,
  ) -> anydb_spi_obj::ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(
    &self,
    req: &anydb_spi_obj::ListPageReq,
  ) -> anydb_spi_obj::ObjResult<anydb_spi_obj::ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> anydb_spi_obj::ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn if19_789_shared_input_conflict_and_3x_replay() {
  block_on(Box::pin(async {
    let obj = CountingObjStore::new();
    let store = CompactionsStore::new(obj.clone(), "shard-if19").with_manifest_fence(7, 100);
    let fence7 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 7,
      min_l0_ulid_ms: 100,
    };

    // Plan two jobs A and B based on manifest_ver 7 sharing input SstId(1).
    let job_a = store
      .plan_jobs(ShardId::new(1), vec![SstId(1), SstId(2)], 1, fence7, 10)
      .await
      .unwrap();
    let job_b = store
      .plan_jobs(ShardId::new(1), vec![SstId(1), SstId(3)], 1, fence7, 11)
      .await
      .unwrap();
    assert_eq!(job_a.manifest_ver, 7);
    assert_eq!(job_b.manifest_ver, 7);

    let claimed_a = store.claim_job("w-a", 20).await.unwrap().unwrap();
    let claimed_b = store.claim_job("w-b", 21).await.unwrap().unwrap();
    store
      .mark_compacted(claimed_a.id, "w-a", claimed_a.epoch, vec![SstId(100)], 30)
      .await
      .unwrap();
    store
      .mark_compacted(claimed_b.id, "w-b", claimed_b.epoch, vec![SstId(101)], 31)
      .await
      .unwrap();

    // Commit A (7 -> 8).
    let proof_a = PublishedManifestProof {
      shard: ShardId::new(1),
      job_id: claimed_a.id,
      job_epoch: claimed_a.epoch,
      base_manifest_ver: 7,
      published_manifest_ver: 8,
      output_sst_li: vec![SstId(100)],
    };
    let committed_a = store.commit_job(proof_a.clone(), 40).await.unwrap();
    assert_eq!(committed_a.manifest_ver, 7);
    assert_eq!(committed_a.published_manifest_ver, Some(8));

    let wm = GcWatermark {
      min_wal_seq: 10,
      min_manifest_ver: 7,
    };
    store.update_gc_watermark(wm).await.unwrap();

    // Reject stale 7->8 proof for uncommitted B while current manifest is 8.
    let stale_b_7_to_8 = PublishedManifestProof {
      shard: ShardId::new(1),
      job_id: claimed_b.id,
      job_epoch: claimed_b.epoch,
      base_manifest_ver: 7,
      published_manifest_ver: 8,
      output_sst_li: vec![SstId(101)],
    };
    assert!(matches!(
      store.commit_job(stale_b_7_to_8, 50).await,
      Err(CompactErr::ManifestVersionMismatch {
        expected: 8,
        actual: 7,
      })
    ));

    // Reject forged 8->9 proof for B whose planned manifest_ver is still 7.
    let forged_b_8_to_9 = PublishedManifestProof {
      shard: ShardId::new(1),
      job_id: claimed_b.id,
      job_epoch: claimed_b.epoch,
      base_manifest_ver: 8,
      published_manifest_ver: 9,
      output_sst_li: vec![SstId(101)],
    };
    assert!(matches!(
      store.commit_job(forged_b_8_to_9, 51).await,
      Err(CompactErr::ManifestVersionMismatch {
        expected: 8,
        actual: 7,
      })
    ));

    let after_reject = store.load_state().await.unwrap();
    let b_state = after_reject
      .job_li
      .iter()
      .find(|j| j.id == claimed_b.id)
      .unwrap();
    assert_eq!(b_state.manifest_ver, 7);
    assert_eq!(b_state.state, CompactionJobState::Compacted);
    assert_eq!(b_state.published_manifest_ver, None);
    assert_eq!(after_reject.watermark, wm);

    // Advance manifest to 9 via a new job C planned at 8.
    let fence8 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 8,
      min_l0_ulid_ms: 100,
    };
    let job_c = store
      .plan_jobs(ShardId::new(1), vec![SstId(4)], 1, fence8, 60)
      .await
      .unwrap();
    let claimed_c = store.claim_job("w-c", 61).await.unwrap().unwrap();
    assert_eq!(claimed_c.id, job_c.id);
    store
      .mark_compacted(claimed_c.id, "w-c", claimed_c.epoch, vec![SstId(102)], 62)
      .await
      .unwrap();
    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(1),
          job_id: claimed_c.id,
          job_epoch: claimed_c.epoch,
          base_manifest_ver: 8,
          published_manifest_ver: 9,
          output_sst_li: vec![SstId(102)],
        },
        63,
      )
      .await
      .unwrap();

    // Replay A's original 7->8 proof 3 times at manifest_ver=9: identical return, 0 extra writes.
    let puts_before = obj.puts();
    let ver_before = store.load_state().await.unwrap().version;
    for ts in [70, 71, 72] {
      let replayed = store.commit_job(proof_a.clone(), ts).await.unwrap();
      assert_eq!(replayed, committed_a);
    }
    assert_eq!(obj.puts(), puts_before);
    assert_eq!(store.load_state().await.unwrap().version, ver_before);
  }));
}

#[test]
fn if104_catchup_commit_after_plan_jobs_preserves_fence_and_rejects_conflict() {
  block_on(Box::pin(async {
    let obj = CountingObjStore::new();
    let store =
      CompactionsStore::new(obj.clone(), "shard-if104-catchup").with_manifest_fence(7, 100);
    let fence7 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 7,
      min_l0_ulid_ms: 100,
    };

    // Job P (baseline 7) compacts and publishes 7->8 externally while writeback to .compactions fails.
    let job_p = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence7, 10)
      .await
      .unwrap();
    let cp = store.claim_job("w-p", 20).await.unwrap().unwrap();
    store
      .mark_compacted(cp.id, "w-p", cp.epoch, vec![SstId(20)], 30)
      .await
      .unwrap();

    // Newer plan_jobs(8) and job_q commit (8->9) advance global manifest_fence to 9 before job_p catches up.
    let fence8 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 8,
      min_l0_ulid_ms: 100,
    };
    let job_q = store
      .plan_jobs(ShardId::new(1), vec![SstId(2)], 1, fence8, 40)
      .await
      .unwrap();
    let cq = store.claim_job("w-q", 41).await.unwrap().unwrap();
    assert_eq!(cq.id, job_q.id);
    store
      .mark_compacted(cq.id, "w-q", cq.epoch, vec![SstId(21)], 42)
      .await
      .unwrap();
    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(1),
          job_id: cq.id,
          job_epoch: cq.epoch,
          base_manifest_ver: 8,
          published_manifest_ver: 9,
          output_sst_li: vec![SstId(21)],
        },
        43,
      )
      .await
      .unwrap();

    // Job P catches up its real 7->8 proof without regressing global manifest_fence (remains 9).
    let proof_p = PublishedManifestProof {
      shard: ShardId::new(1),
      job_id: job_p.id,
      job_epoch: cp.epoch,
      base_manifest_ver: 7,
      published_manifest_ver: 8,
      output_sst_li: vec![SstId(20)],
    };
    let caught_up = store.commit_job(proof_p.clone(), 50).await.unwrap();
    assert_eq!(caught_up.state, CompactionJobState::Committed);
    assert_eq!(caught_up.manifest_ver, 7);
    assert_eq!(caught_up.published_manifest_ver, Some(8));
    assert_eq!(
      store
        .load_latest()
        .await
        .unwrap()
        .manifest_fence
        .manifest_ver,
      9
    );

    // Idempotent replay after catchup does zero writes.
    let puts_before = obj.puts();
    assert_eq!(store.commit_job(proof_p, 55).await.unwrap(), caught_up);
    assert_eq!(obj.puts(), puts_before);
  }));
}

#[test]
fn os3_reclaim_and_claim_sync_epoch_and_orthogonal_fence_scope() {
  use anydb_kv_compact_spi::{CompactionRange, JobTierSpec, PlanJobOpts};
  use anydb_spi_obj::ObjStore;

  block_on(Box::pin(async {
    let obj = CountingObjStore::new();
    let scope = "shard:os3";
    // Writer fence on "shard:os3" advances to Epoch(9) without blocking compactor.
    assert_eq!(
      obj.inner.fence_epoch(scope, Epoch(9)).await.unwrap(),
      Epoch(9)
    );

    let mut coord = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(3, 100);
    assert_eq!(coord.fence_scope(), "compact:shard:os3");
    assert_eq!(coord.advance_epoch(Epoch(2)).await.unwrap(), Epoch(2));

    let job = coord
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: vec![SstId(10)],
        target_level: 2,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(2),
          manifest_ver: 3,
          min_l0_ulid_ms: 100,
        },
        tier_spec: Some(JobTierSpec::for_level(2)),
        key_range: CompactionRange {
          start_key: Some(b"a".to_vec()),
          end_key: Some(b"z".to_vec()),
        },
        max_output_bytes: 4096,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(10))],
        now_ms: 100,
      })
      .await
      .unwrap();

    // Claim by old worker that stalls past lease timeout.
    let stale_claim = coord.claim_job("dead-w", 110).await.unwrap().unwrap();
    assert_eq!(stale_claim.id, job.id);

    // Fresh worker starts with default Epoch(1), syncs authoritative Epoch(2) without bumping fence.
    let mut worker_store = CompactionsStore::new(obj.clone(), scope);
    assert!(matches!(
      worker_store.reclaim_and_claim_job("live-w", 500, 100).await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(2),
        actual: Epoch(1),
      })
    ));
    assert_eq!(worker_store.sync_epoch().await.unwrap(), Epoch(2));
    assert_eq!(worker_store.epoch(), Epoch(2));

    let puts_before = obj.puts();
    let claimed = worker_store
      .reclaim_and_claim_job("live-w", 500, 100)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(obj.puts(), puts_before + 1);
    assert_eq!(claimed.job.id, job.id);
    assert_eq!(claimed.job.worker_id.as_deref(), Some("live-w"));
    assert_eq!(claimed.job.epoch, Epoch(5));
    let ext = claimed.ext.unwrap();
    assert_eq!(ext.max_output_bytes, 4096);
    assert_eq!(ext.key_range.start_key.as_deref(), Some(&b"a"[..]));
    assert_eq!(ext.key_range.end_key.as_deref(), Some(&b"z"[..]));

    // Explicit with_epoch(1) stays fenced.
    let zombie = CompactionsStore::new(obj.clone(), scope).with_epoch(Epoch(1));
    assert!(matches!(
      zombie.claim_job("z", 600).await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(2),
        actual: Epoch(1),
      })
    ));
  }));
}

#[test]
fn if241_reclaim_preserves_submission_order() {
  block_on(Box::pin(async {
    let mut sched = CompactionsStore::new(MemObjStore::new(), "order");
    sched.advance_epoch(Epoch(2)).await.unwrap();
    conformance::verify_reclaim_order(&sched).await.unwrap();
  }));
}
