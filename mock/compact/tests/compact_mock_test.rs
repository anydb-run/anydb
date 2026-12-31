use std::{cell::Cell, future::Future, rc::Rc};

use anydb_mock_compact::{MockCompactFault, MockCompactScheduler, conformance};
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactScheduler, CompactionJobState, CompactionManifestFence,
  GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_type::{Epoch, ShardId};
use hio_exec::{CoreContext, join};

fn drive<F>(fut: F) -> F::Output
where
  F: Future + 'static,
  F::Output: 'static,
{
  let ctx = CoreContext::new();
  let slot: Rc<Cell<Option<F::Output>>> = Rc::new(Cell::new(None));
  let out = Rc::clone(&slot);
  let _handle = ctx.spawn(async move {
    out.set(Some(fut.await));
  });
  let _ = ctx.drive_until_idle();
  slot.take().expect("future did not resolve")
}

fn fence(epoch: u64, manifest_ver: u64, min_l0_ulid_ms: u64) -> CompactionManifestFence {
  CompactionManifestFence {
    compactor_epoch: Epoch(epoch),
    manifest_ver,
    min_l0_ulid_ms,
  }
}

#[test]
fn ulid_fence_rejects_stale_epoch_and_regression() {
  drive(async {
    let sched = MockCompactScheduler::new(Epoch(2), 10, 1000);

    // Epoch mismatch rejected on plan_jobs.
    assert!(matches!(
      sched
        .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence(1, 10, 1000), 10)
        .await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(2),
        actual: Epoch(1),
      })
    ));

    // ULID timestamp regression rejected on plan_jobs.
    assert!(matches!(
      sched
        .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence(2, 10, 999), 10)
        .await,
      Err(CompactErr::UlidRegression)
    ));

    // Valid monotonic ULID succeeds.
    let job = sched
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence(2, 10, 1200), 10)
      .await
      .unwrap();
    assert_eq!(job.state, CompactionJobState::Submitted);

    // Regression below updated 1200 ms floor is rejected.
    assert!(matches!(
      sched
        .plan_jobs(ShardId::new(1), vec![SstId(2)], 1, fence(2, 10, 1199), 20)
        .await,
      Err(CompactErr::UlidRegression)
    ));
  });
}

#[test]
fn stale_epoch_rejected_after_reclaim() {
  drive(async {
    let sched = MockCompactScheduler::new(Epoch(1), 5, 100);
    let planned = sched
      .plan_jobs(
        ShardId::new(9),
        vec![SstId(10), SstId(11)],
        2,
        fence(1, 5, 100),
        10,
      )
      .await
      .unwrap();
    let claimed = sched.claim_job("w1", 20).await.unwrap().unwrap();
    assert_eq!(claimed.id, planned.id);
    assert_eq!(claimed.epoch, Epoch(2));

    // Advance clock past lease timeout and reclaim.
    let now = sched.advance_ms(1000);
    let reclaimed = sched.reclaim_stale_jobs(now, 500).await.unwrap();
    assert_eq!(reclaimed, vec![claimed.id]);

    // Stale worker presenting old epoch 2 must be rejected on heartbeat/mark/commit.
    let progress = CompactProgress {
      job_id: claimed.id,
      processed_byte: 1024,
      total_byte: 4096,
      output_sst_li: vec![SstId(20)],
      updated_ms: now,
    };
    assert!(matches!(
      sched
        .heartbeat_job(claimed.id, "w1", Epoch(2), progress)
        .await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(3),
        actual: Epoch(2),
      })
    ));
    assert!(matches!(
      sched
        .mark_compacted(claimed.id, "w1", Epoch(2), vec![SstId(20)], now)
        .await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(3),
        actual: Epoch(2),
      })
    ));
    assert!(matches!(
      sched
        .mark_failed(claimed.id, "w1", Epoch(2), "late", now)
        .await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(3),
        actual: Epoch(2),
      })
    ));
    assert!(matches!(
      sched
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(9),
            job_id: claimed.id,
            job_epoch: Epoch(2),
            base_manifest_ver: 5,
            published_manifest_ver: 6,
            output_sst_li: vec![SstId(20)],
          },
          now
        )
        .await,
      Err(CompactErr::StaleEpoch {
        expected: Epoch(3),
        actual: Epoch(2),
      })
    ));

    // New worker claims with bumped epoch 4 and completes cleanly.
    let reclaimed_job = sched.claim_job("w2", now + 10).await.unwrap().unwrap();
    assert_eq!(reclaimed_job.epoch, Epoch(4));
    let compacted = sched
      .mark_compacted(reclaimed_job.id, "w2", Epoch(4), vec![SstId(30)], now + 20)
      .await
      .unwrap();
    assert_eq!(compacted.state, CompactionJobState::Compacted);
  });
}

#[test]
fn manifest_mismatch_duplicate_commit_and_partial_hang() {
  drive(async {
    let sched = MockCompactScheduler::new(Epoch(1), 7, 500);
    let _ = sched
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence(1, 7, 500), 10)
      .await
      .unwrap();
    let job = sched.claim_job("w1", 20).await.unwrap().unwrap();

    // Simulate partial progress hang while persisting partial progress snapshot.
    sched.set_fault(MockCompactFault {
      hang_progress_cnt: 1,
      hang_keep_partial: true,
      ..MockCompactFault::default()
    });
    let partial = CompactProgress {
      job_id: job.id,
      processed_byte: 2048,
      total_byte: 8192,
      output_sst_li: vec![SstId(99)],
      updated_ms: 30,
    };
    assert!(matches!(
      sched
        .heartbeat_job(job.id, "w1", job.epoch, partial.clone())
        .await,
      Err(CompactErr::Unavailable(_))
    ));
    assert_eq!(sched.progress(job.id), Some(partial.clone()));

    // Subsequent heartbeat succeeds after transient hang clears.
    let hb = sched
      .heartbeat_job(job.id, "w1", job.epoch, partial)
      .await
      .unwrap();
    assert_eq!(hb.output_sst_li, vec![SstId(99)]);

    let _ = sched
      .mark_compacted(job.id, "w1", job.epoch, vec![SstId(99)], 40)
      .await
      .unwrap();

    // Manifest version mismatch rejected.
    sched.set_fault(MockCompactFault {
      manifest_ver_override: Some(9),
      ..MockCompactFault::default()
    });
    let proof = PublishedManifestProof {
      shard: ShardId::new(1),
      job_id: job.id,
      job_epoch: job.epoch,
      base_manifest_ver: 7,
      published_manifest_ver: 8,
      output_sst_li: vec![SstId(99)],
    };
    assert!(matches!(
      sched.commit_job(proof.clone(), 50).await,
      Err(CompactErr::ManifestVersionMismatch {
        expected: 9,
        actual: 7,
      })
    ));

    // Pre-commit failure keeps job in Compacted state; commit-ack loss commits then allows idempotent replay.
    sched.set_fault(MockCompactFault {
      fail_before_commit_cnt: 1,
      drop_commit_ack_cnt: 1,
      ..MockCompactFault::default()
    });
    assert!(matches!(
      sched.commit_job(proof.clone(), 55).await,
      Err(CompactErr::Unavailable(_))
    ));
    let after_pre_fail = sched.load_state().await.unwrap();
    let j_pre = after_pre_fail
      .job_li
      .iter()
      .find(|j| j.id == job.id)
      .unwrap();
    assert_eq!(j_pre.state, CompactionJobState::Compacted);
    assert_eq!(j_pre.published_manifest_ver, None);

    // Next attempt hits commit-ack loss after state transition.
    assert!(matches!(
      sched.commit_job(proof.clone(), 58).await,
      Err(CompactErr::Unavailable(_))
    ));
    let after_ack_loss = sched.load_state().await.unwrap();
    assert_eq!(after_ack_loss.manifest_fence.manifest_ver, 8);

    // Retry with identical proof succeeds idempotently without bumping version/manifest_ver.
    let committed = sched.commit_job(proof.clone(), 60).await.unwrap();
    assert_eq!(committed.state, CompactionJobState::Committed);
    assert_eq!(committed.published_manifest_ver, Some(8));
    let after_replay = sched.load_state().await.unwrap();
    assert_eq!(after_replay.version, after_ack_loss.version);
    assert_eq!(after_replay.manifest_fence.manifest_ver, 8);

    // Conflicting published_manifest_ver replay rejected.
    let bad_replay = PublishedManifestProof {
      published_manifest_ver: 9,
      ..proof
    };
    assert!(matches!(
      sched.commit_job(bad_replay, 70).await,
      Err(CompactErr::ManifestVersionMismatch {
        expected: 8,
        actual: 9,
      })
    ));
  });
}

#[test]
fn gc_watermark_monotonic_and_unbounded_load_state() {
  drive(async {
    let sched = MockCompactScheduler::new(Epoch(1), 1, 1);
    let (w1, _) = join(
      sched.update_gc_watermark(GcWatermark {
        min_wal_seq: 100,
        min_manifest_ver: 5,
      }),
      sched.advance_manifest_ver_fut(2),
    )
    .await;
    assert_eq!(
      w1.unwrap(),
      GcWatermark {
        min_wal_seq: 100,
        min_manifest_ver: 5,
      }
    );

    // Regressing either WAL sequence or manifest version is rejected.
    assert!(matches!(
      sched
        .update_gc_watermark(GcWatermark {
          min_wal_seq: 99,
          min_manifest_ver: 6,
        })
        .await,
      Err(CompactErr::WatermarkRegression)
    ));
    assert!(matches!(
      sched
        .update_gc_watermark(GcWatermark {
          min_wal_seq: 100,
          min_manifest_ver: 4,
        })
        .await,
      Err(CompactErr::WatermarkRegression)
    ));

    // load_state must NOT silently truncate at 4096 jobs.
    let f = fence(1, 2, 1);
    for i in 0..4100_u64 {
      let _ = sched
        .plan_jobs(ShardId::new(1), vec![SstId(i)], 1, f, i)
        .await
        .unwrap();
    }
    let state = sched.load_state().await.unwrap();
    assert_eq!(state.job_li.len(), 4100);
  });
}

trait SchedExt {
  async fn advance_manifest_ver_fut(&self, ver: u64);
}

impl SchedExt for MockCompactScheduler {
  async fn advance_manifest_ver_fut(&self, ver: u64) {
    let _ = self.advance_manifest_ver(ver);
  }
}

#[test]
fn compact_scheduler_conformance_suite() {
  drive(async {
    let sched = MockCompactScheduler::new(Epoch(3), 5, 1_000);
    conformance::verify_compact_scheduler(
      &sched,
      ShardId::new(2),
      vec![SstId(10), SstId(11)],
      vec![SstId(20)],
      "worker-conf",
    )
    .await
    .unwrap();
  });
}

#[test]
fn if19_789_shared_input_conflict_and_3x_replay() {
  drive(async {
    let sched = MockCompactScheduler::new(Epoch(1), 7, 100);
    let f7 = fence(1, 7, 100);
    let job_a = sched
      .plan_jobs(ShardId::new(1), vec![SstId(1), SstId(2)], 1, f7, 10)
      .await
      .unwrap();
    let job_b = sched
      .plan_jobs(ShardId::new(1), vec![SstId(1), SstId(3)], 1, f7, 11)
      .await
      .unwrap();

    let ca = sched.claim_job("w-a", 20).await.unwrap().unwrap();
    let cb = sched.claim_job("w-b", 21).await.unwrap().unwrap();
    assert_eq!(ca.id, job_a.id);
    assert_eq!(cb.id, job_b.id);
    sched
      .mark_compacted(ca.id, "w-a", ca.epoch, vec![SstId(100)], 30)
      .await
      .unwrap();
    sched
      .mark_compacted(cb.id, "w-b", cb.epoch, vec![SstId(101)], 31)
      .await
      .unwrap();

    let proof_a = PublishedManifestProof {
      shard: ShardId::new(1),
      job_id: ca.id,
      job_epoch: ca.epoch,
      base_manifest_ver: 7,
      published_manifest_ver: 8,
      output_sst_li: vec![SstId(100)],
    };
    let committed_a = sched.commit_job(proof_a.clone(), 40).await.unwrap();
    assert_eq!(committed_a.manifest_ver, 7);
    assert_eq!(committed_a.published_manifest_ver, Some(8));

    let wm = GcWatermark {
      min_wal_seq: 10,
      min_manifest_ver: 7,
    };
    sched.update_gc_watermark(wm).await.unwrap();

    // Old proof 7->8 for uncommitted B must be rejected when current manifest is 8.
    assert!(matches!(
      sched
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: cb.id,
            job_epoch: cb.epoch,
            base_manifest_ver: 7,
            published_manifest_ver: 8,
            output_sst_li: vec![SstId(101)],
          },
          50,
        )
        .await,
      Err(CompactErr::ManifestVersionMismatch {
        expected: 8,
        actual: 7,
      })
    ));

    // Forged proof 8->9 for B (planned at 7) must also be rejected.
    assert!(matches!(
      sched
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: cb.id,
            job_epoch: cb.epoch,
            base_manifest_ver: 8,
            published_manifest_ver: 9,
            output_sst_li: vec![SstId(101)],
          },
          51,
        )
        .await,
      Err(CompactErr::ManifestVersionMismatch {
        expected: 8,
        actual: 7,
      })
    ));

    let st_after = sched.load_state().await.unwrap();
    let b_after = st_after.job_li.iter().find(|j| j.id == cb.id).unwrap();
    assert_eq!(b_after.manifest_ver, 7);
    assert_eq!(b_after.state, CompactionJobState::Compacted);
    assert_eq!(b_after.published_manifest_ver, None);
    assert_eq!(st_after.watermark, wm);

    // Advance manifest to 9 and replay A's original 7->8 proof 3 times.
    sched.advance_manifest_ver(9).unwrap();
    let ver_before = sched.load_state().await.unwrap().version;
    for ts in [70, 71, 72] {
      let replayed = sched.commit_job(proof_a.clone(), ts).await.unwrap();
      assert_eq!(replayed, committed_a);
    }
    assert_eq!(sched.load_state().await.unwrap().version, ver_before);
  });
}

#[test]
fn if104_catchup_commit_after_plan_jobs_preserves_fence() {
  drive(async {
    let sched = MockCompactScheduler::new(Epoch(1), 7, 100);
    let f7 = fence(1, 7, 100);
    let job_p = sched
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, f7, 10)
      .await
      .unwrap();
    let cp = sched.claim_job("w-p", 20).await.unwrap().unwrap();
    sched
      .mark_compacted(cp.id, "w-p", cp.epoch, vec![SstId(20)], 30)
      .await
      .unwrap();

    // Subsequent plan_jobs(8) advances coordinator fence while job_p is still Compacted.
    let f8 = fence(1, 8, 100);
    let _job_q = sched
      .plan_jobs(ShardId::new(1), vec![SstId(2)], 1, f8, 40)
      .await
      .unwrap();

    let proof_p = PublishedManifestProof {
      shard: ShardId::new(1),
      job_id: job_p.id,
      job_epoch: cp.epoch,
      base_manifest_ver: 7,
      published_manifest_ver: 8,
      output_sst_li: vec![SstId(20)],
    };
    let caught_up = sched.commit_job(proof_p.clone(), 50).await.unwrap();
    assert_eq!(caught_up.state, CompactionJobState::Committed);
    assert_eq!(caught_up.manifest_ver, 7);
    assert_eq!(caught_up.published_manifest_ver, Some(8));
    assert_eq!(
      sched
        .load_state()
        .await
        .unwrap()
        .manifest_fence
        .manifest_ver,
      8
    );

    // Idempotent replay succeeds without bumping version.
    let ver_before = sched.load_state().await.unwrap().version;
    assert_eq!(sched.commit_job(proof_p, 55).await.unwrap(), caught_up);
    assert_eq!(sched.load_state().await.unwrap().version, ver_before);

    // Fault injection via unavailable_msg must fence load_state as well as mutating calls.
    sched.set_fault(MockCompactFault {
      unavailable_msg: Some("mock store offline".into()),
      ..MockCompactFault::default()
    });
    assert!(matches!(
      sched.load_state().await,
      Err(CompactErr::Unavailable(ref msg)) if msg.as_ref() == "mock store offline"
    ));
    sched.set_fault(MockCompactFault::default());
    assert_eq!(sched.load_state().await.unwrap().version, ver_before);
  });
}

#[test]
fn queue_claim_stale_reclaim_and_committed_version_conflict_stay_consistent_after_history() {
  drive(async {
    let sched = MockCompactScheduler::new(Epoch(1), 1, 1);
    for idx in 0..2_000_u64 {
      let mv = idx + 1;
      let job = sched
        .plan_jobs(
          ShardId::new(1),
          vec![SstId(idx + 1)],
          1,
          fence(1, mv, mv),
          idx * 10,
        )
        .await
        .unwrap();
      let claimed = sched
        .claim_job("w-hist", idx * 10 + 1)
        .await
        .unwrap()
        .unwrap();
      assert_eq!(claimed.id, job.id);
      sched
        .mark_compacted(
          claimed.id,
          "w-hist",
          claimed.epoch,
          vec![SstId(100_000 + idx)],
          idx * 10 + 2,
        )
        .await
        .unwrap();
      sched
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: claimed.id,
            job_epoch: claimed.epoch,
            base_manifest_ver: mv,
            published_manifest_ver: mv + 1,
            output_sst_li: vec![SstId(100_000 + idx)],
          },
          idx * 10 + 3,
        )
        .await
        .unwrap();
    }

    assert!(sched.claim_job("w-idle", 200_000).await.unwrap().is_none());
    assert!(
      sched
        .reclaim_stale_jobs(200_000, 100)
        .await
        .unwrap()
        .is_empty()
    );

    // Catchup job sharing an already-committed base_manifest_ver (e.g. 500) must be rejected.
    let conflict_base = sched
      .plan_jobs(
        ShardId::new(2),
        vec![SstId(800_001)],
        1,
        fence(1, 2_001, 20_000),
        200_001,
      )
      .await
      .unwrap();
    let claimed_conflict = sched
      .claim_job("w-conflict", 200_002)
      .await
      .unwrap()
      .unwrap();
    sched
      .mark_compacted(
        claimed_conflict.id,
        "w-conflict",
        claimed_conflict.epoch,
        vec![SstId(800_002)],
        200_003,
      )
      .await
      .unwrap();
    // Advance manifest_ver so `conflict_base` becomes catchup; first verify non-advancing check runs first.
    sched.advance_manifest_ver(2_005).unwrap();
    let err_non_adv = sched
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(2),
          job_id: conflict_base.id,
          job_epoch: claimed_conflict.epoch,
          base_manifest_ver: 2_001,
          published_manifest_ver: 2_000,
          output_sst_li: vec![SstId(800_002)],
        },
        200_004,
      )
      .await;
    assert!(matches!(err_non_adv, Err(CompactErr::InvalidInput(_))));

    // Commit another job claiming published version 2_006, advance manifest, then catchup onto 2_006 must fail.
    let occ = sched
      .plan_jobs(
        ShardId::new(2),
        vec![SstId(800_003)],
        1,
        fence(1, 2_005, 20_005),
        200_005,
      )
      .await
      .unwrap();
    let occ_claimed = sched.claim_job("w-occ", 200_006).await.unwrap().unwrap();
    sched
      .mark_compacted(
        occ_claimed.id,
        "w-occ",
        occ_claimed.epoch,
        vec![SstId(800_004)],
        200_007,
      )
      .await
      .unwrap();
    sched
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(2),
          job_id: occ.id,
          job_epoch: occ_claimed.epoch,
          base_manifest_ver: 2_005,
          published_manifest_ver: 2_006,
          output_sst_li: vec![SstId(800_004)],
        },
        200_008,
      )
      .await
      .unwrap();
    sched.advance_manifest_ver(2_008).unwrap();
    let err_pub = sched
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(2),
          job_id: conflict_base.id,
          job_epoch: claimed_conflict.epoch,
          base_manifest_ver: 2_001,
          published_manifest_ver: 2_006,
          output_sst_li: vec![SstId(800_002)],
        },
        200_009,
      )
      .await;
    assert!(matches!(
      err_pub,
      Err(CompactErr::ManifestVersionMismatch { .. })
    ));

    let fresh = sched
      .plan_jobs(
        ShardId::new(2),
        vec![SstId(900_001)],
        1,
        fence(1, 2_008, 20_010),
        200_010,
      )
      .await
      .unwrap();
    let claimed_fresh = sched.claim_job("w-new", 200_020).await.unwrap().unwrap();
    assert_eq!(claimed_fresh.id, fresh.id);

    // Reclaim stale running job and re-claim via queue.
    let reclaimed = sched.reclaim_stale_jobs(201_000, 500).await.unwrap();
    assert_eq!(reclaimed, vec![fresh.id]);
    let reclaimed_claim = sched.claim_job("w-new-2", 201_010).await.unwrap().unwrap();
    assert_eq!(reclaimed_claim.id, fresh.id);
    assert!(reclaimed_claim.epoch > claimed_fresh.epoch);
  });
}

#[test]
fn r5l3_01_catchup_below_gc_watermark_and_validation_order() {
  drive(async {
    let sched = MockCompactScheduler::new(Epoch(1), 1, 0);
    let job_a = sched
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence(1, 1, 10), 10)
      .await
      .unwrap();
    let ca = sched.claim_job("w-a", 20).await.unwrap().unwrap();
    assert_eq!(ca.id, job_a.id);
    sched
      .mark_compacted(ca.id, "w-a", ca.epoch, vec![SstId(2)], 30)
      .await
      .unwrap();

    sched.advance_manifest_ver(10).unwrap();
    sched
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 100,
        min_manifest_ver: 5,
      })
      .await
      .unwrap();

    // Exact R5L3_01 minimal counterexample: base=1, pub=2 < min_manifest_ver=5 must fail with ManifestVersionMismatch { expected: 10, actual: 1 }.
    assert!(matches!(
      sched
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: ca.id,
            job_epoch: ca.epoch,
            base_manifest_ver: 1,
            published_manifest_ver: 2,
            output_sst_li: vec![SstId(2)],
          },
          40,
        )
        .await,
      Err(CompactErr::ManifestVersionMismatch {
        expected: 10,
        actual: 1,
      })
    ));

    // Stale base=1 with non-advancing pub=1 must return InvalidInput before catch-up checks.
    assert!(matches!(
      sched
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: ca.id,
            job_epoch: ca.epoch,
            base_manifest_ver: 1,
            published_manifest_ver: 1,
            output_sst_li: vec![SstId(2)],
          },
          41,
        )
        .await,
      Err(CompactErr::InvalidInput(_))
    ));
  });
}

#[test]
fn if241_reclaim_preserves_submission_order() {
  drive(async {
    let sched = MockCompactScheduler::new(Epoch(1), 5, 100);
    conformance::verify_reclaim_order(&sched).await.unwrap();
  });
}
