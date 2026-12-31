//! Trait-only async conformance checks for `anydb_spi_compact` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::result::Result as CoreResult;

use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactScheduler, CompactionJobState, CompactionManifestFence,
  GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_type::{Epoch, ShardId};

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

/// Verifies job fencing, claim/heartbeat/commit lifecycle, and monotonic GC watermarks.
pub async fn verify_compact_scheduler<S: CompactScheduler>(
  sched: &S,
  shard: ShardId,
  input_sst_li: Vec<SstId>,
  output_sst_li: Vec<SstId>,
  worker_id: &str,
) -> CoreResult<(), Box<str>> {
  let init = sched
    .load_state()
    .await
    .map_err(|err| format!("initial load_state failed: {err}"))?;
  let fence = init.manifest_fence;

  if init.epoch.0 > 0 {
    let bad_epoch = CompactionManifestFence {
      compactor_epoch: Epoch(init.epoch.0 - 1),
      ..fence
    };
    let res = sched
      .plan_jobs(shard, input_sst_li.clone(), 1, bad_epoch, 1)
      .await;
    check(
      matches!(res, Err(CompactErr::StaleEpoch { .. })),
      "plan_jobs accepted a stale epoch",
    )?;
  }

  if fence.min_l0_ulid_ms > 0 {
    let bad_ulid = CompactionManifestFence {
      min_l0_ulid_ms: fence.min_l0_ulid_ms - 1,
      ..fence
    };
    let res = sched
      .plan_jobs(shard, input_sst_li.clone(), 1, bad_ulid, 1)
      .await;
    check(
      matches!(res, Err(CompactErr::UlidRegression)),
      "plan_jobs accepted a ULID timestamp regression",
    )?;
  }

  let job = sched
    .plan_jobs(shard, input_sst_li.clone(), 1, fence, 10)
    .await
    .map_err(|err| format!("plan_jobs failed: {err}"))?;
  check(
    job.state == CompactionJobState::Submitted,
    "planned job did not start in Submitted state",
  )?;

  let claimed = sched
    .claim_job(worker_id, 20)
    .await
    .map_err(|err| format!("claim_job failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("claim_job returned None after plan_jobs"))?;
  check(
    claimed.epoch > job.epoch && claimed.state == CompactionJobState::Running,
    "claim_job did not bump epoch and transition to Running",
  )?;

  let progress = CompactProgress {
    job_id: claimed.id,
    processed_byte: 64,
    total_byte: 128,
    output_sst_li: output_sst_li.clone(),
    updated_ms: 30,
  };
  let stale_hb = sched
    .heartbeat_job(claimed.id, worker_id, job.epoch, progress.clone())
    .await;
  check(
    matches!(stale_hb, Err(CompactErr::StaleEpoch { .. })),
    "heartbeat_job accepted a stale epoch",
  )?;
  let _hb = sched
    .heartbeat_job(claimed.id, worker_id, claimed.epoch, progress)
    .await
    .map_err(|err| format!("heartbeat_job failed: {err}"))?;

  let compacted = sched
    .mark_compacted(
      claimed.id,
      worker_id,
      claimed.epoch,
      output_sst_li.clone(),
      40,
    )
    .await
    .map_err(|err| format!("mark_compacted failed: {err}"))?;
  check(
    compacted.state == CompactionJobState::Compacted,
    "mark_compacted did not set Compacted state",
  )?;

  let wrong_ver = fence.manifest_ver.saturating_add(99);
  let bad_proof = PublishedManifestProof {
    shard,
    job_id: claimed.id,
    job_epoch: claimed.epoch,
    base_manifest_ver: wrong_ver,
    published_manifest_ver: wrong_ver.saturating_add(1),
    output_sst_li: output_sst_li.clone(),
  };
  let bad_commit = sched.commit_job(bad_proof, 50).await;
  check(
    matches!(bad_commit, Err(CompactErr::ManifestVersionMismatch { .. })),
    "commit_job accepted a mismatched base manifest version",
  )?;

  let non_advancing = PublishedManifestProof {
    shard,
    job_id: claimed.id,
    job_epoch: claimed.epoch,
    base_manifest_ver: fence.manifest_ver,
    published_manifest_ver: fence.manifest_ver,
    output_sst_li: output_sst_li.clone(),
  };
  let non_adv_res = sched.commit_job(non_advancing, 50).await;
  check(
    matches!(non_adv_res, Err(CompactErr::InvalidInput(_))),
    "commit_job accepted a non-advancing published_manifest_ver",
  )?;

  let bad_sst_proof = PublishedManifestProof {
    shard,
    job_id: claimed.id,
    job_epoch: claimed.epoch,
    base_manifest_ver: fence.manifest_ver,
    published_manifest_ver: fence.manifest_ver.saturating_add(1),
    output_sst_li: Vec::new(),
  };
  let bad_sst_res = sched.commit_job(bad_sst_proof, 50).await;
  check(
    matches!(bad_sst_res, Err(CompactErr::InvalidInput(_))),
    "commit_job accepted mismatched output_sst_li proof",
  )?;

  let valid_proof = PublishedManifestProof {
    shard,
    job_id: claimed.id,
    job_epoch: claimed.epoch,
    base_manifest_ver: fence.manifest_ver,
    published_manifest_ver: fence.manifest_ver.saturating_add(1),
    output_sst_li: output_sst_li.clone(),
  };
  let committed = sched
    .commit_job(valid_proof.clone(), 50)
    .await
    .map_err(|err| format!("commit_job failed: {err}"))?;
  check(
    committed.state == CompactionJobState::Committed,
    "commit_job did not set Committed state",
  )?;
  check(
    committed.published_manifest_ver == Some(valid_proof.published_manifest_ver),
    "commit_job did not record published_manifest_ver",
  )?;

  let after_commit = sched
    .load_state()
    .await
    .map_err(|err| format!("post-commit load_state failed: {err}"))?;
  let replay = sched
    .commit_job(valid_proof.clone(), 60)
    .await
    .map_err(|err| format!("idempotent commit replay failed: {err}"))?;
  check(
    replay.published_manifest_ver == Some(valid_proof.published_manifest_ver),
    "idempotent replay altered published_manifest_ver",
  )?;
  let after_replay = sched
    .load_state()
    .await
    .map_err(|err| format!("post-replay load_state failed: {err}"))?;
  check(
    after_replay.version == after_commit.version
      && after_replay.manifest_fence.manifest_ver == after_commit.manifest_fence.manifest_ver,
    "idempotent replay mutated scheduler state version or manifest_ver",
  )?;

  let conflicting_proof = PublishedManifestProof {
    published_manifest_ver: valid_proof.published_manifest_ver.saturating_add(1),
    ..valid_proof
  };
  let conflict = sched.commit_job(conflicting_proof, 65).await;
  check(
    matches!(conflict, Err(CompactErr::ManifestVersionMismatch { .. })),
    "conflicting replay proof was not rejected",
  )?;

  let next_wm = GcWatermark {
    min_wal_seq: init.watermark.min_wal_seq.saturating_add(10),
    min_manifest_ver: init.watermark.min_manifest_ver.saturating_add(1),
  };
  let applied_wm = sched
    .update_gc_watermark(next_wm)
    .await
    .map_err(|err| format!("update_gc_watermark failed: {err}"))?;
  check(
    applied_wm == next_wm,
    "update_gc_watermark returned unexpected watermark",
  )?;

  if next_wm.min_wal_seq > 0 {
    let reg = sched
      .update_gc_watermark(GcWatermark {
        min_wal_seq: next_wm.min_wal_seq - 1,
        ..next_wm
      })
      .await;
    check(
      matches!(reg, Err(CompactErr::WatermarkRegression)),
      "update_gc_watermark accepted a WAL regression",
    )?;
  }

  let final_state = sched
    .load_state()
    .await
    .map_err(|err| format!("final load_state failed: {err}"))?;
  check(
    final_state.job_li.iter().any(|j| j.id == claimed.id),
    "final load_state missing committed job",
  )?;

  // Verify catch-up validation order (`published <= base` -> InvalidInput even on stale base)
  // and catch-up rejection below `watermark.min_manifest_ver` (`ManifestVersionMismatch`).
  let catchup_base_ver = final_state.manifest_fence.manifest_ver;
  let catchup_job = sched
    .plan_jobs(
      shard,
      input_sst_li.clone(),
      1,
      final_state.manifest_fence,
      70,
    )
    .await
    .map_err(|err| format!("catchup plan_jobs failed: {err}"))?;
  let catchup_claimed = sched
    .claim_job(worker_id, 71)
    .await
    .map_err(|err| format!("catchup claim_job failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("catchup claim_job returned None"))?;
  let _ = sched
    .mark_compacted(
      catchup_claimed.id,
      worker_id,
      catchup_claimed.epoch,
      output_sst_li.clone(),
      72,
    )
    .await
    .map_err(|err| format!("catchup mark_compacted failed: {err}"))?;
  let adv_ver = catchup_base_ver.saturating_add(3);
  let _ = sched
    .plan_jobs(
      shard,
      input_sst_li,
      1,
      CompactionManifestFence {
        manifest_ver: adv_ver,
        ..final_state.manifest_fence
      },
      73,
    )
    .await
    .map_err(|err| format!("advance fence plan_jobs failed: {err}"))?;

  let stale_non_advancing = PublishedManifestProof {
    shard,
    job_id: catchup_job.id,
    job_epoch: catchup_claimed.epoch,
    base_manifest_ver: catchup_base_ver,
    published_manifest_ver: catchup_base_ver,
    output_sst_li: output_sst_li.clone(),
  };
  let stale_non_adv_res = sched.commit_job(stale_non_advancing, 74).await;
  check(
    matches!(stale_non_adv_res, Err(CompactErr::InvalidInput(_))),
    "stale catchup with published_manifest_ver <= base_manifest_ver must return InvalidInput",
  )?;

  let wm_floor = catchup_base_ver.saturating_add(1);
  let _ = sched
    .update_gc_watermark(GcWatermark {
      min_wal_seq: final_state.watermark.min_wal_seq,
      min_manifest_ver: wm_floor.max(final_state.watermark.min_manifest_ver),
    })
    .await
    .map_err(|err| format!("catchup watermark advance failed: {err}"))?;
  let below_wm_proof = PublishedManifestProof {
    shard,
    job_id: catchup_job.id,
    job_epoch: catchup_claimed.epoch,
    base_manifest_ver: catchup_base_ver,
    published_manifest_ver: wm_floor,
    output_sst_li,
  };
  let below_wm_res = sched.commit_job(below_wm_proof, 75).await;
  check(
    matches!(
      below_wm_res,
      Err(CompactErr::ManifestVersionMismatch {
        expected,
        actual,
      }) if expected == adv_ver && actual == catchup_base_ver
    ),
    "catchup publish below watermark.min_manifest_ver must return ManifestVersionMismatch",
  )?;
  Ok(())
}

/// Checks original submission order and stale worker fencing on a fresh scheduler.
pub async fn verify_reclaim_order(sched: &impl CompactScheduler) -> CoreResult<(), Box<str>> {
  let fence = sched
    .load_state()
    .await
    .map_err(|e| e.to_string())?
    .manifest_fence;
  let shard = ShardId(9);
  let plan = |id| sched.plan_jobs(shard, vec![SstId(id)], 1, fence, 10);
  let first = plan(10).await.map_err(|e| e.to_string())?;
  let second = plan(11).await.map_err(|e| e.to_string())?;
  let third = plan(12).await.map_err(|e| e.to_string())?;
  let old = sched
    .claim_job("old", 20)
    .await
    .map_err(|e| e.to_string())?
    .ok_or("first claim missing")?;
  check(old.id == first.id, "equal-time submissions were reordered")?;
  let other = sched
    .claim_job("other", 21)
    .await
    .map_err(|e| e.to_string())?;
  check(
    other.is_some_and(|j| j.id == second.id),
    "second claim out of order",
  )?;
  // Reclaim in separate passes while a younger job is pending. Neither
  // pushing to the front nor appending to the back preserves this order.
  for (now, id) in [(520, first.id), (521, second.id)] {
    let reclaimed = sched
      .reclaim_stale_jobs(now, 500)
      .await
      .map_err(|e| e.to_string())?;
    check(reclaimed == [id], "wrong job reclaimed")?;
  }
  let repeated = sched
    .reclaim_stale_jobs(521, 500)
    .await
    .map_err(|e| e.to_string())?;
  check(repeated.is_empty(), "same job reclaimed twice")?;
  let new = sched
    .claim_job("new", 1001)
    .await
    .map_err(|e| e.to_string())?
    .ok_or("reclaimed job missing")?;
  check(
    new.id == first.id && new.epoch > old.epoch,
    "reclaimed job lost order or epoch",
  )?;
  let progress = CompactProgress {
    job_id: old.id,
    processed_byte: 1,
    total_byte: 1,
    output_sst_li: vec![SstId(13)],
    updated_ms: 1002,
  };
  check(
    matches!(
      sched
        .heartbeat_job(old.id, "old", old.epoch, progress)
        .await,
      Err(CompactErr::StaleEpoch { .. })
    ),
    "old worker heartbeat was not fenced",
  )?;
  let proof = PublishedManifestProof {
    shard,
    job_id: old.id,
    job_epoch: old.epoch,
    base_manifest_ver: fence.manifest_ver,
    published_manifest_ver: fence.manifest_ver + 1,
    output_sst_li: vec![SstId(13)],
  };
  check(
    matches!(
      sched.commit_job(proof, 1003).await,
      Err(CompactErr::StaleEpoch { .. })
    ),
    "old worker commit was not fenced",
  )?;
  for expected in [Some(second.id), Some(third.id), None] {
    let next = sched
      .claim_job("next", 1004)
      .await
      .map_err(|e| e.to_string())?;
    check(
      next.map(|j| j.id) == expected,
      "claim order changed after reclaim",
    )?;
  }
  Ok(())
}
