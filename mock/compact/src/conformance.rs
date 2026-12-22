//! Trait-only async conformance checks for `anydb_spi_compact` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::result::Result as CoreResult;

use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactScheduler, CompactionJobState, CompactionManifestFence,
  GcWatermark, SstId,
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
    .plan_jobs(shard, input_sst_li, 1, fence, 10)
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
    .mark_compacted(claimed.id, worker_id, claimed.epoch, output_sst_li, 40)
    .await
    .map_err(|err| format!("mark_compacted failed: {err}"))?;
  check(
    compacted.state == CompactionJobState::Compacted,
    "mark_compacted did not set Compacted state",
  )?;

  let wrong_ver = fence.manifest_ver.saturating_add(99);
  let bad_commit = sched
    .commit_job(claimed.id, claimed.epoch, wrong_ver, 50)
    .await;
  check(
    matches!(bad_commit, Err(CompactErr::ManifestVersionMismatch { .. })),
    "commit_job accepted a mismatched manifest version",
  )?;

  let committed = sched
    .commit_job(claimed.id, claimed.epoch, fence.manifest_ver, 50)
    .await
    .map_err(|err| format!("commit_job failed: {err}"))?;
  check(
    committed.state == CompactionJobState::Committed,
    "commit_job did not set Committed state",
  )?;

  let dup = sched
    .commit_job(claimed.id, claimed.epoch, fence.manifest_ver, 60)
    .await;
  check(
    matches!(dup, Err(CompactErr::DuplicateCommit)),
    "duplicate commit_job was not rejected",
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
  Ok(())
}
