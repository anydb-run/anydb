//! Scheduler-side task contract validation, error mapping, and claim state transitions.

use anydb_spi_cron::{CronClaimReq, CronErr, CronJobMeta, CronResult};
use anydb_spi_kv::KvErr;
use anydb_spi_rel::RelErr;
use cron_tick::CronExpr;

use crate::kv_rel::{JobRecord, RUN_STATE_ORPHANED, RUN_STATE_RUNNING, RunRecord};

/// Validates the schedule fields shared by write entry points and row decoding.
pub(crate) fn validate_schedule(expr: &str, tz_offset_sec: i32) -> CronResult<()> {
  CronExpr::validate_tz_offset(tz_offset_sec)?;
  CronExpr::parse(expr)?;
  Ok(())
}

/// Rejects a decoded task contract whose persisted schedule fields are corrupt.
pub(crate) fn check_job_contract(job: CronJobMeta) -> CronResult<CronJobMeta> {
  validate_schedule(&job.expr, job.tz_offset_sec)
    .map_err(|err| CronErr::Store(format!("corrupt cron_job row: {err}").into()))?;
  Ok(job)
}

pub(crate) fn map_rel_err(err: RelErr) -> CronErr {
  match err {
    RelErr::Serialization(_) => CronErr::EpochFenced,
    RelErr::Kv(ref kv_err) if matches!(kv_err.as_ref(), KvErr::StaleEpoch { .. }) => {
      CronErr::EpochFenced
    }
    RelErr::Kv(ref kv_err) if matches!(kv_err.as_ref(), KvErr::KeyLocked) => CronErr::KeyLocked,
    other => CronErr::Store(other.to_string().into()),
  }
}

pub(crate) fn map_kv_err(err: KvErr) -> CronErr {
  match err {
    KvErr::StaleEpoch { .. } => CronErr::EpochFenced,
    KvErr::KeyLocked => CronErr::KeyLocked,
    other => CronErr::Store(other.to_string().into()),
  }
}

pub(crate) fn is_claim_conflict(err: &RelErr) -> bool {
  matches!(
    err,
    RelErr::Kv(kv_err) if matches!(kv_err.as_ref(), KvErr::Conflict | KvErr::KeyLocked)
  )
}

/// Matches OCC / uniqueness lease conflicts while excluding retryable `KvErr::KeyLocked`.
pub(crate) fn is_lease_conflict(err: &RelErr) -> bool {
  if matches!(err, RelErr::Kv(kv) if matches!(kv.as_ref(), KvErr::KeyLocked)) {
    return false;
  }
  is_claim_conflict(err)
    || matches!(err, RelErr::AlreadyExists(_))
    || matches!(err, RelErr::Kv(kv) if matches!(kv.as_ref(), KvErr::AlreadyExists))
}

/// Matches unique-index and OCC conflicts that a same-name schedule/alter attempt may retry.
pub(crate) fn is_schedule_conflict(err: &RelErr) -> bool {
  matches!(err, RelErr::UniqueViolation { .. }) || is_lease_conflict(err)
}

/// Computes the next `RunRecord` state for `claim_due`, isolating orphaned runs from prior
/// deleted job instances while preserving same-job lease takeover semantics.
pub(crate) fn next_claim_run_row(
  req: &CronClaimReq,
  job_row: &mut JobRecord,
  existing_run: Option<RunRecord>,
  lease_until_ms: u64,
) -> CronResult<Option<RunRecord>> {
  let due = job_row.enabled && job_row.next_fire_sec == req.fire_sec;
  let (claim_gen, attempt) = match existing_run {
    Some(row) => {
      let attempt = match row.state {
        RUN_STATE_ORPHANED if due => 1,
        RUN_STATE_RUNNING if row.lease_until_ms <= req.now_ms => row.attempt.saturating_add(1),
        _ => return Ok(None),
      };
      (
        row
          .claim_gen
          .checked_add(1)
          .ok_or(CronErr::ClaimExhausted)?,
        attempt,
      )
    }
    None if due => (1, 1),
    None => return Ok(None),
  };
  if due {
    job_row.next_fire_sec = req.next_fire_sec;
  }
  Ok(Some(RunRecord {
    job_id: req.job_id.get(),
    fire_sec: req.fire_sec,
    tenant_id: req.tenant_id.get(),
    node_id: req.owner_node.get(),
    state: RUN_STATE_RUNNING,
    claim_gen,
    lease_until_ms,
    attempt,
    finished_sec: 0,
    err_msg: None,
    engine_kind: job_row.engine_kind,
    username: job_row.username.clone(),
    db_name: job_row.db_name.clone(),
    command: job_row.command.clone(),
    job_pid: 0,
    return_message: String::new(),
  }))
}
