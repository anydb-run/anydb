//! R03 `CronJobRow` / `CronRunRow` row codecs, action serialization, and error mapping.

use std::time::{SystemTime, UNIX_EPOCH};

use anydb_rel_sys::{
  CRON_JOB_SCHEMA, CRON_RUN_FAILED, CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED,
  CronJobRow, CronRunRow, schema_to_table_meta,
};
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunRecord, CronRunStatus,
  validate_cron_job_spec,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{RelErr, RelRow, decode_static_row_with};
use anydb_spi_type::{JobId, NodeId, RowScratch, TenantId};
use anydb_store::KvRelEngine;

pub(crate) fn build_rel_engine<S: KvStore + Clone>(store: S) -> KvRelEngine<S> {
  let rel = KvRelEngine::new(store);
  rel.register_static_table(&CRON_JOB_SCHEMA);
  rel.register_table(schema_to_table_meta(&CRON_JOB_SCHEMA));
  rel.register_static_table(&CRON_RUN_SCHEMA);
  rel.register_table(schema_to_table_meta(&CRON_RUN_SCHEMA));
  rel
}

#[derive(Debug, icode::Encode, icode::Decode)]
enum WireAction {
  DbCmd { db_name: String, cmd: String },
  WorkerFn { target: String, payload: Vec<u8> },
}

impl From<&CronAction> for WireAction {
  fn from(action: &CronAction) -> Self {
    match action {
      CronAction::DbCmd { db_name, cmd } => Self::DbCmd {
        db_name: db_name.as_ref().to_owned(),
        cmd: cmd.as_ref().to_owned(),
      },
      CronAction::WorkerFn { target, payload } => Self::WorkerFn {
        target: target.as_ref().to_owned(),
        payload: payload.clone(),
      },
    }
  }
}

impl From<WireAction> for CronAction {
  fn from(wire: WireAction) -> Self {
    match wire {
      WireAction::DbCmd { db_name, cmd } => Self::DbCmd {
        db_name: db_name.into_boxed_str(),
        cmd: cmd.into_boxed_str(),
      },
      WireAction::WorkerFn { target, payload } => Self::WorkerFn {
        target: target.into_boxed_str(),
        payload,
      },
    }
  }
}

fn encode_action(action: &CronAction) -> Vec<u8> {
  icode::encode(&WireAction::from(action))
}

fn decode_action(raw: &[u8]) -> CronResult<CronAction> {
  let wire: WireAction =
    icode::decode(raw).map_err(|e| CronErr::Store(format!("invalid cron action: {e}").into()))?;
  Ok(CronAction::from(wire))
}

pub(crate) fn job_to_row(
  job: &CronJobMeta,
  existing: Option<&CronJobRow>,
  owner_epoch: u64,
) -> CronJobRow {
  let ts = match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(dur) => dur
      .as_secs()
      .saturating_mul(1000)
      .saturating_add(u64::from(dur.subsec_millis())),
    Err(_) => 0,
  };
  CronJobRow {
    job_id: job.job_id.get(),
    tenant_id: job.tenant_id.get(),
    name: job.name.as_ref().to_owned(),
    expr: job.expr.as_ref().to_owned(),
    tz_offset_sec: job.tz_offset_sec,
    action: encode_action(&job.action),
    enabled: job.enabled,
    next_fire_sec: job.next_fire_sec,
    owner_epoch: existing.map_or(owner_epoch, |old| old.owner_epoch.max(owner_epoch)),
    lease_until_ms: existing.map_or(0, |old| old.lease_until_ms),
    created_ms: existing.map_or(ts, |old| old.created_ms),
    updated_ms: ts,
  }
}

pub(crate) fn row_to_job(row: CronJobRow) -> CronResult<CronJobMeta> {
  let job_id =
    JobId::new(row.job_id).ok_or_else(|| CronErr::Store(Box::from("zero job_id in store")))?;
  let tenant_id = TenantId::new(row.tenant_id)
    .ok_or_else(|| CronErr::Store(Box::from("zero tenant_id in store")))?;
  let action = decode_action(&row.action)?;
  Ok(CronJobMeta {
    job_id,
    tenant_id,
    name: row.name.into_boxed_str(),
    expr: row.expr.into_boxed_str(),
    tz_offset_sec: row.tz_offset_sec,
    action,
    enabled: row.enabled,
    next_fire_sec: row.next_fire_sec,
  })
}

pub(crate) fn row_to_run(row: CronRunRow) -> CronResult<CronRunRecord> {
  let job_id =
    JobId::new(row.job_id).ok_or_else(|| CronErr::Store(Box::from("zero job_id in run")))?;
  let tenant_id = TenantId::new(row.tenant_id)
    .ok_or_else(|| CronErr::Store(Box::from("zero tenant_id in run")))?;
  let status = match row.state {
    CRON_RUN_RUNNING => CronRunStatus::Running,
    CRON_RUN_SUCCEEDED => CronRunStatus::Succeeded,
    CRON_RUN_FAILED => CronRunStatus::Failed,
    _ if row.ok => CronRunStatus::Succeeded,
    _ => CronRunStatus::Failed,
  };
  Ok(CronRunRecord {
    job_id,
    tenant_id,
    fire_sec: row.fire_sec,
    finished_sec: row.finished_sec,
    status,
    attempt: row.attempt.max(1),
    node_id: NodeId::new(row.node_id),
    claim_gen: row.claim_gen,
    err_msg: row.err_msg.map(String::into_boxed_str),
  })
}

pub(crate) fn decode_row_bytes<R: RelRow>(raw: &[u8]) -> CronResult<R> {
  let mut scratch = RowScratch::new();
  decode_static_row_with::<R>(raw, &mut scratch)
    .map_err(|err| CronErr::Store(err.to_string().into()))
}

pub(crate) fn map_rel_err(err: RelErr) -> CronErr {
  match err {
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

/// Validates a `CronJobRow` before a `ControlledDirect` DML mutation inside `RelTxn`.
pub fn validate_cron_job_row(row: &CronJobRow) -> CronResult<CronJobMeta> {
  let _ = validate_cron_job_spec(row.job_id, row.tenant_id, &row.name, &row.expr)?;
  row_to_job(row.clone())
}

/// Computes the next `CronRunRow` state for `claim_due`, isolating orphaned runs from prior
/// deleted job instances while preserving same-job lease takeover semantics.
pub(crate) fn next_claim_run_row(
  req: &CronClaimReq,
  job_row: &mut CronJobRow,
  existing_run: Option<CronRunRow>,
  lease_until_ms: u64,
) -> Option<(u64, u32, CronRunRow)> {
  if let Some(mut run_row) = existing_run {
    let is_orphan = (run_row.state == CRON_RUN_RUNNING && run_row.ok)
      || (run_row.state == CRON_RUN_FAILED && run_row.err_msg.as_deref() == Some("job removed"));
    if is_orphan {
      if !job_row.enabled || job_row.next_fire_sec != req.fire_sec {
        return None;
      }
      let next_gen = run_row.claim_gen.saturating_add(1);
      job_row.next_fire_sec = req.next_fire_sec;
      run_row.node_id = req.owner_node.get();
      run_row.state = CRON_RUN_RUNNING;
      run_row.claim_gen = next_gen;
      run_row.lease_until_ms = lease_until_ms;
      run_row.attempt = 1;
      run_row.finished_sec = 0;
      run_row.ok = false;
      run_row.err_msg = None;
      return Some((next_gen, 1, run_row));
    }
    if run_row.state != CRON_RUN_RUNNING || run_row.lease_until_ms > req.now_ms {
      return None;
    }
    let next_gen = run_row.claim_gen.saturating_add(1);
    let next_attempt = run_row.attempt.saturating_add(1);
    run_row.node_id = req.owner_node.get();
    run_row.state = CRON_RUN_RUNNING;
    run_row.claim_gen = next_gen;
    run_row.lease_until_ms = lease_until_ms;
    run_row.attempt = next_attempt;
    run_row.finished_sec = 0;
    run_row.ok = false;
    run_row.err_msg = None;
    if job_row.enabled && job_row.next_fire_sec == req.fire_sec {
      job_row.next_fire_sec = req.next_fire_sec;
    }
    return Some((next_gen, next_attempt, run_row));
  }
  if !job_row.enabled || job_row.next_fire_sec != req.fire_sec {
    return None;
  }
  job_row.next_fire_sec = req.next_fire_sec;
  let run_row = CronRunRow {
    job_id: req.job_id.get(),
    fire_sec: req.fire_sec,
    tenant_id: req.tenant_id.get(),
    node_id: req.owner_node.get(),
    state: CRON_RUN_RUNNING,
    claim_gen: 1,
    lease_until_ms,
    attempt: 1,
    finished_sec: 0,
    ok: false,
    err_msg: None,
  };
  Some((1, 1, run_row))
}
