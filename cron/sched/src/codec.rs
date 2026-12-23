//! R03 `CronJobRow` / `CronRunRow` row codecs, action serialization, and error mapping.

use std::{
  borrow::Cow,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_rel_sys::{
  CRON_JOB_SCHEMA, CRON_RUN_FAILED, CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED,
  CronJobRow, CronRunRow,
};
use anydb_spi_cron::{
  CronAction, CronErr, CronJobMeta, CronResult, CronRunRecord, CronRunStatus,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelErr, RelRow, SpiRowCodec, TableMeta, TableSchema,
};
use anydb_spi_type::{
  DatabaseId, JobId, OrgId, RowCodec, RowRef, RowScratch, SchemaId, SchemaVer, TenantId,
};
use anydb_store::KvRelEngine;
use cron_tick::CronExpr;

pub(crate) fn now_ms() -> u64 {
  match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(dur) => dur
      .as_secs()
      .saturating_mul(1000)
      .saturating_add(u64::from(dur.subsec_millis())),
    Err(_) => 0,
  }
}

fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DatabaseId::new(0),
    schema_id: SchemaId::new(0),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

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
  let ts = now_ms();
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
    node_id: row.node_id,
    claim_gen: row.claim_gen,
    err_msg: row.err_msg.map(String::into_boxed_str),
  })
}

pub(crate) fn decode_row_bytes<R: RelRow>(raw: &[u8]) -> CronResult<R> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], &mut scratch)
    .map_err(|err| CronErr::Store(err.to_string().into()))?;
  let mut col_id_li = Vec::with_capacity(decoded.len());
  let mut datum_li = Vec::with_capacity(decoded.len());
  for (col_id, datum) in decoded.iter() {
    col_id_li.push(col_id);
    datum_li.push(datum);
  }
  let row_ref = RowRef::new(&col_id_li, &datum_li);
  R::decode(&row_ref).map_err(|err| CronErr::Store(err.to_string().into()))
}

pub(crate) fn map_rel_err(err: RelErr) -> CronErr {
  match err {
    RelErr::Kv(ref kv_err) if matches!(kv_err.as_ref(), KvErr::StaleEpoch { .. }) => {
      CronErr::EpochFenced
    }
    other => CronErr::Store(other.to_string().into()),
  }
}

pub(crate) fn map_kv_err(err: KvErr) -> CronErr {
  match err {
    KvErr::StaleEpoch { .. } => CronErr::EpochFenced,
    other => CronErr::Store(other.to_string().into()),
  }
}

pub(crate) fn is_claim_conflict(err: &RelErr) -> bool {
  matches!(
    err,
    RelErr::Kv(kv_err) if matches!(kv_err.as_ref(), KvErr::Conflict | KvErr::KeyLocked)
  )
}

/// Validates a `CronJobRow` before a `ControlledDirect` DML mutation inside `RelTxn`.
pub fn validate_cron_job_row(row: &CronJobRow) -> CronResult<CronJobMeta> {
  if row.name.trim().is_empty() {
    return Err(CronErr::Store(Box::from("cron job name cannot be empty")));
  }
  CronExpr::parse(&row.expr)
    .map_err(|err| CronErr::Store(format!("invalid cron expression: {err}").into()))?;
  row_to_job(row.clone())
}
