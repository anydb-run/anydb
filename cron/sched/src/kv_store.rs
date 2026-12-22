//! `KvStore`-backed shard-local cron metadata and ordered due-time index.

use std::str;

use anydb_spi_cron::{
  CronAction, CronErr, CronJobMeta, CronResult, CronRunRecord, CronRunStatus, CronStore,
};
use anydb_spi_kv::{KeyRange, KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{Epoch, JobId, TenantId};
use serde::{Deserialize, Serialize};

const JOB_PREFIX: &str = "cron/job/";
const DUE_PREFIX: &str = "cron/due/";
const RUN_PREFIX: &str = "cron/run/";
const ID_PREFIX: &str = "cron/id/";

#[derive(Debug, Serialize, Deserialize)]
struct SerAction {
  kind: u8,
  db_name: String,
  cmd: String,
  target: String,
  payload: Vec<u8>,
}

impl From<&CronAction> for SerAction {
  fn from(a: &CronAction) -> Self {
    match a {
      CronAction::DbCmd { db_name, cmd } => Self {
        kind: 0,
        db_name: db_name.as_ref().to_owned(),
        cmd: cmd.as_ref().to_owned(),
        target: String::new(),
        payload: Vec::new(),
      },
      CronAction::WorkerFn { target, payload } => Self {
        kind: 1,
        db_name: String::new(),
        cmd: String::new(),
        target: target.as_ref().to_owned(),
        payload: payload.clone(),
      },
    }
  }
}

impl SerAction {
  fn into_action(self) -> CronAction {
    if self.kind == 1 {
      CronAction::WorkerFn {
        target: self.target.into_boxed_str(),
        payload: self.payload,
      }
    } else {
      CronAction::DbCmd {
        db_name: self.db_name.into_boxed_str(),
        cmd: self.cmd.into_boxed_str(),
      }
    }
  }
}

#[derive(Debug, Serialize, Deserialize)]
struct SerJob {
  job_id: u64,
  tenant_id: u64,
  name: String,
  expr: String,
  tz_offset_sec: i32,
  action: SerAction,
  enabled: bool,
  next_fire_sec: i64,
}

impl From<&CronJobMeta> for SerJob {
  fn from(j: &CronJobMeta) -> Self {
    Self {
      job_id: j.job_id.get(),
      tenant_id: j.tenant_id.get(),
      name: j.name.as_ref().to_owned(),
      expr: j.expr.as_ref().to_owned(),
      tz_offset_sec: j.tz_offset_sec,
      action: SerAction::from(&j.action),
      enabled: j.enabled,
      next_fire_sec: j.next_fire_sec,
    }
  }
}

impl SerJob {
  fn into_meta(self) -> CronResult<CronJobMeta> {
    let job_id =
      JobId::new(self.job_id).ok_or_else(|| CronErr::Store(Box::from("zero job_id in store")))?;
    let tenant_id = TenantId::new(self.tenant_id)
      .ok_or_else(|| CronErr::Store(Box::from("zero tenant_id in store")))?;
    Ok(CronJobMeta {
      job_id,
      tenant_id,
      name: self.name.into_boxed_str(),
      expr: self.expr.into_boxed_str(),
      tz_offset_sec: self.tz_offset_sec,
      action: self.action.into_action(),
      enabled: self.enabled,
      next_fire_sec: self.next_fire_sec,
    })
  }
}

#[derive(Debug, Serialize, Deserialize)]
struct SerRun {
  job_id: u64,
  tenant_id: u64,
  fire_sec: i64,
  finished_sec: i64,
  ok: bool,
  err_msg: Option<String>,
}

/// Ordered unsigned representation of signed Unix seconds for lexicographic KV scan.
#[inline]
const fn order_sec(sec: i64) -> u64 {
  (sec as u64) ^ (1_u64 << 63)
}

fn job_key(tenant_id: u64, job_id: u64) -> Vec<u8> {
  format!("{JOB_PREFIX}{tenant_id:020}/{job_id:020}").into_bytes()
}

fn job_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  format!("{JOB_PREFIX}{tenant_id:020}/").into_bytes()
}

fn job_tenant_end(tenant_id: u64) -> Vec<u8> {
  format!("{JOB_PREFIX}{tenant_id:020}0").into_bytes()
}

fn id_key(job_id: u64) -> Vec<u8> {
  format!("{ID_PREFIX}{job_id:020}").into_bytes()
}

fn due_key(fire_sec: i64, job_id: u64) -> Vec<u8> {
  format!("{DUE_PREFIX}{:020}/{job_id:020}", order_sec(fire_sec)).into_bytes()
}

fn due_end_key(now_sec: i64) -> Vec<u8> {
  let bound = order_sec(now_sec).saturating_add(1);
  format!("{DUE_PREFIX}{bound:020}/").into_bytes()
}

fn run_key(job_id: u64, fire_sec: i64) -> Vec<u8> {
  format!("{RUN_PREFIX}{job_id:020}/{:020}", order_sec(fire_sec)).into_bytes()
}

fn run_prefix(job_id: u64) -> Vec<u8> {
  format!("{RUN_PREFIX}{job_id:020}/").into_bytes()
}

fn run_end(job_id: u64) -> Vec<u8> {
  format!("{RUN_PREFIX}{job_id:020}0").into_bytes()
}

fn encode_job(job: &CronJobMeta) -> CronResult<Vec<u8>> {
  sonic_rs::to_vec(&SerJob::from(job)).map_err(|e| CronErr::Store(e.to_string().into()))
}

fn decode_job(raw: &[u8]) -> CronResult<CronJobMeta> {
  let ser: SerJob = sonic_rs::from_slice(raw).map_err(|e| CronErr::Store(e.to_string().into()))?;
  ser.into_meta()
}

fn map_kv_err(err: KvErr) -> CronErr {
  match err {
    KvErr::StaleEpoch { .. } => CronErr::EpochFenced,
    other => CronErr::Store(other.to_string().into()),
  }
}

/// Shard-local [`CronStore`] persisting jobs and ordered due-time index in `KvStore`.
#[derive(Clone)]
pub struct KvCronStore<S> {
  store: S,
}

impl<S: KvStore> KvCronStore<S> {
  /// Wraps a shard `KvStore` handle.
  pub fn new(store: S) -> Self {
    Self { store }
  }

  /// Exposes the authoritative store epoch.
  pub fn epoch(&self) -> u64 {
    self.store.epoch().get()
  }
}

impl<S: KvStore> CronStore for KvCronStore<S> {
  async fn upsert_job(&self, job: CronJobMeta) -> CronResult<()> {
    let existing = self.get_job(job.tenant_id, job.job_id).await?;
    let mut item_li = Vec::with_capacity(4);
    if let Some(old) = existing {
      item_li.push(WriteItem {
        key: due_key(old.next_fire_sec, old.job_id.get()),
        op: WriteOp::Delete,
        cond: WriteCond::None,
      });
    }
    let val = encode_job(&job)?;
    item_li.push(WriteItem {
      key: job_key(job.tenant_id.get(), job.job_id.get()),
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    });
    item_li.push(WriteItem {
      key: id_key(job.job_id.get()),
      op: WriteOp::Put(job.tenant_id.get().to_be_bytes().to_vec()),
      cond: WriteCond::None,
    });
    if job.enabled {
      item_li.push(WriteItem {
        key: due_key(job.next_fire_sec, job.job_id.get()),
        op: WriteOp::Put(job.tenant_id.get().to_be_bytes().to_vec()),
        cond: WriteCond::None,
      });
    }
    self
      .store
      .write_batch(&item_li, None)
      .await
      .map(|_| ())
      .map_err(map_kv_err)
  }

  async fn remove_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    let Some(old) = self.get_job(tenant_id, job_id).await? else {
      return Ok(false);
    };
    let item_li = [
      WriteItem {
        key: job_key(tenant_id.get(), job_id.get()),
        op: WriteOp::Delete,
        cond: WriteCond::None,
      },
      WriteItem {
        key: id_key(job_id.get()),
        op: WriteOp::Delete,
        cond: WriteCond::None,
      },
      WriteItem {
        key: due_key(old.next_fire_sec, job_id.get()),
        op: WriteOp::Delete,
        cond: WriteCond::None,
      },
    ];
    self
      .store
      .write_batch(&item_li, None)
      .await
      .map(|_| true)
      .map_err(map_kv_err)
  }

  async fn get_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<Option<CronJobMeta>> {
    let key = job_key(tenant_id.get(), job_id.get());
    let Some(raw) = self.store.get(&key, None, None).await.map_err(map_kv_err)? else {
      return Ok(None);
    };
    Ok(Some(decode_job(&raw)?))
  }

  async fn list_jobs(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    let range = KeyRange::forward(
      job_tenant_prefix(tenant_id.get()),
      job_tenant_end(tenant_id.get()),
      1024,
    );
    let pair_li = self
      .store
      .scan(&range, None, None)
      .await
      .map_err(map_kv_err)?;
    let mut out = Vec::with_capacity(pair_li.len());
    for pair in pair_li {
      out.push(decode_job(&pair.val)?);
    }
    Ok(out)
  }

  async fn poll_due(&self, now_sec: i64, limit: usize) -> CronResult<Vec<CronJobMeta>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let range = KeyRange::forward(DUE_PREFIX.as_bytes(), due_end_key(now_sec), limit);
    let pair_li = self
      .store
      .scan(&range, None, None)
      .await
      .map_err(map_kv_err)?;
    let mut out = Vec::with_capacity(pair_li.len());
    for pair in pair_li {
      let Some(job_id) = parse_due_job_id(&pair.key).and_then(JobId::new) else {
        continue;
      };
      if pair.val.len() != 8 {
        continue;
      }
      let mut bytes = [0_u8; 8];
      bytes.copy_from_slice(&pair.val);
      let Some(tenant_id) = TenantId::new(u64::from_be_bytes(bytes)) else {
        continue;
      };
      if let Some(job) = self.get_job(tenant_id, job_id).await?
        && job.enabled
      {
        out.push(job);
      }
    }
    Ok(out)
  }

  async fn advance_schedule(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    old_fire_sec: i64,
    next_fire_sec: i64,
    owner_epoch: Epoch,
  ) -> CronResult<()> {
    // Deposed shard owners must be rejected strictly before writing.
    if self.store.epoch() != owner_epoch {
      return Err(CronErr::EpochFenced);
    }
    let Some(mut job) = self.get_job(tenant_id, job_id).await? else {
      return Err(CronErr::JobNotFound);
    };
    if job.next_fire_sec != old_fire_sec {
      return Err(CronErr::EpochFenced);
    }
    job.next_fire_sec = next_fire_sec;
    let val = encode_job(&job)?;
    let item_li = [
      WriteItem {
        key: due_key(old_fire_sec, job_id.get()),
        op: WriteOp::Delete,
        cond: WriteCond::EpochAtLeast(owner_epoch),
      },
      WriteItem {
        key: job_key(tenant_id.get(), job_id.get()),
        op: WriteOp::Put(val),
        cond: WriteCond::EpochAtLeast(owner_epoch),
      },
      WriteItem {
        key: due_key(next_fire_sec, job_id.get()),
        op: WriteOp::Put(tenant_id.get().to_be_bytes().to_vec()),
        cond: WriteCond::EpochAtLeast(owner_epoch),
      },
    ];
    self
      .store
      .write_batch(&item_li, None)
      .await
      .map(|_| ())
      .map_err(map_kv_err)
  }

  async fn record_run(&self, rec: CronRunRecord) -> CronResult<()> {
    let ser = SerRun {
      job_id: rec.job_id.get(),
      tenant_id: rec.tenant_id.get(),
      fire_sec: rec.fire_sec,
      finished_sec: rec.finished_sec,
      ok: rec.status == CronRunStatus::Succeeded,
      err_msg: rec.err_msg.map(|s| s.into_string()),
    };
    let val = sonic_rs::to_vec(&ser).map_err(|e| CronErr::Store(e.to_string().into()))?;
    let item = WriteItem {
      key: run_key(rec.job_id.get(), rec.fire_sec),
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    };
    self
      .store
      .write_batch(&[item], None)
      .await
      .map(|_| ())
      .map_err(map_kv_err)
  }

  async fn list_runs(&self, job_id: JobId, limit: usize) -> CronResult<Vec<CronRunRecord>> {
    let range = KeyRange::reverse(run_prefix(job_id.get()), run_end(job_id.get()), limit);
    let pair_li = self
      .store
      .scan(&range, None, None)
      .await
      .map_err(map_kv_err)?;
    let mut out = Vec::with_capacity(pair_li.len());
    for pair in pair_li {
      let ser: SerRun =
        sonic_rs::from_slice(&pair.val).map_err(|e| CronErr::Store(e.to_string().into()))?;
      let job_id =
        JobId::new(ser.job_id).ok_or_else(|| CronErr::Store(Box::from("zero job_id in run")))?;
      let tenant_id = TenantId::new(ser.tenant_id)
        .ok_or_else(|| CronErr::Store(Box::from("zero tenant_id in run")))?;
      out.push(CronRunRecord {
        job_id,
        tenant_id,
        fire_sec: ser.fire_sec,
        finished_sec: ser.finished_sec,
        status: if ser.ok {
          CronRunStatus::Succeeded
        } else {
          CronRunStatus::Failed
        },
        err_msg: ser.err_msg.map(String::into_boxed_str),
      });
    }
    Ok(out)
  }
}

fn parse_due_job_id(key: &[u8]) -> Option<u64> {
  let s = str::from_utf8(key).ok()?;
  let rest = s.strip_prefix(DUE_PREFIX)?;
  let (_, id_str) = rest.split_once('/')?;
  id_str.parse::<u64>().ok()
}
