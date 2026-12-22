//! `KvStore`-backed shard-local cron metadata and ordered binary due-time index (R03 layout).

use anydb_spi_cron::{
  CronAction, CronErr, CronJobMeta, CronResult, CronRunRecord, CronRunStatus, CronStore,
};
use anydb_spi_kv::{KeyRange, KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{Epoch, JobId, TenantId};

const SYS_NS_TAG: u8 = b's';
const TENANT_KEY_LEN: u16 = 8;
const ROW_TAG: u8 = b'r';
const INDEX_TAG: u8 = b'i';
const DUE_INDEX_ID: u16 = 1;
const GLOBAL_TENANT_ID: u64 = 0;
const CRON_JOB_TABLE_ID: u64 = sys_table_id::CRON_JOB.get();
const CRON_RUN_TABLE_ID: u64 = sys_table_id::CRON_RUN.get();

const PREFIX_HDR_LEN: usize = 1 + 2 + 8 + 8;
const JOB_KEY_LEN: usize = PREFIX_HDR_LEN + 1 + 8;
const DUE_PREFIX_LEN: usize = PREFIX_HDR_LEN + 1 + 2;
const DUE_KEY_LEN: usize = DUE_PREFIX_LEN + 8 + 8 + 8;
const RUN_PREFIX_LEN: usize = PREFIX_HDR_LEN + 1 + 8;
const RUN_KEY_LEN: usize = RUN_PREFIX_LEN + 8;

const DUE_TENANT_OFF: usize = DUE_PREFIX_LEN + 8;
const DUE_JOB_OFF: usize = DUE_TENANT_OFF + 8;

const CODEC_VER: u8 = 1;
const RUN_STATUS_SUCCEEDED: u8 = 0;
const RUN_STATUS_FAILED: u8 = 1;
const LIST_JOB_LIMIT: usize = 1024;

const DUE_PREFIX: [u8; DUE_PREFIX_LEN] = build_due_prefix(DUE_INDEX_ID);
const DUE_PREFIX_END: [u8; DUE_PREFIX_LEN] = build_due_prefix(DUE_INDEX_ID + 1);

const fn build_header(tenant_id: u64, table_id: u64) -> [u8; PREFIX_HDR_LEN] {
  let len_b = TENANT_KEY_LEN.to_be_bytes();
  let t_b = tenant_id.to_be_bytes();
  let tbl_b = table_id.to_be_bytes();
  [
    SYS_NS_TAG, len_b[0], len_b[1], t_b[0], t_b[1], t_b[2], t_b[3], t_b[4], t_b[5], t_b[6], t_b[7],
    tbl_b[0], tbl_b[1], tbl_b[2], tbl_b[3], tbl_b[4], tbl_b[5], tbl_b[6], tbl_b[7],
  ]
}

const fn build_due_prefix(index_id: u16) -> [u8; DUE_PREFIX_LEN] {
  let hdr = build_header(GLOBAL_TENANT_ID, CRON_JOB_TABLE_ID);
  let idx = index_id.to_be_bytes();
  [
    hdr[0], hdr[1], hdr[2], hdr[3], hdr[4], hdr[5], hdr[6], hdr[7], hdr[8], hdr[9], hdr[10],
    hdr[11], hdr[12], hdr[13], hdr[14], hdr[15], hdr[16], hdr[17], hdr[18], INDEX_TAG, idx[0],
    idx[1],
  ]
}

#[inline]
const fn ord_i64(v: i64) -> [u8; 8] {
  ((v as u64) ^ (1_u64 << 63)).to_be_bytes()
}

#[inline]
const fn ord_i64_desc(v: i64) -> [u8; 8] {
  (!((v as u64) ^ (1_u64 << 63))).to_be_bytes()
}

fn job_key(tenant_id: u64, job_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(JOB_KEY_LEN);
  key.extend_from_slice(&build_header(tenant_id, CRON_JOB_TABLE_ID));
  key.push(ROW_TAG);
  key.extend_from_slice(&job_id.to_be_bytes());
  key
}

fn job_tenant_bound(tenant_id: u64, tag: u8) -> Vec<u8> {
  let mut key = Vec::with_capacity(PREFIX_HDR_LEN + 1);
  key.extend_from_slice(&build_header(tenant_id, CRON_JOB_TABLE_ID));
  key.push(tag);
  key
}

fn due_key(fire_sec: i64, tenant_id: u64, job_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(DUE_KEY_LEN);
  key.extend_from_slice(&DUE_PREFIX);
  key.extend_from_slice(&ord_i64(fire_sec));
  key.extend_from_slice(&tenant_id.to_be_bytes());
  key.extend_from_slice(&job_id.to_be_bytes());
  key
}

fn due_end_key(now_sec: i64) -> Vec<u8> {
  let ord = u64::from_be_bytes(ord_i64(now_sec));
  let Some(next_ord) = ord.checked_add(1) else {
    return DUE_PREFIX_END.to_vec();
  };
  let mut key = Vec::with_capacity(DUE_PREFIX_LEN + 8);
  key.extend_from_slice(&DUE_PREFIX);
  key.extend_from_slice(&next_ord.to_be_bytes());
  key
}

fn parse_due_key(key: &[u8]) -> Option<(TenantId, JobId)> {
  if key.len() != DUE_KEY_LEN || !key.starts_with(&DUE_PREFIX) {
    return None;
  }
  let tenant_raw: [u8; 8] = key.get(DUE_TENANT_OFF..DUE_JOB_OFF)?.try_into().ok()?;
  let job_raw: [u8; 8] = key.get(DUE_JOB_OFF..DUE_KEY_LEN)?.try_into().ok()?;
  let tenant_id = TenantId::new(u64::from_be_bytes(tenant_raw))?;
  let job_id = JobId::new(u64::from_be_bytes(job_raw))?;
  Some((tenant_id, job_id))
}

fn run_key(job_id: u64, fire_sec: i64) -> Vec<u8> {
  let mut key = Vec::with_capacity(RUN_KEY_LEN);
  key.extend_from_slice(&build_header(GLOBAL_TENANT_ID, CRON_RUN_TABLE_ID));
  key.push(ROW_TAG);
  key.extend_from_slice(&job_id.to_be_bytes());
  key.extend_from_slice(&ord_i64_desc(fire_sec));
  key
}

fn run_prefix(job_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(RUN_PREFIX_LEN);
  key.extend_from_slice(&build_header(GLOBAL_TENANT_ID, CRON_RUN_TABLE_ID));
  key.push(ROW_TAG);
  key.extend_from_slice(&job_id.to_be_bytes());
  key
}

fn run_end(job_id: u64) -> Vec<u8> {
  if let Some(next_id) = job_id.checked_add(1) {
    return run_prefix(next_id);
  }
  let mut key = Vec::with_capacity(PREFIX_HDR_LEN + 1);
  key.extend_from_slice(&build_header(GLOBAL_TENANT_ID, CRON_RUN_TABLE_ID));
  key.push(ROW_TAG + 1);
  key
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

#[derive(Debug, icode::Encode, icode::Decode)]
struct WireJob {
  job_id: u64,
  tenant_id: u64,
  name: String,
  expr: String,
  tz_offset_sec: i32,
  action: WireAction,
  enabled: bool,
  next_fire_sec: i64,
}

impl From<&CronJobMeta> for WireJob {
  fn from(job: &CronJobMeta) -> Self {
    Self {
      job_id: job.job_id.get(),
      tenant_id: job.tenant_id.get(),
      name: job.name.as_ref().to_owned(),
      expr: job.expr.as_ref().to_owned(),
      tz_offset_sec: job.tz_offset_sec,
      action: WireAction::from(&job.action),
      enabled: job.enabled,
      next_fire_sec: job.next_fire_sec,
    }
  }
}

impl WireJob {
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
      action: CronAction::from(self.action),
      enabled: self.enabled,
      next_fire_sec: self.next_fire_sec,
    })
  }
}

#[derive(Debug, icode::Encode, icode::Decode)]
struct WireRun {
  job_id: u64,
  tenant_id: u64,
  fire_sec: i64,
  finished_sec: i64,
  status: u8,
  err_msg: Option<String>,
}

impl From<CronRunRecord> for WireRun {
  fn from(rec: CronRunRecord) -> Self {
    Self {
      job_id: rec.job_id.get(),
      tenant_id: rec.tenant_id.get(),
      fire_sec: rec.fire_sec,
      finished_sec: rec.finished_sec,
      status: match rec.status {
        CronRunStatus::Succeeded => RUN_STATUS_SUCCEEDED,
        CronRunStatus::Failed => RUN_STATUS_FAILED,
      },
      err_msg: rec.err_msg.map(String::from),
    }
  }
}

impl WireRun {
  fn into_record(self) -> CronResult<CronRunRecord> {
    let job_id =
      JobId::new(self.job_id).ok_or_else(|| CronErr::Store(Box::from("zero job_id in run")))?;
    let tenant_id = TenantId::new(self.tenant_id)
      .ok_or_else(|| CronErr::Store(Box::from("zero tenant_id in run")))?;
    let status = match self.status {
      RUN_STATUS_SUCCEEDED => CronRunStatus::Succeeded,
      RUN_STATUS_FAILED => CronRunStatus::Failed,
      _ => return Err(CronErr::Store(Box::from("invalid run status in store"))),
    };
    Ok(CronRunRecord {
      job_id,
      tenant_id,
      fire_sec: self.fire_sec,
      finished_sec: self.finished_sec,
      status,
      err_msg: self.err_msg.map(String::into_boxed_str),
    })
  }
}

fn encode_versioned<T: icode::Encode>(val: &T) -> Vec<u8> {
  let payload = icode::encode(val);
  let mut out = Vec::with_capacity(1 + payload.len());
  out.push(CODEC_VER);
  out.extend_from_slice(&payload);
  out
}

fn decode_versioned<T: for<'a> icode::Decode<'a>>(raw: &[u8]) -> CronResult<T> {
  let (&ver, body) = raw
    .split_first()
    .ok_or_else(|| CronErr::Store(Box::from("empty cron value")))?;
  if ver != CODEC_VER {
    return Err(CronErr::Store(Box::from("unsupported cron value version")));
  }
  icode::decode(body).map_err(|e| CronErr::Store(e.to_string().into()))
}

fn encode_job(job: &CronJobMeta) -> Vec<u8> {
  encode_versioned(&WireJob::from(job))
}

fn decode_job(raw: &[u8]) -> CronResult<CronJobMeta> {
  let wire: WireJob = decode_versioned(raw)?;
  wire.into_meta()
}

fn encode_run(rec: CronRunRecord) -> Vec<u8> {
  encode_versioned(&WireRun::from(rec))
}

fn decode_run(raw: &[u8]) -> CronResult<CronRunRecord> {
  let wire: WireRun = decode_versioned(raw)?;
  wire.into_record()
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
    let mut item_li = Vec::with_capacity(3);
    if let Some(old) = existing
      && old.enabled
      && (!job.enabled || old.next_fire_sec != job.next_fire_sec)
    {
      item_li.push(WriteItem {
        key: due_key(old.next_fire_sec, old.tenant_id.get(), old.job_id.get()),
        op: WriteOp::Delete,
        cond: WriteCond::None,
      });
    }
    item_li.push(WriteItem {
      key: job_key(job.tenant_id.get(), job.job_id.get()),
      op: WriteOp::Put(encode_job(&job)),
      cond: WriteCond::None,
    });
    if job.enabled {
      item_li.push(WriteItem {
        key: due_key(job.next_fire_sec, job.tenant_id.get(), job.job_id.get()),
        op: WriteOp::Put(Vec::new()),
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
    let mut item_li = Vec::with_capacity(2);
    item_li.push(WriteItem {
      key: job_key(tenant_id.get(), job_id.get()),
      op: WriteOp::Delete,
      cond: WriteCond::None,
    });
    if old.enabled {
      item_li.push(WriteItem {
        key: due_key(old.next_fire_sec, tenant_id.get(), job_id.get()),
        op: WriteOp::Delete,
        cond: WriteCond::None,
      });
    }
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
      job_tenant_bound(tenant_id.get(), ROW_TAG),
      job_tenant_bound(tenant_id.get(), ROW_TAG + 1),
      LIST_JOB_LIMIT,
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
    let range = KeyRange::forward(DUE_PREFIX.as_slice(), due_end_key(now_sec), limit);
    let pair_li = self
      .store
      .scan(&range, None, None)
      .await
      .map_err(map_kv_err)?;
    let mut out = Vec::with_capacity(pair_li.len());
    for pair in pair_li {
      let Some((tenant_id, job_id)) = parse_due_key(&pair.key) else {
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
    let mut item_li = Vec::with_capacity(3);
    if job.enabled && old_fire_sec != next_fire_sec {
      item_li.push(WriteItem {
        key: due_key(old_fire_sec, tenant_id.get(), job_id.get()),
        op: WriteOp::Delete,
        cond: WriteCond::EpochAtLeast(owner_epoch),
      });
    }
    item_li.push(WriteItem {
      key: job_key(tenant_id.get(), job_id.get()),
      op: WriteOp::Put(encode_job(&job)),
      cond: WriteCond::EpochAtLeast(owner_epoch),
    });
    if job.enabled {
      item_li.push(WriteItem {
        key: due_key(next_fire_sec, tenant_id.get(), job_id.get()),
        op: WriteOp::Put(Vec::new()),
        cond: WriteCond::EpochAtLeast(owner_epoch),
      });
    }
    self
      .store
      .write_batch(&item_li, None)
      .await
      .map(|_| ())
      .map_err(map_kv_err)
  }

  async fn record_run(&self, rec: CronRunRecord) -> CronResult<()> {
    let key = run_key(rec.job_id.get(), rec.fire_sec);
    let item = WriteItem {
      key,
      op: WriteOp::Put(encode_run(rec)),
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
    if limit == 0 {
      return Ok(Vec::new());
    }
    // Descending encoded fire_sec lets a forward scan return newest records first.
    let range = KeyRange::forward(run_prefix(job_id.get()), run_end(job_id.get()), limit);
    let pair_li = self
      .store
      .scan(&range, None, None)
      .await
      .map_err(map_kv_err)?;
    let mut out = Vec::with_capacity(pair_li.len());
    for pair in pair_li {
      out.push(decode_run(&pair.val)?);
    }
    Ok(out)
  }
}
