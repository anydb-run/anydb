//! Transactional `CronService` implementation backed by the session's `SqlTxn`.

use anydb_autoid::{AutoIdErr, AutoIdKey, AutoIdKind, AutoIdStore, FetchReq, KvAutoIdStore};
use anydb_base::{TimeoutBudget, now_ms};
use anydb_rel_sys::{
  CRON_JOB_IDX_NAME, CRON_RUN_ORPHANED, CRON_RUN_RUNNING, CronJobRow, CronJobRowKey, CronRunRowKey,
};
use anydb_spi_cron::{
  CronAlterReq, CronErr, CronJobMeta, CronPruneReq, CronResult, CronRunRecord, CronScheduleReq,
  CronService, resolve_schedule_owner, validate_cron_job_name,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  PutMode, RelKey, RelRow, RelTable, RowBytes, ShardKey, ordkey::encode_u64_arr,
  try_encode_spi_key_col, unique_index_key,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{Datum, JobId, TenantId};
use anydb_store::{KvRelEngine, KvRelTable, SqlTxn, SqlTxnHandle};
use cron_tick::CronExpr;
use ihash::HashSet;

use super::codec::{
  decode_job_row, decode_run_row, encode_job_row, encode_run_row, job_to_row, map_rel_err,
  map_store_err, row_to_job, row_to_run,
};
use crate::engine::scan_prefix_in_shard;

/// Distinct `SYS_AUTOID` object slot reserved for per-tenant `cron_job.job_id`.
const CRON_JOB_SEQ_OBJECT_ID: u64 = 1;

fn cron_job_seq_key(tenant_id: TenantId) -> AutoIdKey {
  AutoIdKey::domain(
    AutoIdKind::GlobalSeq,
    tenant_id.get(),
    0,
    CRON_JOB_SEQ_OBJECT_ID,
    0,
  )
}

fn map_autoid_err(err: AutoIdErr) -> CronErr {
  match err {
    AutoIdErr::Conflict { .. } => CronErr::EpochFenced,
    AutoIdErr::Kv(kv) => match kv {
      KvErr::KeyLocked => CronErr::KeyLocked,
      KvErr::Conflict
      | KvErr::AlreadyExists
      | KvErr::StaleEpoch { .. }
      | KvErr::NotOwner { .. } => CronErr::EpochFenced,
      other => CronErr::Store(other.to_string().into()),
    },
    other => CronErr::Store(other.to_string().into()),
  }
}

/// `CronService` executing all reads and mutations inside one active [`SqlTxn`].
#[derive(Clone)]
pub(crate) struct SqlTxnCronService<B: KvStore + Clone + 'static> {
  txn: SqlTxnHandle<B>,
  rel_catalog: KvRelEngine<B>,
  sys_backend: B,
  split_system: bool,
  now_sec: i64,
}

impl<B: KvStore + Clone + 'static> SqlTxnCronService<B> {
  /// Binds a `CronService` view to an active SQL transaction handle.
  pub(crate) fn new(
    txn: SqlTxnHandle<B>,
    rel_catalog: KvRelEngine<B>,
    sys_backend: B,
    split_system: bool,
    now_sec: i64,
  ) -> Self {
    Self {
      txn,
      rel_catalog,
      sys_backend,
      split_system,
      now_sec,
    }
  }

  fn job_table(&self) -> CronResult<KvRelTable> {
    self
      .rel_catalog
      .table_handle(sys_table_id::CRON_JOB)
      .map_err(map_rel_err)
  }

  fn run_table(&self) -> CronResult<KvRelTable> {
    self
      .rel_catalog
      .table_handle(sys_table_id::CRON_RUN)
      .map_err(map_rel_err)
  }

  async fn ensure_system_snapshot(&self, guard: &mut SqlTxn<B>) -> CronResult<()> {
    if self.split_system {
      guard
        .open_system_snapshot(&self.sys_backend)
        .await
        .map_err(map_store_err)?;
    }
    Ok(())
  }

  async fn get_job(
    &self,
    guard: &mut SqlTxn<B>,
    table: &KvRelTable,
    key: &CronJobRowKey,
  ) -> CronResult<Option<CronJobRow>> {
    let shard = key.shard_key();
    let handle = key.to_handle();
    let mut start = handle.as_slice().to_vec();
    let rows = table
      .scan_sql(guard, &shard, &mut start, 1)
      .await
      .map_err(map_rel_err)?;
    let Some((found_handle, bytes)) = rows.into_iter().next() else {
      return Ok(None);
    };
    if found_handle.as_slice() != handle.as_slice() {
      return Ok(None);
    }
    Ok(Some(decode_job_row(
      shard.as_slice(),
      found_handle.as_slice(),
      &bytes,
    )?))
  }

  async fn lookup_job_by_name(
    &self,
    guard: &mut SqlTxn<B>,
    table: &KvRelTable,
    tenant_id: TenantId,
    username: &str,
    name: &str,
  ) -> CronResult<Option<(CronJobRowKey, CronJobRow)>> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut key_bytes = Vec::new();
    let key_li = [
      Datum::Uint8(tenant_id.get()),
      Datum::Text(username),
      Datum::Text(name),
    ];
    try_encode_spi_key_col(&key_li, &mut key_bytes).map_err(map_rel_err)?;
    let meta = table.meta();
    let ukey = unique_index_key(
      meta.is_colocated(),
      shard.as_slice(),
      meta.table_id,
      CRON_JOB_IDX_NAME,
      &key_bytes,
    )
    .map_err(map_rel_err)?;
    let raw = guard
      .get_system_raw(ukey.as_slice())
      .await
      .map_err(map_store_err)?;
    let Some(handle) = raw else {
      return Ok(None);
    };
    let mut key = CronJobRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
    key.tenant_id = tenant_id.get();
    let Some(row) = self.get_job(guard, table, &key).await? else {
      return Ok(None);
    };
    if row.name != name || row.username != username {
      return Ok(None);
    }
    Ok(Some((key, row)))
  }

  async fn has_run_for_job(
    &self,
    guard: &mut SqlTxn<B>,
    run_table: &KvRelTable,
    tenant_id: TenantId,
    job_id: u64,
  ) -> CronResult<bool> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = CronRunRowKey {
      tenant_id: tenant_id.get(),
      job_id,
      fire_sec: i64::MIN,
    }
    .to_handle()
    .into_vec();
    let rows = run_table
      .scan_sql(guard, &shard, &mut start, 1)
      .await
      .map_err(map_rel_err)?;
    let Some((handle, bytes)) = rows.into_iter().next() else {
      return Ok(false);
    };
    let row = decode_run_row(shard.as_slice(), handle.as_slice(), &bytes)?;
    Ok(row.job_id == job_id)
  }

  async fn alloc_job_id(
    &self,
    guard: &mut SqlTxn<B>,
    job_table: &KvRelTable,
    run_table: &KvRelTable,
    tenant_id: TenantId,
  ) -> CronResult<u64> {
    let store = KvAutoIdStore::new(self.sys_backend.clone());
    let key = cron_job_seq_key(tenant_id);
    let budget = TimeoutBudget::empty();
    loop {
      let (start, ..) = store
        .fetch_add(FetchReq::new(key, 1, 1, 1, i64::MAX), budget)
        .await
        .map_err(map_autoid_err)?;
      let candidate = u64::try_from(start)
        .ok()
        .filter(|id| *id != 0)
        .ok_or_else(|| CronErr::Store(Box::from("cron job_id space exhausted")))?;
      let job_key = CronJobRowKey {
        tenant_id: tenant_id.get(),
        job_id: candidate,
      };
      let job_taken = self.get_job(guard, job_table, &job_key).await?.is_some();
      let run_taken = self
        .has_run_for_job(guard, run_table, tenant_id, candidate)
        .await?;
      if !job_taken && !run_taken {
        return Ok(candidate);
      }
      // Collision with a legacy or direct-DML row: keep the monotonic
      // watermark advancing instead of scanning the whole tenant shard.
    }
  }

  async fn mark_removed_job_orphans(
    &self,
    guard: &mut SqlTxn<B>,
    run_table: &mut KvRelTable,
    tenant_id: TenantId,
    job_id: JobId,
  ) -> CronResult<()> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let prefix = encode_u64_arr(job_id.get());
    let rows = scan_prefix_in_shard(run_table, guard, &shard, &prefix)
      .await
      .map_err(map_rel_err)?;
    let mut to_update = Vec::new();
    for (handle, bytes) in rows {
      let mut row = decode_run_row(shard.as_slice(), handle.as_slice(), &bytes)?;
      if row.job_id == job_id.get() && row.state == CRON_RUN_RUNNING {
        row.state = CRON_RUN_ORPHANED;
        to_update.push(row);
      }
    }
    for row in to_update {
      let encoded = encode_run_row(&row)?;
      let handle = row.key().to_handle();
      run_table
        .put_sql(
          guard,
          &shard,
          RowBytes::new(handle.as_slice(), &encoded),
          PutMode::Update,
        )
        .await
        .map_err(map_rel_err)?;
    }
    Ok(())
  }

  async fn remove_job_by_key(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    let mut job_table = self.job_table()?;
    let mut run_table = self.run_table()?;
    let mut guard = self.txn.lease().map_err(map_store_err)?;
    self.ensure_system_snapshot(&mut guard).await?;
    let key = CronJobRowKey {
      tenant_id: tenant_id.get(),
      job_id: job_id.get(),
    };
    if self.get_job(&mut guard, &job_table, &key).await?.is_none() {
      return Ok(false);
    }
    let shard = key.shard_key();
    let handle = key.to_handle();
    job_table
      .delete_sql(&mut guard, &shard, handle.as_slice())
      .await
      .map_err(map_rel_err)?;
    self
      .mark_removed_job_orphans(&mut guard, &mut run_table, tenant_id, job_id)
      .await?;
    Ok(true)
  }

  /// Deletes exact `(job_id, fire_sec)` run rows while preserving running or
  /// active orphaned leases, returning the keys actually removed.
  pub(crate) async fn delete_run_by_keys(
    &self,
    tenant_id: TenantId,
    key_li: &[(u64, i64)],
  ) -> CronResult<HashSet<(u64, i64)>> {
    let mut run_table = self.run_table()?;
    let mut guard = self.txn.lease().map_err(map_store_err)?;
    self.ensure_system_snapshot(&mut guard).await?;
    let now_ms = now_ms();
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut handle_li = Vec::with_capacity(key_li.len());
    let mut row_key_li = Vec::with_capacity(key_li.len());
    for &(job_id, fire_sec) in key_li {
      let key = CronRunRowKey {
        tenant_id: tenant_id.get(),
        job_id,
        fire_sec,
      };
      let handle = key.to_handle();
      let row_key = run_table.row_key(&shard, &handle).map_err(map_rel_err)?;
      row_key_li.push(row_key.as_slice().to_vec());
      handle_li.push(handle);
    }
    let value_li = guard
      .batch_get_system_raw(&row_key_li)
      .await
      .map_err(map_store_err)?;
    let mut deleted = HashSet::default();
    for (handle, value) in handle_li.into_iter().zip(value_li) {
      let Some(bytes) = value else {
        continue;
      };
      let row = decode_run_row(shard.as_slice(), handle.as_slice(), &bytes)?;
      let in_flight_orphan = row.state == CRON_RUN_ORPHANED && row.lease_until_ms > now_ms;
      if row.state == CRON_RUN_RUNNING || in_flight_orphan {
        continue;
      }
      run_table
        .delete_sql(&mut guard, &shard, handle.as_slice())
        .await
        .map_err(map_rel_err)?;
      deleted.insert((row.job_id, row.fire_sec));
    }
    Ok(deleted)
  }
}

impl<B: KvStore + Clone + 'static> CronService for SqlTxnCronService<B> {
  async fn schedule(&self, req: CronScheduleReq) -> CronResult<JobId> {
    if let Some(name) = req.name.as_deref() {
      validate_cron_job_name(name)?;
    }
    req.action.validate()?;
    CronExpr::validate_tz_offset(req.tz_offset_sec)?;
    let expr = CronExpr::parse(&req.expr)?;
    let effective_now = if req.now_sec > 0 {
      req.now_sec
    } else {
      self.now_sec
    };
    let next_fire_sec = expr.next_fire_sec(effective_now, req.tz_offset_sec)?;

    let mut job_table = self.job_table()?;
    let run_table = self.run_table()?;
    let mut guard = self.txn.lease().map_err(map_store_err)?;
    self.ensure_system_snapshot(&mut guard).await?;

    let existing_by_name = match &req.name {
      Some(name) => {
        self
          .lookup_job_by_name(&mut guard, &job_table, req.tenant_id, &req.username, name)
          .await?
      }
      None => None,
    };
    let (job_id_raw, existing) = match existing_by_name {
      Some((pk, row)) => (pk.job_id, Some(row)),
      None => (
        self
          .alloc_job_id(&mut guard, &job_table, &run_table, req.tenant_id)
          .await?,
        None,
      ),
    };
    let Some(job_id) = JobId::new(job_id_raw) else {
      return Err(CronErr::Store(Box::from("allocated cron job_id was zero")));
    };
    let key = CronJobRowKey {
      tenant_id: req.tenant_id.get(),
      job_id: job_id_raw,
    };
    let shard = key.shard_key();
    let handle = key.to_handle();
    let rkey = job_table.row_key(&shard, &handle).map_err(map_rel_err)?;
    let owner_epoch = self
      .sys_backend
      .shard_fence(rkey.as_slice())
      .map(|f| f.epoch.get())
      .map_err(|_| CronErr::EpochFenced)?;

    let name = req
      .name
      .clone()
      .unwrap_or_else(|| format!("job_{job_id_raw}").into_boxed_str());
    let existing_owner = existing
      .as_ref()
      .map(|row| (row.username.as_str(), row.enabled));
    let (username, enabled) = resolve_schedule_owner(existing_owner, &req.username, req.active);
    let meta = CronJobMeta {
      job_id,
      tenant_id: req.tenant_id,
      username,
      name,
      expr: req.expr,
      tz_offset_sec: req.tz_offset_sec,
      action: req.action,
      enabled,
      next_fire_sec,
    };
    let row = job_to_row(&meta, existing.as_ref(), owner_epoch);
    let encoded = encode_job_row(&row)?;
    let mode = if existing.is_some() {
      PutMode::Update
    } else {
      PutMode::Insert
    };
    job_table
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &encoded),
        mode,
      )
      .await
      .map_err(map_rel_err)?;
    Ok(job_id)
  }

  async fn alter_job(&self, req: CronAlterReq) -> CronResult<()> {
    if let Some(expr_str) = &req.expr {
      CronExpr::parse(expr_str)?;
    }
    let mut job_table = self.job_table()?;
    let mut guard = self.txn.lease().map_err(map_store_err)?;
    self.ensure_system_snapshot(&mut guard).await?;

    let key = CronJobRowKey {
      tenant_id: req.tenant_id.get(),
      job_id: req.job_id.get(),
    };
    let existing = self
      .get_job(&mut guard, &job_table, &key)
      .await?
      .ok_or(CronErr::JobNotFound)?;
    let mut meta = row_to_job(&existing)?;
    if let Some(expr_str) = &req.expr {
      let parsed = CronExpr::parse(expr_str)?;
      let effective_now = if req.now_sec > 0 {
        req.now_sec
      } else {
        self.now_sec
      };
      meta.next_fire_sec = parsed.next_fire_sec(effective_now, meta.tz_offset_sec)?;
      meta.expr = expr_str.clone();
    }
    req.apply_action(&mut meta.action)?;
    if let Some(username) = &req.username {
      meta.username = username.clone();
    }
    if let Some(active) = req.active {
      meta.enabled = active;
    }
    let shard = key.shard_key();
    let handle = key.to_handle();
    let rkey = job_table.row_key(&shard, &handle).map_err(map_rel_err)?;
    let owner_epoch = self
      .sys_backend
      .shard_fence(rkey.as_slice())
      .map(|f| f.epoch.get())
      .map_err(|_| CronErr::EpochFenced)?;
    let row = job_to_row(&meta, Some(&existing), owner_epoch);
    let encoded = encode_job_row(&row)?;
    job_table
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &encoded),
        PutMode::Update,
      )
      .await
      .map_err(map_rel_err)?;
    Ok(())
  }

  async fn unschedule_by_id(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    self.remove_job_by_key(tenant_id, job_id).await
  }

  async fn unschedule_by_name(
    &self,
    tenant_id: TenantId,
    username: &str,
    name: &str,
  ) -> CronResult<bool> {
    let job_table = self.job_table()?;
    let maybe_id = {
      let mut guard = self.txn.lease().map_err(map_store_err)?;
      self.ensure_system_snapshot(&mut guard).await?;
      let Some((key, _)) = self
        .lookup_job_by_name(&mut guard, &job_table, tenant_id, username, name)
        .await?
      else {
        return Ok(false);
      };
      JobId::new(key.job_id)
    };
    let Some(job_id) = maybe_id else {
      return Ok(false);
    };
    self.remove_job_by_key(tenant_id, job_id).await
  }

  async fn list_jobs(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    let job_table = self.job_table()?;
    let mut guard = self.txn.lease().map_err(map_store_err)?;
    self.ensure_system_snapshot(&mut guard).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let all_prefix: &[u8] = &[];
    let rows = scan_prefix_in_shard(&job_table, &mut guard, &shard, all_prefix)
      .await
      .map_err(map_rel_err)?;
    let mut out = Vec::new();
    for (handle, bytes) in rows {
      let row = decode_job_row(shard.as_slice(), handle.as_slice(), &bytes)?;
      out.push(row_to_job(&row)?);
    }
    Ok(out)
  }

  async fn list_runs(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let run_table = self.run_table()?;
    let mut guard = self.txn.lease().map_err(map_store_err)?;
    self.ensure_system_snapshot(&mut guard).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let prefix = encode_u64_arr(job_id.get());
    let rows = scan_prefix_in_shard(&run_table, &mut guard, &shard, &prefix)
      .await
      .map_err(map_rel_err)?;
    let mut out = Vec::new();
    for (handle, bytes) in rows {
      let row = decode_run_row(shard.as_slice(), handle.as_slice(), &bytes)?;
      if row.job_id != job_id.get() {
        continue;
      }
      if before_fire_sec.is_some_and(|before| row.fire_sec >= before) {
        continue;
      }
      out.push(row_to_run(&row)?);
      if out.len() >= limit {
        break;
      }
    }
    Ok(out)
  }

  async fn prune_runs(&self, req: CronPruneReq) -> CronResult<u64> {
    let mut run_table = self.run_table()?;
    let mut guard = self.txn.lease().map_err(map_store_err)?;
    self.ensure_system_snapshot(&mut guard).await?;
    let now_ms = now_ms();
    let shard = ShardKey::from_u64(req.tenant_id.get());
    let prefix = req
      .job_id
      .map_or_else(Vec::new, |job_id| encode_u64_arr(job_id.get()).to_vec());
    let rows = scan_prefix_in_shard(&run_table, &mut guard, &shard, &prefix)
      .await
      .map_err(map_rel_err)?;
    let mut deleted = 0_u64;
    let mut handles = Vec::new();
    for (handle, bytes) in rows {
      let row = decode_run_row(shard.as_slice(), handle.as_slice(), &bytes)?;
      if let Some(target) = req.job_id
        && row.job_id != target.get()
      {
        continue;
      }
      let before_ok = req
        .before_fire_sec
        .is_none_or(|before| row.fire_sec < before);
      let in_flight_orphan = row.state == CRON_RUN_ORPHANED && row.lease_until_ms > now_ms;
      if before_ok && row.state != CRON_RUN_RUNNING && !in_flight_orphan {
        handles.push(row.key().to_handle());
      }
    }
    for handle in handles {
      run_table
        .delete_sql(&mut guard, &shard, handle.as_slice())
        .await
        .map_err(map_rel_err)?;
      deleted = deleted.saturating_add(1);
    }
    Ok(deleted)
  }
}
