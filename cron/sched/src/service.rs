//! `CronService` implementation over the shard-local R03 `cron_job` / `cron_run` store.

use anydb_spi_cron::{
  CronAlterReq, CronErr, CronJobMeta, CronPruneReq, CronResult, CronRunRecord, CronScheduleReq,
  CronService, CronStore, resolve_schedule_owner, validate_cron_job_name,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{RelErr, RelKey, ShardKey, job_to_row_at, row_to_job};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{JobId, TenantId};
use cron_tick::CronExpr;

use crate::{
  clock,
  codec::{check_job_contract, is_schedule_conflict, map_rel_err},
  discovery::mark_removed_job_orphans,
  kv_rel::{CronKvTxn, JobRowKey, RUN_STATE_ORPHANED, RUN_STATE_RUNNING, RunRowKey},
  kv_store::KvCronStore,
};

const MAX_SCHEDULE_ATTEMPTS: usize = 8;
const SCHEDULE_SCAN_BATCH: usize = 256;
const PRUNE_BATCH: usize = 256;

enum AttemptOutcome {
  Done(JobId),
  Retry,
  Failed(CronErr),
}

fn retry_exhausted() -> CronErr {
  CronErr::Store(Box::from("concurrent cron schedule retry limit exceeded"))
}

async fn alloc_job_id<S: KvStore>(txn: &CronKvTxn<'_, S>, tenant_id: TenantId) -> CronResult<u64> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut max_id = 0_u64;
  let mut cursor = JobRowKey {
    tenant_id: tenant_id.get(),
    job_id: 0,
  }
  .to_handle()
  .into_vec();
  loop {
    let row_li = txn
      .scan_jobs(&shard, &cursor, SCHEDULE_SCAN_BATCH)
      .await
      .map_err(map_rel_err)?;
    let page_cnt = row_li.len();
    for row in row_li {
      max_id = max_id.max(row.job_id);
    }
    if page_cnt < SCHEDULE_SCAN_BATCH {
      break;
    }
    let Some(next_id) = max_id.checked_add(1) else {
      return Err(CronErr::Store(Box::from("cron job_id space exhausted")));
    };
    cursor = JobRowKey {
      tenant_id: tenant_id.get(),
      job_id: next_id,
    }
    .to_handle()
    .into_vec();
  }
  // Never reuse a `job_id` that still has `cron_run` rows (such as in-flight
  // orphaned runs from an unscheduled job) so new jobs cannot collide with them.
  if let Some(last_run) = txn
    .scan_runs_reverse(&shard, &[], &[], 1)
    .await
    .map_err(map_rel_err)?
    .into_iter()
    .next()
  {
    max_id = max_id.max(last_run.job_id);
  }
  max_id
    .checked_add(1)
    .filter(|id| *id != 0)
    .ok_or_else(|| CronErr::Store(Box::from("cron job_id space exhausted")))
}

impl<S: KvStore + Clone> KvCronStore<S> {
  async fn schedule_attempt(&self, req: &CronScheduleReq, next_fire_sec: i64) -> AttemptOutcome {
    let mut txn = match CronKvTxn::begin(self.raw_kv()).await {
      Ok(txn) => txn,
      Err(err) => return AttemptOutcome::Failed(map_rel_err(err)),
    };
    let existing_key = match &req.name {
      Some(name) => match txn
        .lookup_job_by_owner_name(req.tenant_id.get(), &req.username, name)
        .await
      {
        Ok(key) => key,
        Err(err) => {
          let _ = txn.rollback().await;
          return AttemptOutcome::Failed(map_rel_err(err));
        }
      },
      None => None,
    };
    let job_id_raw = match existing_key.as_ref().map(|key| key.job_id) {
      Some(id) => id,
      None => match alloc_job_id(&txn, req.tenant_id).await {
        Ok(id) => id,
        Err(err) => {
          let _ = txn.rollback().await;
          return AttemptOutcome::Failed(err);
        }
      },
    };
    let Some(job_id) = JobId::new(job_id_raw) else {
      let _ = txn.rollback().await;
      return AttemptOutcome::Failed(CronErr::Store(Box::from("allocated cron job_id was zero")));
    };
    let name = req
      .name
      .clone()
      .unwrap_or_else(|| format!("job_{job_id_raw}").into_boxed_str());
    let key = JobRowKey {
      tenant_id: req.tenant_id.get(),
      job_id: job_id_raw,
    };
    let existing = match txn.get_job(&key).await {
      Ok(row) => row,
      Err(err) => {
        let _ = txn.rollback().await;
        return AttemptOutcome::Failed(map_rel_err(err));
      }
    };
    if existing.is_none()
      && let Err(err) = mark_removed_job_orphans(&mut txn, req.tenant_id, job_id).await
    {
      let _ = txn.rollback().await;
      return AttemptOutcome::Failed(err);
    }
    let fence = match self.row_fence(sys_table_id::CRON_JOB, &key) {
      Ok(fence) => fence,
      Err(err) => {
        let _ = txn.rollback().await;
        return AttemptOutcome::Failed(err);
      }
    };
    let existing_owner = existing
      .as_ref()
      .map(|row| (row.username.as_str(), row.enabled));
    let (username, enabled) = resolve_schedule_owner(existing_owner, &req.username, req.active);
    let meta = CronJobMeta {
      job_id,
      tenant_id: req.tenant_id,
      username,
      name,
      expr: req.expr.clone(),
      tz_offset_sec: req.tz_offset_sec,
      action: req.action.clone(),
      enabled,
      next_fire_sec,
    };
    let now_ms = match clock::now_ms() {
      Ok(now_ms) => now_ms,
      Err(err) => {
        let _ = txn.rollback().await;
        return AttemptOutcome::Failed(err);
      }
    };
    let row = job_to_row_at(&meta, existing.as_ref(), fence.epoch.get(), now_ms);
    if let Err(err) = txn.put_job(&row).await {
      let _ = txn.rollback().await;
      if is_schedule_conflict(&err) {
        return AttemptOutcome::Retry;
      }
      return AttemptOutcome::Failed(map_rel_err(err));
    }
    match txn.commit().await {
      Ok(_) => {
        self.notify_committed(req.tenant_id);
        AttemptOutcome::Done(job_id)
      }
      Err(RelErr::Kv(kv)) if matches!(kv.as_ref(), KvErr::KeyLocked) => {
        AttemptOutcome::Failed(CronErr::KeyLocked)
      }
      Err(err) if is_schedule_conflict(&err) => AttemptOutcome::Retry,
      Err(err) => AttemptOutcome::Failed(map_rel_err(err)),
    }
  }
}

impl<S: KvStore + Clone> CronService for KvCronStore<S> {
  async fn schedule(&self, req: CronScheduleReq) -> CronResult<JobId> {
    if let Some(name) = req.name.as_deref() {
      validate_cron_job_name(name)?;
    }
    req.action.validate()?;
    CronExpr::validate_tz_offset(req.tz_offset_sec)?;
    let expr = CronExpr::parse(&req.expr)?;
    let next_fire_sec = expr.next_fire_sec(req.now_sec, req.tz_offset_sec)?;
    for _ in 0..MAX_SCHEDULE_ATTEMPTS {
      match self.schedule_attempt(&req, next_fire_sec).await {
        AttemptOutcome::Done(job_id) => return Ok(job_id),
        AttemptOutcome::Retry => continue,
        AttemptOutcome::Failed(err) => return Err(err),
      }
    }
    Err(retry_exhausted())
  }

  async fn alter_job(&self, req: CronAlterReq) -> CronResult<()> {
    if let Some(expr_str) = &req.expr {
      CronExpr::parse(expr_str)?;
    }
    for _ in 0..MAX_SCHEDULE_ATTEMPTS {
      let mut txn = CronKvTxn::begin(self.raw_kv()).await.map_err(map_rel_err)?;
      let key = JobRowKey {
        tenant_id: req.tenant_id.get(),
        job_id: req.job_id.get(),
      };
      let existing = match txn.get_job(&key).await {
        Ok(Some(row)) => row,
        Ok(None) => {
          let _ = txn.rollback().await;
          return Err(CronErr::JobNotFound);
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(map_rel_err(err));
        }
      };
      let mut meta = match row_to_job(&existing).and_then(check_job_contract) {
        Ok(meta) => meta,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      if let Some(expr_str) = &req.expr {
        let parsed = match CronExpr::parse(expr_str) {
          Ok(parsed) => parsed,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err.into());
          }
        };
        let next_fire_sec = match parsed.next_fire_sec(req.now_sec, meta.tz_offset_sec) {
          Ok(next_fire_sec) => next_fire_sec,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err.into());
          }
        };
        meta.expr = expr_str.clone();
        meta.next_fire_sec = next_fire_sec;
      }
      if let Err(err) = req.apply_action(&mut meta.action) {
        let _ = txn.rollback().await;
        return Err(err);
      }
      if let Some(username) = &req.username {
        meta.username = username.clone();
      }
      if let Some(active) = req.active {
        meta.enabled = active;
      }
      let fence = match self.row_fence(sys_table_id::CRON_JOB, &key) {
        Ok(fence) => fence,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let now_ms = match clock::now_ms() {
        Ok(now_ms) => now_ms,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let row = job_to_row_at(&meta, Some(&existing), fence.epoch.get(), now_ms);
      if let Err(err) = txn.put_job(&row).await {
        let _ = txn.rollback().await;
        if is_schedule_conflict(&err) {
          continue;
        }
        return Err(map_rel_err(err));
      }
      match txn.commit().await {
        Ok(_) => {
          self.notify_committed(req.tenant_id);
          return Ok(());
        }
        Err(RelErr::Kv(kv)) if matches!(kv.as_ref(), KvErr::KeyLocked) => {
          return Err(CronErr::KeyLocked);
        }
        Err(err) if is_schedule_conflict(&err) => continue,
        Err(err) => return Err(map_rel_err(err)),
      }
    }
    Err(retry_exhausted())
  }

  async fn unschedule_by_id(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    CronStore::remove_job(self, tenant_id, job_id).await
  }

  async fn unschedule_by_name(
    &self,
    tenant_id: TenantId,
    username: &str,
    name: &str,
  ) -> CronResult<bool> {
    self.remove_job_by_name(tenant_id, username, name).await
  }

  async fn list_jobs(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    self.list_job(tenant_id).await
  }

  async fn list_runs(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    self
      .list_run(tenant_id, job_id, before_fire_sec, limit)
      .await
  }

  async fn prune_runs(&self, req: CronPruneReq) -> CronResult<u64> {
    let tenant_id = req.tenant_id;
    let now_ms = clock::now_ms()?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let start_job_id = req.job_id.map_or(0, |job_id| job_id.get());
    let mut cursor = RunRowKey {
      tenant_id: tenant_id.get(),
      job_id: start_job_id,
      fire_sec: i64::MIN,
    }
    .to_handle()
    .into_vec();
    let mut deleted = 0_u64;
    loop {
      let mut txn = CronKvTxn::begin(self.raw_kv()).await.map_err(map_rel_err)?;
      let rows = match txn.scan_runs_forward(&shard, &cursor, PRUNE_BATCH).await {
        Ok(rows) => rows,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(map_rel_err(err));
        }
      };
      if rows.is_empty() {
        txn.rollback().await.map_err(map_rel_err)?;
        break;
      }
      let page_len = rows.len();
      let mut last: Option<(u64, i64)> = None;
      let mut mutated = false;
      let mut passed_target = false;
      for row in rows {
        if let Some(target) = req.job_id {
          if row.job_id < target.get() {
            continue;
          }
          if row.job_id > target.get() {
            passed_target = true;
            break;
          }
        }
        last = Some((row.job_id, row.fire_sec));
        let before_ok = req
          .before_fire_sec
          .is_none_or(|before| row.fire_sec < before);
        let in_flight_orphan = row.state == RUN_STATE_ORPHANED && row.lease_until_ms > now_ms;
        if before_ok && row.state != RUN_STATE_RUNNING && !in_flight_orphan {
          if let Err(err) = txn.remove_run(&row).await {
            let _ = txn.rollback().await;
            return Err(map_rel_err(err));
          }
          deleted = deleted.saturating_add(1);
          mutated = true;
        }
      }
      if mutated {
        match txn.commit().await {
          Ok(_) => self.invalidate_hints(tenant_id),
          Err(RelErr::Kv(kv)) if matches!(kv.as_ref(), KvErr::KeyLocked) => {
            return Err(CronErr::KeyLocked);
          }
          Err(err) => return Err(map_rel_err(err)),
        }
      } else {
        txn.rollback().await.map_err(map_rel_err)?;
      }
      if passed_target || page_len < PRUNE_BATCH {
        break;
      }
      let Some((job_id, fire_sec)) = last else {
        break;
      };
      let (next_job_id, next_fire) = match fire_sec.checked_add(1) {
        Some(next) => (job_id, next),
        None => match job_id.checked_add(1) {
          Some(next) => (next, i64::MIN),
          None => break,
        },
      };
      cursor = RunRowKey {
        tenant_id: tenant_id.get(),
        job_id: next_job_id,
        fire_sec: next_fire,
      }
      .to_handle()
      .into_vec();
    }
    Ok(deleted)
  }
}
