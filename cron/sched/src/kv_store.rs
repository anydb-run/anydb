//! SPI KV-backed shard-local cron metadata and due-time index over
//! R03 `cron_job` (20) and `cron_run` (21) static tables.

mod claim;
mod poll;

use std::{cell::Cell, collections::BTreeMap, rc::Rc};

use anydb_spi_cron::{
  CronClaim, CronClaimReq, CronErr, CronExecOutcome, CronJobMeta, CronResult, CronRunRecord,
  CronRunStatus, CronStore, is_one_shot_expr,
};
use anydb_spi_kv::{KvErr, KvStore, ShardFence};
use anydb_spi_rel::{
  ActiveTenantHub, RelErr, RelKey, ShardKey, job_to_row_at, row_key, row_to_job, row_to_run,
  scan_colocated_tenant,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{JobId, TableId, TenantId};
use ihash::{HashSet, HashSetExt};
use wsieve::DueHintCache;

pub use self::claim::KvCronClaim;
pub(crate) use self::claim::claim_fence;
use self::{
  claim::next_store_id,
  poll::{DueCursor, DuePage, ExpiredCursor},
};
use crate::{
  clock,
  codec::{
    check_job_contract, is_lease_conflict, map_kv_err, map_rel_err, next_claim_run_row,
    validate_schedule,
  },
  discovery::{
    earliest_due_ms_for, earliest_lease_ms_for, get_job_by_name_in, mark_removed_job_orphans,
    remove_job_in, tenant_has_cron_state,
  },
  kv_rel::{
    CronKvTxn, JobRowKey, RUN_STATE_FAILED, RUN_STATE_ORPHANED, RUN_STATE_RUNNING,
    RUN_STATE_SUCCEEDED, RunRowKey,
  },
};

const LIST_JOB_BATCH: usize = 256;
const EXPIRED_SCAN_BATCH_MIN: usize = 64;

// Evict before inserting, so even a full merge never owns limit + 1 records.
fn keep_earliest<K: Ord, V>(out: &mut BTreeMap<K, V>, limit: usize, key: K, value: V) {
  if out.len() == limit {
    let Some(last) = out.last_entry() else { return };
    if &key >= last.key() {
      return;
    }
    last.remove();
  }
  out.insert(key, value);
  debug_assert!(out.len() <= limit);
}

/// Shard-local [`CronStore`] persisting jobs, runs, and per-tenant due index in `KvStore`.
#[derive(Clone)]
pub struct KvCronStore<S> {
  store_id: u64,
  kv: S,
  configured_tenant_li: Option<Rc<[TenantId]>>,
  hub: ActiveTenantHub,
  pub(crate) watch_discovery_epoch: bool,
  full_discovery_cnt: Rc<Cell<u64>>,
  due_cursor: Cell<DueCursor>,
  expired_cursor: Cell<ExpiredCursor>,
  lease_hints: DueHintCache<TenantId>,
}

impl<S: KvStore + Clone> KvCronStore<S> {
  /// Wraps a shard `KvStore` handle with R03 `cron_job` / `cron_run` wire-compatible persistence.
  pub fn new(store: S) -> Self {
    let store_id = next_store_id();
    Self {
      store_id,
      kv: store,
      configured_tenant_li: None,
      hub: ActiveTenantHub::new(),
      watch_discovery_epoch: true,
      full_discovery_cnt: Rc::new(Cell::new(0)),
      due_cursor: Cell::default(),
      expired_cursor: Cell::default(),
      lease_hints: DueHintCache::default(),
    }
  }

  /// Restricts scheduling and wake probes to an explicit tenant list. An empty list disables polling.
  pub fn with_tenants(store: S, tenant_li: Vec<TenantId>) -> Self {
    let mut tenant_li = tenant_li;
    let mut seen = HashSet::new();
    tenant_li.retain(|&tid| seen.insert(tid));
    Self {
      configured_tenant_li: Some(tenant_li.into()),
      ..Self::new(store)
    }
  }

  pub(crate) fn raw_kv(&self) -> &S {
    &self.kv
  }

  pub(crate) fn due_hints(&self) -> &DueHintCache<TenantId> {
    self.hub.due_hints()
  }

  pub(crate) fn lease_hints(&self) -> &DueHintCache<TenantId> {
    &self.lease_hints
  }

  pub(crate) fn invalidate_hints(&self, tenant_id: TenantId) {
    self.hub.due_hints().invalidate(&tenant_id);
    self.lease_hints.invalidate(&tenant_id);
  }

  /// Registers a tenant whose cron transaction has committed, invalidating stale hints.
  pub(crate) fn notify_committed(&self, tenant_id: TenantId) {
    self.lease_hints.invalidate(&tenant_id);
    self.hub.notify_tenant_committed(tenant_id);
  }

  pub(crate) fn row_fence(&self, table: TableId, key: &impl RelKey) -> CronResult<ShardFence> {
    let row = row_key(
      true,
      key.shard_key().as_slice(),
      table,
      key.to_handle().as_slice(),
    )
    .map_err(map_rel_err)?;
    self.kv.shard_fence(row.as_slice()).map_err(map_kv_err)
  }

  pub(crate) fn run_fence(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    fire_sec: i64,
  ) -> CronResult<ShardFence> {
    // A prefix override may split the two tables even when their tenant hash matches.
    let job = JobRowKey {
      tenant_id: tenant_id.get(),
      job_id: job_id.get(),
    };
    let run = RunRowKey {
      tenant_id: job.tenant_id,
      job_id: job.job_id,
      fire_sec,
    };
    let fence = self.row_fence(sys_table_id::CRON_JOB, &job)?;
    if self.row_fence(sys_table_id::CRON_RUN, &run)? != fence {
      return Err(CronErr::EpochFenced);
    }
    Ok(fence)
  }

  fn verify_fence(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    fire_sec: i64,
    fence: ShardFence,
  ) -> CronResult<()> {
    if self.run_fence(tenant_id, job_id, fire_sec)? == fence {
      Ok(())
    } else {
      Err(CronErr::EpochFenced)
    }
  }

  /// Returns how many full colocated tenant-discovery scans have executed on this handle.
  #[inline]
  pub fn full_discovery_cnt(&self) -> u64 {
    self.full_discovery_cnt.get()
  }

  /// Clears the cached cold-discovery flag so the next probe refreshes active tenants.
  pub fn refresh_tenants(&self) {
    self.lease_hints.clear();
    self.hub.refresh();
  }

  /// Returns active tenants tracked on this handle or discovered once per epoch from `KvStore`.
  async fn target_tenants(&self) -> CronResult<Vec<TenantId>> {
    if let Some(tenant_li) = &self.configured_tenant_li {
      return Ok(tenant_li.to_vec());
    }
    // Routed schedulers receive explicit discovery invalidations from their event loop.
    let cur_epoch = if self.watch_discovery_epoch {
      self.kv.epoch().get()
    } else {
      self.hub.discovered_epoch()
    };
    if !self.hub.needs_discovery(cur_epoch) {
      return Ok(self.hub.active_tenant_li());
    }
    self.hub.begin_discovery(cur_epoch);
    self.lease_hints.clear();
    self
      .full_discovery_cnt
      .set(self.full_discovery_cnt.get().saturating_add(1));
    let hit_li = scan_colocated_tenant(&self.kv, sys_table_id::CRON_JOB, sys_table_id::CRON_RUN)
      .await
      .map_err(map_rel_err)?;
    let mut active_only = Vec::new();
    for hit in hit_li {
      if hit.table == sys_table_id::CRON_JOB || tenant_has_cron_state(self, hit.tenant_id).await? {
        active_only.push(hit.tenant_id);
      }
    }
    self.hub.finish_discovery(cur_epoch, &active_only);
    Ok(self.hub.active_tenant_li())
  }

  /// Returns the earliest timestamp in milliseconds when either a due job or an expired lease
  /// will require scheduling attention, probing only active cron tenants.
  pub async fn next_wake_ms(&self) -> CronResult<Option<u64>> {
    let tenant_li = self.target_tenants().await?;
    let due_ms = earliest_due_ms_for(self, &tenant_li).await?;
    let lease_ms = earliest_lease_ms_for(self, &tenant_li).await?;
    Ok(match (due_ms, lease_ms) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (a, b) => a.or(b),
    })
  }

  /// Looks up a job by `(tenant_id, username, name)` via the unique index `IDX_JOB_NAME`
  /// without scanning.
  pub async fn get_job_by_name(
    &self,
    tenant_id: TenantId,
    username: &str,
    name: &str,
  ) -> CronResult<Option<CronJobMeta>> {
    get_job_by_name_in(&self.kv, tenant_id, username, name).await
  }

  /// Removes a job by `(tenant_id, username, name)` via the unique index `IDX_JOB_NAME`
  /// without scanning.
  pub async fn remove_job_by_name(
    &self,
    tenant_id: TenantId,
    username: &str,
    name: &str,
  ) -> CronResult<bool> {
    let removed = remove_job_in(self, tenant_id, Err((username, name))).await?;
    if removed && !tenant_has_cron_state(self, tenant_id).await? {
      self.hub.remove_tenant(tenant_id);
    }
    Ok(removed)
  }

  async fn try_claim(
    &self,
    req: CronClaimReq,
    takeover_ms: &mut Option<u64>,
  ) -> CronResult<Option<KvCronClaim>> {
    let fence = self.run_fence(req.tenant_id, req.job_id, req.fire_sec)?;
    if fence.epoch != req.owner_epoch {
      return Err(CronErr::EpochFenced);
    }
    let mut txn = CronKvTxn::begin(&self.kv).await.map_err(map_rel_err)?;
    let Some(mut job_row) = txn
      .get_job(&JobRowKey {
        tenant_id: req.tenant_id.get(),
        job_id: req.job_id.get(),
      })
      .await
      .map_err(map_rel_err)?
    else {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(CronErr::JobNotFound);
    };
    // Older rows may contain the maximum of unrelated shards. Only the current
    // tenant fence and the KV commit check authorize a claim.

    let run_key = RunRowKey {
      tenant_id: req.tenant_id.get(),
      job_id: req.job_id.get(),
      fire_sec: req.fire_sec,
    };
    let existing_run = txn.get_run(&run_key).await.map_err(map_rel_err)?;
    // Retain the original index position if the replacement fails to commit.
    *takeover_ms = existing_run
      .as_ref()
      .filter(|run| run.state == RUN_STATE_RUNNING && run.lease_until_ms <= req.now_ms)
      .map(|run| run.lease_until_ms);
    let lease_until_ms = req.now_ms.saturating_add(req.lease_ms.max(1));

    let run_row = match next_claim_run_row(&req, &mut job_row, existing_run, lease_until_ms) {
      Ok(Some(row)) => row,
      Ok(None) => {
        txn.rollback().await.map_err(map_rel_err)?;
        return Ok(None);
      }
      Err(err) => {
        txn.rollback().await.map_err(map_rel_err)?;
        return Err(err);
      }
    };

    job_row.owner_epoch = req.owner_epoch.get();
    job_row.lease_until_ms = lease_until_ms;
    job_row.updated_ms = req.now_ms;
    txn.put_job(&job_row).await.map_err(map_rel_err)?;
    txn.put_run(&run_row).await.map_err(map_rel_err)?;
    if let Err(err) = self.verify_fence(req.tenant_id, req.job_id, req.fire_sec, fence) {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(err);
    }
    match txn.commit().await {
      Ok(_) => {
        self.notify_committed(req.tenant_id);
        Ok(Some(KvCronClaim::new(
          CronClaim {
            tenant_id: req.tenant_id,
            job_id: req.job_id,
            fire_sec: req.fire_sec,
            owner_node: req.owner_node,
            shard: fence.shard,
            shard_owner: fence.owner,
            owner_epoch: fence.epoch,
            claim_gen: run_row.claim_gen,
            attempt: run_row.attempt,
          },
          self.store_id,
        )))
      }
      Err(RelErr::Kv(kv)) if matches!(kv.as_ref(), KvErr::KeyLocked) => Err(CronErr::KeyLocked),
      Err(err) if is_lease_conflict(&err) => Ok(None),
      Err(err) => Err(map_rel_err(err)),
    }
  }
}

struct CompleteRunDetail<'a> {
  claim: &'a KvCronClaim,
  finished_sec: i64,
  status: CronRunStatus,
  err_msg: Option<Box<str>>,
  job_pid: i32,
  return_message: String,
}

impl<S: KvStore + Clone> KvCronStore<S> {
  async fn complete_run_detail(&self, detail: CompleteRunDetail<'_>) -> CronResult<()> {
    let CompleteRunDetail {
      claim,
      finished_sec,
      status,
      err_msg,
      job_pid,
      return_message,
    } = detail;
    let state = match status {
      CronRunStatus::Succeeded => RUN_STATE_SUCCEEDED,
      CronRunStatus::Failed => RUN_STATE_FAILED,
      CronRunStatus::Running => {
        return Err(CronErr::Store(Box::from(
          "complete_run requires Succeeded or Failed status",
        )));
      }
    };
    if claim.store_id() != self.store_id {
      return Err(CronErr::ClaimFenced);
    }
    let fence = claim_fence(claim);
    self.verify_fence(claim.tenant_id, claim.job_id, claim.fire_sec, fence)?;
    let mut txn = CronKvTxn::begin(&self.kv).await.map_err(map_rel_err)?;
    let Some(mut row) = txn
      .get_run(&RunRowKey {
        tenant_id: claim.tenant_id.get(),
        job_id: claim.job_id.get(),
        fire_sec: claim.fire_sec,
      })
      .await
      .map_err(map_rel_err)?
    else {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(CronErr::ClaimFenced);
    };
    let in_flight =
      row.state == RUN_STATE_RUNNING || (row.state == RUN_STATE_ORPHANED && row.lease_until_ms > 0);
    if !in_flight || row.claim_gen != claim.claim_gen || row.node_id != claim.owner_node.get() {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(CronErr::ClaimFenced);
    }
    row.state = state;
    row.finished_sec = finished_sec;
    row.err_msg = err_msg.map(String::from);
    row.job_pid = job_pid;
    row.return_message = return_message;
    row.lease_until_ms = 0;
    txn.put_run(&row).await.map_err(map_rel_err)?;
    let job_key = JobRowKey {
      tenant_id: claim.tenant_id.get(),
      job_id: claim.job_id.get(),
    };
    if let Some(mut job) = txn.get_job(&job_key).await.map_err(map_rel_err)?
      && job.enabled
      && is_one_shot_expr(&job.expr)
    {
      job.enabled = false;
      job.next_fire_sec = 0;
      job.updated_ms = finished_sec.max(0).saturating_mul(1000) as u64;
      txn.put_job(&job).await.map_err(map_rel_err)?;
    }
    if let Err(err) = self.verify_fence(claim.tenant_id, claim.job_id, claim.fire_sec, fence) {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(err);
    }
    match txn.commit().await {
      Ok(_) => {
        self.invalidate_hints(claim.tenant_id);
        Ok(())
      }
      Err(RelErr::Kv(kv)) if matches!(kv.as_ref(), KvErr::KeyLocked) => Err(CronErr::KeyLocked),
      Err(err) if is_lease_conflict(&err) => Err(CronErr::ClaimFenced),
      Err(err) => Err(map_rel_err(err)),
    }
  }
}

impl<S: KvStore + Clone> CronStore for KvCronStore<S> {
  type Claim = KvCronClaim;

  async fn upsert_job(&self, job: CronJobMeta) -> CronResult<()> {
    validate_schedule(&job.expr, job.tz_offset_sec)?;
    let now_ms = clock::now_ms()?;
    let mut txn = CronKvTxn::begin(&self.kv).await.map_err(map_rel_err)?;
    let key = JobRowKey {
      tenant_id: job.tenant_id.get(),
      job_id: job.job_id.get(),
    };
    let existing = txn.get_job(&key).await.map_err(map_rel_err)?;
    if existing.is_none() {
      // Isolate any active runs left behind by an external row removal (such as
      // SQL `cron.unschedule`) before recreating the same `job_id`.
      mark_removed_job_orphans(&mut txn, job.tenant_id, job.job_id).await?;
    }
    let fence = self.row_fence(sys_table_id::CRON_JOB, &key)?;
    let row = job_to_row_at(&job, existing.as_ref(), fence.epoch.get(), now_ms);
    txn.put_job(&row).await.map_err(map_rel_err)?;
    txn.commit().await.map_err(map_rel_err)?;
    self.notify_committed(job.tenant_id);
    Ok(())
  }

  async fn remove_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    let key = JobRowKey {
      tenant_id: tenant_id.get(),
      job_id: job_id.get(),
    };
    let removed = remove_job_in(self, tenant_id, Ok(key)).await?;
    if removed && !tenant_has_cron_state(self, tenant_id).await? {
      self.hub.remove_tenant(tenant_id);
    }
    Ok(removed)
  }

  async fn get_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<Option<CronJobMeta>> {
    let txn = CronKvTxn::begin(&self.kv).await.map_err(map_rel_err)?;
    let row = txn
      .get_job(&JobRowKey {
        tenant_id: tenant_id.get(),
        job_id: job_id.get(),
      })
      .await
      .map_err(map_rel_err)?;
    txn.rollback().await.map_err(map_rel_err)?;
    row
      .map(|row| row_to_job(&row).and_then(check_job_contract))
      .transpose()
  }

  async fn list_job(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    let txn = CronKvTxn::begin(&self.kv).await.map_err(map_rel_err)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut out = Vec::new();
    let mut cursor = JobRowKey {
      tenant_id: tenant_id.get(),
      job_id: 0,
    }
    .to_handle()
    .into_vec();
    loop {
      let row_li = txn
        .scan_jobs(&shard, &cursor, LIST_JOB_BATCH)
        .await
        .map_err(map_rel_err)?;
      let page_cnt = row_li.len();
      let mut last_job_id = 0u64;
      for row in row_li {
        last_job_id = row.job_id;
        out.push(row_to_job(&row).and_then(check_job_contract)?);
      }
      if page_cnt < LIST_JOB_BATCH {
        break;
      }
      let Some(next_id) = last_job_id.checked_add(1) else {
        break;
      };
      cursor = JobRowKey {
        tenant_id: tenant_id.get(),
        job_id: next_id,
      }
      .to_handle()
      .into_vec();
    }
    txn.rollback().await.map_err(map_rel_err)?;
    out.sort_by_key(|job| job.job_id);
    Ok(out)
  }

  async fn poll_due(&self, now_sec: i64, limit: usize) -> CronResult<Vec<CronJobMeta>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let tenant_li = self.target_tenants().await?;
    let mut page = DuePage::new(now_sec, limit, self.due_cursor.take());
    let mut locked = false;
    for tenant_id in tenant_li {
      match self.poll_due_tenant(tenant_id, &mut page).await {
        Ok(()) => {}
        Err(CronErr::KeyLocked) => locked = true,
        Err(err) => return Err(err),
      }
    }
    page.finish(&self.due_cursor, locked)
  }

  async fn poll_expired_run(&self, now_ms: u64, limit: usize) -> CronResult<Vec<CronRunRecord>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let tenant_li = self.target_tenants().await?;
    let mut expired_li = BTreeMap::new();
    let batch_limit = limit.max(EXPIRED_SCAN_BATCH_MIN);
    let mut saw_key_locked = false;
    let mut cursor = ExpiredCursor {
      after: self.expired_cursor.get().next,
      next: None,
    };
    for tenant_id in tenant_li {
      match self
        .poll_expired_run_tenant(tenant_id, now_ms, limit, batch_limit, &mut cursor)
        .await
      {
        Ok(tenant_expired) => {
          for (lease_ms, rec) in tenant_expired {
            let key = (
              lease_ms,
              rec.tenant_id.get(),
              rec.job_id.get(),
              rec.fire_sec,
            );
            keep_earliest(&mut expired_li, limit, cursor.rank(key), rec);
          }
        }
        // Isolate single-tenant lock contention so sibling tenants keep recovering expired leases.
        Err(CronErr::KeyLocked) => {
          saw_key_locked = true;
          continue;
        }
        Err(err) => return Err(err),
      }
    }
    self.expired_cursor.set(cursor);
    if saw_key_locked && expired_li.is_empty() {
      return Err(CronErr::KeyLocked);
    }
    // A tenant that wrapped must not reclaim a slot ahead of a later tenant's
    // unvisited suffix. Restore lease order only after choosing the candidates.
    let split = if cursor.after.is_some() {
      expired_li
        .keys()
        .take_while(|(wrapped, _)| !*wrapped)
        .count()
    } else {
      0
    };
    let mut run_li: Vec<_> = expired_li.into_values().collect();
    run_li.rotate_left(split);
    Ok(run_li)
  }

  async fn claim_due(&self, req: CronClaimReq) -> CronResult<Option<KvCronClaim>> {
    let mut takeover_ms = None;
    let result = self.try_claim(req, &mut takeover_ms).await;
    if matches!(
      result,
      Ok(None) | Err(CronErr::KeyLocked | CronErr::JobNotFound)
    ) {
      if let Some(ms) = takeover_ms {
        let mut cursor = self.expired_cursor.get();
        cursor.resume_after((ms, req.tenant_id.get(), req.job_id.get(), req.fire_sec));
        self.expired_cursor.set(cursor);
      } else {
        self
          .due_cursor
          .set(self.due_cursor.get().on_skipped_claim(&req));
      }
    }
    result
  }

  async fn complete_run(
    &self,
    claim: &KvCronClaim,
    finished_sec: i64,
    status: CronRunStatus,
    err_msg: Option<Box<str>>,
  ) -> CronResult<()> {
    let return_message = err_msg
      .as_ref()
      .map_or_else(String::new, |msg| msg.to_string());
    self
      .complete_run_detail(CompleteRunDetail {
        claim,
        finished_sec,
        status,
        err_msg,
        job_pid: 0,
        return_message,
      })
      .await
  }

  async fn complete_run_with_outcome(
    &self,
    claim: &KvCronClaim,
    finished_sec: i64,
    status: CronRunStatus,
    outcome: CronExecOutcome,
  ) -> CronResult<()> {
    let err_msg = if status == CronRunStatus::Failed && !outcome.return_message.is_empty() {
      Some(outcome.return_message.clone())
    } else {
      None
    };
    self
      .complete_run_detail(CompleteRunDetail {
        claim,
        finished_sec,
        status,
        err_msg,
        job_pid: outcome.job_pid,
        return_message: outcome.return_message.to_string(),
      })
      .await
  }

  async fn list_run(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let txn = CronKvTxn::begin(&self.kv).await.map_err(map_rel_err)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let start = RunRowKey {
      tenant_id: tenant_id.get(),
      job_id: job_id.get(),
      fire_sec: i64::MIN,
    }
    .to_handle()
    .into_vec();
    let end = match before_fire_sec {
      Some(sec) => RunRowKey {
        tenant_id: tenant_id.get(),
        job_id: job_id.get(),
        fire_sec: sec,
      }
      .to_handle()
      .into_vec(),
      None => match job_id.get().checked_add(1) {
        Some(next_job_id) => RunRowKey {
          tenant_id: tenant_id.get(),
          job_id: next_job_id,
          fire_sec: i64::MIN,
        }
        .to_handle()
        .into_vec(),
        None => Vec::new(),
      },
    };
    let row_li = txn
      .scan_runs_reverse(&shard, &start, &end, limit)
      .await
      .map_err(map_rel_err)?;
    let mut out = Vec::with_capacity(row_li.len());
    for row in row_li {
      out.push(row_to_run(&row)?);
    }
    txn.rollback().await.map_err(map_rel_err)?;
    Ok(out)
  }
}
