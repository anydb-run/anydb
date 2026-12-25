//! `KvRelEngine`-backed shard-local cron metadata and due-time index over
//! R03 `cron_job` (20) and `cron_run` (21) static tables.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_rel_sys::{
  CRON_RUN_FAILED, CRON_RUN_RUNNING, CRON_RUN_SUCCEEDED, CronJobRow, CronJobRowKey, CronRunRow,
  CronRunRowKey,
};
use anydb_spi_cron::{
  CronClaim, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunRecord, CronRunStatus,
  CronStore,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  IndexRange, RelErr, RelIndex, RelKey, RelStaticTable, RelTxn, RowRange, ShardKey,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, Datum, IndexId, JobId, SchemaId, TenantId};
use anydb_store::{KvRelEngine, encode_spi_key_col};
use ihash::{HashSet, HashSetExt};

use crate::{
  codec::{
    build_rel_engine, decode_row_bytes, is_claim_conflict, job_to_row, map_rel_err, row_to_job,
    row_to_run,
  },
  discovery::{
    discover_colocated_tenants, earliest_due_sec_for, earliest_lease_ms_for, tenant_has_cron_state,
  },
};

const IDX_DUE: IndexId = IndexId::new(2);
const IDX_RUN_STATE_LEASE: IndexId = IndexId::new(1);
const LIST_JOB_BATCH: usize = 256;
const EXPIRED_SCAN_BATCH_MIN: usize = 64;

/// Matches OCC / uniqueness lease conflicts while excluding retryable `KvErr::KeyLocked`.
fn is_lease_conflict(err: &RelErr) -> bool {
  if matches!(err, RelErr::Kv(kv) if matches!(kv.as_ref(), KvErr::KeyLocked)) {
    return false;
  }
  is_claim_conflict(err)
    || matches!(err, RelErr::AlreadyExists(_))
    || matches!(err, RelErr::Kv(kv) if matches!(kv.as_ref(), KvErr::AlreadyExists))
}

/// Shard-local [`CronStore`] persisting jobs, runs, and per-tenant due index in `KvRelEngine`.
#[derive(Clone)]
pub struct KvCronStore<S> {
  rel: KvRelEngine<S>,
  configured_tenant_li: Rc<Vec<TenantId>>,
  active_tenants: Rc<RefCell<HashSet<TenantId>>>,
  discovered_once: Rc<Cell<bool>>,
  discovered_epoch: Rc<Cell<u64>>,
  full_discovery_cnt: Rc<Cell<u64>>,
}

impl<S: KvStore + Clone> KvCronStore<S> {
  /// Wraps a shard `KvStore` handle with R03 `cron_job` / `cron_run` static schemas.
  pub fn new(store: S) -> Self {
    Self {
      rel: build_rel_engine(store),
      configured_tenant_li: Rc::new(Vec::new()),
      active_tenants: Rc::new(RefCell::new(HashSet::new())),
      discovered_once: Rc::new(Cell::new(false)),
      discovered_epoch: Rc::new(Cell::new(0)),
      full_discovery_cnt: Rc::new(Cell::new(0)),
    }
  }

  /// Restricts scheduling and wake probes to an explicit tenant list (`O(K)` with zero full scan).
  pub fn with_tenants(store: S, tenant_li: Vec<TenantId>) -> Self {
    let epoch = store.epoch().get();
    Self {
      rel: build_rel_engine(store),
      configured_tenant_li: Rc::new(tenant_li),
      active_tenants: Rc::new(RefCell::new(HashSet::new())),
      discovered_once: Rc::new(Cell::new(true)),
      discovered_epoch: Rc::new(Cell::new(epoch)),
      full_discovery_cnt: Rc::new(Cell::new(0)),
    }
  }

  /// Exposes the authoritative store epoch.
  pub fn epoch(&self) -> u64 {
    self.rel.kv().epoch().get()
  }

  /// Returns how many full colocated tenant-discovery scans have executed on this handle.
  #[inline]
  pub fn full_discovery_cnt(&self) -> u64 {
    self.full_discovery_cnt.get()
  }

  /// Clears the cached cold-discovery flag so the next probe refreshes active tenants.
  pub fn refresh_tenants(&self) {
    self.discovered_once.set(false);
  }

  /// Returns active tenants tracked on this handle or discovered once per epoch from `anydb_store`.
  async fn target_tenants(&self, force_refresh: bool) -> CronResult<Vec<TenantId>> {
    if !self.configured_tenant_li.is_empty() {
      return Ok((*self.configured_tenant_li).clone());
    }
    let cur_epoch = self.rel.kv().epoch().get();
    if !force_refresh && self.discovered_once.get() && self.discovered_epoch.get() == cur_epoch {
      let mut out: Vec<TenantId> = self.active_tenants.borrow().iter().copied().collect();
      out.sort_unstable_by_key(|tid| tid.get());
      return Ok(out);
    }
    self
      .full_discovery_cnt
      .set(self.full_discovery_cnt.get().saturating_add(1));
    let discovered = discover_colocated_tenants(self.rel.kv()).await?;
    let mut active_only = Vec::new();
    for tid in discovered {
      if tenant_has_cron_state(&self.rel, tid).await? {
        active_only.push(tid);
      }
    }
    {
      let mut set = self.active_tenants.borrow_mut();
      set.clear();
      for &tid in &active_only {
        set.insert(tid);
      }
    }
    self.discovered_epoch.set(cur_epoch);
    self.discovered_once.set(true);
    Ok(active_only)
  }

  /// Seeks the earliest enabled `next_fire_sec` across active tenant shards in `O(active_tenants)`.
  pub async fn next_due_sec(&self) -> CronResult<Option<i64>> {
    let tenant_li = self.target_tenants(false).await?;
    earliest_due_sec_for(&self.rel, &tenant_li).await
  }

  /// Seeks the earliest active `Running` lease deadline in milliseconds across active tenants.
  pub async fn next_lease_expire_ms(&self) -> CronResult<Option<u64>> {
    let tenant_li = self.target_tenants(false).await?;
    earliest_lease_ms_for(&self.rel, &tenant_li).await
  }

  /// Returns the earliest timestamp in milliseconds when either a due job or an expired lease
  /// will require scheduling attention, probing only active cron tenants.
  pub async fn next_wake_ms(&self) -> CronResult<Option<u64>> {
    let tenant_li = self.target_tenants(false).await?;
    let due_ms = earliest_due_sec_for(&self.rel, &tenant_li)
      .await?
      .map(|sec| u64::try_from(sec).unwrap_or(0).saturating_mul(1000));
    let lease_ms = earliest_lease_ms_for(&self.rel, &tenant_li).await?;
    Ok(match (due_ms, lease_ms) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (a, b) => a.or(b),
    })
  }

  async fn poll_expired_run_tenant(
    &self,
    tenant_id: TenantId,
    now_ms: u64,
    limit: usize,
    batch_limit: usize,
  ) -> CronResult<Vec<(u64, CronRunRecord)>> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint1(CRON_RUN_RUNNING),
      ],
      &mut start,
    );
    let end = if let Some(next_ms) = now_ms.checked_add(1) {
      let mut buf = Vec::new();
      encode_spi_key_col(
        &[
          Datum::Uint8(tenant_id.get()),
          Datum::Uint1(CRON_RUN_RUNNING),
          Datum::Uint8(next_ms),
        ],
        &mut buf,
      );
      buf
    } else {
      ordkey::prefix_end(&start)
        .ok_or_else(|| CronErr::Store(Box::from("invalid expired scan upper bound")))?
    };

    let mut conflict_attempt = 0usize;
    loop {
      let mut txn = self
        .rel
        .begin(
          tenant_id,
          DatabaseId::new(0),
          SchemaId::new(0),
          sys_table_id::CRON_RUN,
        )
        .await
        .map_err(map_rel_err)?;
      let handle_li = RelIndex::range(
        &self.rel,
        &txn,
        sys_table_id::CRON_RUN,
        IDX_RUN_STATE_LEASE,
        &IndexRange {
          shard: shard.clone(),
          start: start.clone(),
          end: end.clone(),
          reverse: false,
          limit: batch_limit,
        },
      )
      .await
      .map_err(map_rel_err)?;
      let fetched = handle_li.len();
      let mut tenant_expired: Vec<(u64, CronRunRecord)> = Vec::new();
      let mut mutated = false;
      for handle in handle_li {
        let mut pk = CronRunRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
        pk.tenant_id = tenant_id.get();
        let Some(mut row) = CronRunRow::get(&txn, &pk).await.map_err(map_rel_err)? else {
          continue;
        };
        if row.state != CRON_RUN_RUNNING || row.lease_until_ms > now_ms {
          continue;
        }
        let job_exists = CronJobRow::get(
          &txn,
          &CronJobRowKey {
            tenant_id: tenant_id.get(),
            job_id: row.job_id,
          },
        )
        .await
        .map_err(map_rel_err)?
        .is_some();
        if job_exists {
          let lease_ms = row.lease_until_ms;
          tenant_expired.push((lease_ms, row_to_run(row)?));
          if tenant_expired.len() >= limit {
            break;
          }
        } else {
          // Transition orphan expired run to terminal Failed inside the same txn so it leaves
          // IDX_RUN_STATE_LEASE without deleting prior completed history or starving live runs.
          row.state = CRON_RUN_FAILED;
          row.ok = false;
          row.finished_sec = i64::try_from(now_ms / 1000).unwrap_or(0);
          row.lease_until_ms = 0;
          if row.err_msg.is_none() {
            row.err_msg = Some(String::from("job removed"));
          }
          CronRunRow::put(&mut txn, &row).await.map_err(map_rel_err)?;
          mutated = true;
        }
      }
      if mutated {
        match txn.commit().await {
          Ok(_) => {
            if tenant_expired.len() >= limit || fetched < batch_limit {
              return Ok(tenant_expired);
            }
            conflict_attempt = 0;
          }
          Err(RelErr::Kv(kv)) if matches!(kv.as_ref(), KvErr::KeyLocked) => {
            return Err(CronErr::KeyLocked);
          }
          Err(err) if is_lease_conflict(&err) && conflict_attempt < 3 => {
            conflict_attempt += 1;
            continue;
          }
          Err(err) if is_lease_conflict(&err) => return Ok(Vec::new()),
          Err(err) => return Err(map_rel_err(err)),
        }
      } else {
        txn.rollback().await.map_err(map_rel_err)?;
        return Ok(tenant_expired);
      }
    }
  }
}

impl<S: KvStore + Clone> CronStore for KvCronStore<S> {
  async fn upsert_job(&self, job: CronJobMeta) -> CronResult<()> {
    let mut txn = self
      .rel
      .begin(
        job.tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(map_rel_err)?;
    let existing = CronJobRow::get(
      &txn,
      &CronJobRowKey {
        tenant_id: job.tenant_id.get(),
        job_id: job.job_id.get(),
      },
    )
    .await
    .map_err(map_rel_err)?;
    let row = job_to_row(&job, existing.as_ref(), self.rel.kv().epoch().get());
    CronJobRow::put(&mut txn, &row).await.map_err(map_rel_err)?;
    txn.commit().await.map_err(map_rel_err)?;
    self.active_tenants.borrow_mut().insert(job.tenant_id);
    self.discovered_epoch.set(self.rel.kv().epoch().get());
    self.discovered_once.set(true);
    Ok(())
  }

  async fn remove_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    let mut txn = self
      .rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(map_rel_err)?;
    let key = CronJobRowKey {
      tenant_id: tenant_id.get(),
      job_id: job_id.get(),
    };
    if CronJobRow::get(&txn, &key)
      .await
      .map_err(map_rel_err)?
      .is_none()
    {
      txn.rollback().await.map_err(map_rel_err)?;
      return Ok(false);
    }
    CronJobRow::remove(&mut txn, &key)
      .await
      .map_err(map_rel_err)?;
    txn.commit().await.map_err(map_rel_err)?;
    if !tenant_has_cron_state(&self.rel, tenant_id).await? {
      self.active_tenants.borrow_mut().remove(&tenant_id);
    }
    Ok(true)
  }

  async fn get_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<Option<CronJobMeta>> {
    let txn = self
      .rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(map_rel_err)?;
    let row = CronJobRow::get(
      &txn,
      &CronJobRowKey {
        tenant_id: tenant_id.get(),
        job_id: job_id.get(),
      },
    )
    .await
    .map_err(map_rel_err)?;
    txn.rollback().await.map_err(map_rel_err)?;
    row.map(row_to_job).transpose()
  }

  async fn list_job(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    let txn = self
      .rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(map_rel_err)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut batch = anydb_spi_rel::RowBatch::new();
    let mut out = Vec::new();
    let mut cursor = CronJobRowKey {
      tenant_id: tenant_id.get(),
      job_id: 0,
    }
    .to_handle()
    .into_vec();
    loop {
      let range = RowRange::forward(shard.clone(), cursor, Vec::new(), LIST_JOB_BATCH);
      let mut scan = txn
        .scan(sys_table_id::CRON_JOB, &range)
        .await
        .map_err(map_rel_err)?;
      let mut page_cnt = 0usize;
      let mut last_job_id = 0u64;
      while anydb_spi_rel::RelScan::next_batch(&mut scan, &mut batch, LIST_JOB_BATCH)
        .await
        .map_err(map_rel_err)?
        > 0
      {
        for row_bytes in batch.iter() {
          let row: CronJobRow = decode_row_bytes(row_bytes.val)?;
          last_job_id = row.job_id;
          out.push(row_to_job(row)?);
          page_cnt += 1;
        }
      }
      if page_cnt < LIST_JOB_BATCH {
        break;
      }
      let Some(next_id) = last_job_id.checked_add(1) else {
        break;
      };
      cursor = CronJobRowKey {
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
    let tenant_li = self.target_tenants(false).await?;
    let mut due_li = Vec::new();
    for tenant_id in tenant_li {
      let txn = self
        .rel
        .begin(
          tenant_id,
          DatabaseId::new(0),
          SchemaId::new(0),
          sys_table_id::CRON_JOB,
        )
        .await
        .map_err(map_rel_err)?;
      let shard = ShardKey::from_u64(tenant_id.get());
      let mut start = Vec::new();
      encode_spi_key_col(
        &[Datum::Uint8(tenant_id.get()), Datum::Bool(true)],
        &mut start,
      );
      let end = if let Some(next_sec) = now_sec.checked_add(1) {
        let mut buf = Vec::new();
        encode_spi_key_col(
          &[
            Datum::Uint8(tenant_id.get()),
            Datum::Bool(true),
            Datum::Int8(next_sec),
          ],
          &mut buf,
        );
        buf
      } else {
        ordkey::prefix_end(&start)
          .ok_or_else(|| CronErr::Store(Box::from("invalid due scan upper bound")))?
      };
      let handle_li = RelIndex::range(
        &self.rel,
        &txn,
        sys_table_id::CRON_JOB,
        IDX_DUE,
        &IndexRange {
          shard,
          start,
          end,
          reverse: false,
          limit,
        },
      )
      .await
      .map_err(map_rel_err)?;
      for handle in handle_li {
        let mut pk = CronJobRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
        pk.tenant_id = tenant_id.get();
        if let Some(row) = CronJobRow::get(&txn, &pk).await.map_err(map_rel_err)?
          && row.enabled
          && row.next_fire_sec <= now_sec
        {
          due_li.push(row_to_job(row)?);
        }
      }
      txn.rollback().await.map_err(map_rel_err)?;
    }
    due_li.sort_by_key(|job| (job.next_fire_sec, job.tenant_id.get(), job.job_id.get()));
    due_li.truncate(limit);
    Ok(due_li)
  }

  async fn poll_expired_run(&self, now_ms: u64, limit: usize) -> CronResult<Vec<CronRunRecord>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let tenant_li = self.target_tenants(false).await?;
    let mut expired_li: Vec<(u64, CronRunRecord)> = Vec::new();
    let batch_limit = limit.max(EXPIRED_SCAN_BATCH_MIN);
    let mut saw_key_locked = false;
    let mut had_ok_tenant = false;
    for tenant_id in tenant_li {
      match self
        .poll_expired_run_tenant(tenant_id, now_ms, limit, batch_limit)
        .await
      {
        Ok(tenant_expired) => {
          had_ok_tenant = true;
          expired_li.extend(tenant_expired);
        }
        // Isolate single-tenant lock contention so sibling tenants keep recovering expired leases.
        Err(CronErr::KeyLocked) => {
          saw_key_locked = true;
          continue;
        }
        Err(err) => return Err(err),
      }
    }
    if saw_key_locked && !had_ok_tenant && expired_li.is_empty() {
      return Err(CronErr::KeyLocked);
    }
    expired_li.sort_by_key(|(lease_ms, rec)| {
      (
        *lease_ms,
        rec.tenant_id.get(),
        rec.job_id.get(),
        rec.fire_sec,
      )
    });
    expired_li.truncate(limit);
    Ok(expired_li.into_iter().map(|(_, rec)| rec).collect())
  }

  async fn claim_due(&self, req: CronClaimReq) -> CronResult<Option<CronClaim>> {
    if self.rel.kv().epoch() != req.owner_epoch {
      return Err(CronErr::EpochFenced);
    }
    let mut txn = self
      .rel
      .begin(
        req.tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(map_rel_err)?;
    let Some(mut job_row) = CronJobRow::get(
      &txn,
      &CronJobRowKey {
        tenant_id: req.tenant_id.get(),
        job_id: req.job_id.get(),
      },
    )
    .await
    .map_err(map_rel_err)?
    else {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(CronErr::JobNotFound);
    };
    if req.owner_epoch.get() < job_row.owner_epoch {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(CronErr::EpochFenced);
    }

    let run_key = CronRunRowKey {
      tenant_id: req.tenant_id.get(),
      job_id: req.job_id.get(),
      fire_sec: req.fire_sec,
    };
    let existing_run = CronRunRow::get(&txn, &run_key).await.map_err(map_rel_err)?;
    let lease_until_ms = req.now_ms.saturating_add(req.lease_ms.max(1));

    let (claim_gen, attempt, run_row) = if let Some(mut run_row) = existing_run {
      if run_row.state != CRON_RUN_RUNNING || run_row.lease_until_ms > req.now_ms {
        txn.rollback().await.map_err(map_rel_err)?;
        return Ok(None);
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
      (next_gen, next_attempt, run_row)
    } else {
      if !job_row.enabled || job_row.next_fire_sec != req.fire_sec {
        txn.rollback().await.map_err(map_rel_err)?;
        return Ok(None);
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
      (1, 1, run_row)
    };

    job_row.owner_epoch = req.owner_epoch.get();
    job_row.lease_until_ms = lease_until_ms;
    job_row.updated_ms = req.now_ms;
    CronJobRow::put(&mut txn, &job_row)
      .await
      .map_err(map_rel_err)?;
    CronRunRow::put(&mut txn, &run_row)
      .await
      .map_err(map_rel_err)?;
    if self.rel.kv().epoch() != req.owner_epoch {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(CronErr::EpochFenced);
    }
    match txn.commit().await {
      Ok(_) => {
        self.active_tenants.borrow_mut().insert(req.tenant_id);
        Ok(Some(CronClaim {
          tenant_id: req.tenant_id,
          job_id: req.job_id,
          fire_sec: req.fire_sec,
          owner_node: req.owner_node,
          owner_epoch: req.owner_epoch,
          claim_gen,
          attempt,
        }))
      }
      Err(RelErr::Kv(kv)) if matches!(kv.as_ref(), KvErr::KeyLocked) => Err(CronErr::KeyLocked),
      Err(err) if is_lease_conflict(&err) => Ok(None),
      Err(err) => Err(map_rel_err(err)),
    }
  }

  async fn complete_run(
    &self,
    claim: &CronClaim,
    finished_sec: i64,
    status: CronRunStatus,
    err_msg: Option<Box<str>>,
  ) -> CronResult<()> {
    let state = match status {
      CronRunStatus::Succeeded => CRON_RUN_SUCCEEDED,
      CronRunStatus::Failed => CRON_RUN_FAILED,
      CronRunStatus::Running => {
        return Err(CronErr::Store(Box::from(
          "complete_run requires Succeeded or Failed status",
        )));
      }
    };
    if self.rel.kv().epoch() != claim.owner_epoch {
      return Err(CronErr::EpochFenced);
    }
    let mut txn = self
      .rel
      .begin(
        claim.tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await
      .map_err(map_rel_err)?;
    let Some(mut row) = CronRunRow::get(
      &txn,
      &CronRunRowKey {
        tenant_id: claim.tenant_id.get(),
        job_id: claim.job_id.get(),
        fire_sec: claim.fire_sec,
      },
    )
    .await
    .map_err(map_rel_err)?
    else {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(CronErr::ClaimFenced);
    };
    if row.state != CRON_RUN_RUNNING
      || row.claim_gen != claim.claim_gen
      || row.node_id != claim.owner_node.get()
    {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(CronErr::ClaimFenced);
    }
    row.state = state;
    row.ok = matches!(status, CronRunStatus::Succeeded);
    row.finished_sec = finished_sec;
    row.err_msg = err_msg.map(String::from);
    row.lease_until_ms = 0;
    CronRunRow::put(&mut txn, &row).await.map_err(map_rel_err)?;
    if self.rel.kv().epoch() != claim.owner_epoch {
      txn.rollback().await.map_err(map_rel_err)?;
      return Err(CronErr::EpochFenced);
    }
    match txn.commit().await {
      Ok(_) => Ok(()),
      Err(RelErr::Kv(kv)) if matches!(kv.as_ref(), KvErr::KeyLocked) => Err(CronErr::KeyLocked),
      Err(err) if is_lease_conflict(&err) => Err(CronErr::ClaimFenced),
      Err(err) => Err(map_rel_err(err)),
    }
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
    let txn = self
      .rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await
      .map_err(map_rel_err)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let start = CronRunRowKey {
      tenant_id: tenant_id.get(),
      job_id: job_id.get(),
      fire_sec: i64::MIN,
    }
    .to_handle()
    .into_vec();
    let end = match before_fire_sec {
      Some(sec) => CronRunRowKey {
        tenant_id: tenant_id.get(),
        job_id: job_id.get(),
        fire_sec: sec,
      }
      .to_handle()
      .into_vec(),
      None => match job_id.get().checked_add(1) {
        Some(next_job_id) => CronRunRowKey {
          tenant_id: tenant_id.get(),
          job_id: next_job_id,
          fire_sec: i64::MIN,
        }
        .to_handle()
        .into_vec(),
        None => Vec::new(),
      },
    };
    let range = RowRange::reverse(shard, start, end, limit);
    let mut scan = txn
      .scan(sys_table_id::CRON_RUN, &range)
      .await
      .map_err(map_rel_err)?;
    let mut batch = anydb_spi_rel::RowBatch::new();
    let mut out = Vec::new();
    while anydb_spi_rel::RelScan::next_batch(&mut scan, &mut batch, limit)
      .await
      .map_err(map_rel_err)?
      > 0
    {
      for row_bytes in batch.iter() {
        let row: CronRunRow = decode_row_bytes(row_bytes.val)?;
        out.push(row_to_run(row)?);
        if out.len() >= limit {
          break;
        }
      }
      if out.len() >= limit {
        break;
      }
    }
    txn.rollback().await.map_err(map_rel_err)?;
    Ok(out)
  }
}
