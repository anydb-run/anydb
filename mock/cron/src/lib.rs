//! Deterministic in-memory simulator and conformance suite for `anydb_spi_cron`.

#![forbid(unsafe_code)]

pub mod conformance;

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet},
  ops::Bound,
  rc::Rc,
};

use anydb_spi_cron::{
  CronClaim, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunRecord, CronRunStatus,
  CronStore, CronTarget,
};
use anydb_spi_type::{Epoch, JobId, TenantId};
use ihash::{HashMap, HashMapExt};

type DueKey = (i64, u64, u64);
type LeaseKey = (u64, u64, u64, i64);
type JobKey = (TenantId, JobId);
type TargetCall = (TenantId, JobId, i64);

const EXPIRED_SCAN_BATCH_MIN: usize = 64;

fn due_key(job: &CronJobMeta) -> DueKey {
  (job.next_fire_sec, job.tenant_id.get(), job.job_id.get())
}

fn due_key_of(fire_sec: i64, tenant_id: TenantId, job_id: JobId) -> DueKey {
  (fire_sec, tenant_id.get(), job_id.get())
}

/// Shareable single-core deterministic clock measured in Unix seconds.
#[derive(Clone)]
pub struct MockCronClock {
  now_sec: Rc<Cell<i64>>,
}

impl Default for MockCronClock {
  fn default() -> Self {
    Self::new(0)
  }
}

impl MockCronClock {
  /// Creates a clock starting at `initial_sec`.
  pub fn new(initial_sec: i64) -> Self {
    Self {
      now_sec: Rc::new(Cell::new(initial_sec)),
    }
  }

  /// Returns the current clock timestamp in seconds.
  pub fn now_sec(&self) -> i64 {
    self.now_sec.get()
  }

  /// Advances the clock by `delta_sec` using saturating arithmetic and returns the new value.
  pub fn advance_sec(&self, delta_sec: i64) -> i64 {
    let next = self.now_sec.get().saturating_add(delta_sec);
    self.now_sec.set(next);
    next
  }

  /// Sets the clock directly to `sec`.
  pub fn set_sec(&self, sec: i64) {
    self.now_sec.set(sec);
  }
}

struct FaultState {
  remaining: usize,
  err: CronErr,
}

impl FaultState {
  fn take(&mut self) -> Option<CronErr> {
    if self.remaining == 0 {
      return None;
    }
    self.remaining -= 1;
    Some(self.err.clone())
  }
}

struct JobSlot {
  meta: CronJobMeta,
  owner_epoch: u64,
  job_gen: u64,
}

struct RunSlot {
  rec: CronRunRecord,
  lease_until_ms: u64,
  job_gen: u64,
}

struct StoreState {
  epoch: Epoch,
  next_job_gen: u64,
  job_map: HashMap<JobKey, JobSlot>,
  tenant_jobs: HashMap<TenantId, BTreeSet<JobId>>,
  due_map: BTreeMap<DueKey, JobKey>,
  run_map: HashMap<JobKey, BTreeMap<i64, RunSlot>>,
  running_lease_map: BTreeSet<LeaseKey>,
  fault: Option<FaultState>,
}

impl StoreState {
  fn maybe_fail(&mut self) -> CronResult<()> {
    if let Some(fault) = &mut self.fault
      && let Some(err) = fault.take()
    {
      if fault.remaining == 0 {
        self.fault = None;
      }
      return Err(err);
    }
    Ok(())
  }
}

/// Shareable single-core in-memory implementation of [`CronStore`].
#[derive(Clone)]
pub struct MockCronStore {
  state: Rc<RefCell<StoreState>>,
}

impl Default for MockCronStore {
  fn default() -> Self {
    Self::new()
  }
}

impl MockCronStore {
  /// Creates an empty cron store starting at epoch `0`.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(StoreState {
        epoch: Epoch::new(0),
        next_job_gen: 1,
        job_map: HashMap::new(),
        tenant_jobs: HashMap::new(),
        due_map: BTreeMap::new(),
        run_map: HashMap::new(),
        running_lease_map: BTreeSet::new(),
        fault: None,
      })),
    }
  }

  /// Returns the current authoritative owner epoch.
  pub fn epoch(&self) -> Epoch {
    self.state.borrow().epoch
  }

  /// Sets the authoritative owner epoch enforced by `advance_schedule`.
  pub fn set_epoch(&self, epoch: Epoch) {
    self.state.borrow_mut().epoch = epoch;
  }

  /// Injects `CronErr::Store(msg)` for the next `n` store operations.
  pub fn fail_next_store(&self, n: usize, msg: impl Into<Box<str>>) {
    let mut state = self.state.borrow_mut();
    if n == 0 {
      state.fault = None;
    } else {
      state.fault = Some(FaultState {
        remaining: n,
        err: CronErr::Store(msg.into()),
      });
    }
  }

  /// Injects `CronErr::KeyLocked` for the next `n` store operations.
  pub fn fail_next_key_locked(&self, n: usize) {
    let mut state = self.state.borrow_mut();
    if n == 0 {
      state.fault = None;
    } else {
      state.fault = Some(FaultState {
        remaining: n,
        err: CronErr::KeyLocked,
      });
    }
  }
}

impl CronStore for MockCronStore {
  async fn upsert_job(&self, job: CronJobMeta) -> CronResult<()> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    let key = (job.tenant_id, job.job_id);
    let prev = state
      .job_map
      .get(&key)
      .map(|slot| (due_key(&slot.meta), slot.owner_epoch, slot.job_gen));
    let (prev_epoch, job_gen) = match prev {
      Some((prev_due, epoch, existing_gen)) => {
        state.due_map.remove(&prev_due);
        (epoch, existing_gen)
      }
      None => {
        let allocated = state.next_job_gen;
        state.next_job_gen = state.next_job_gen.saturating_add(1);
        (0, allocated)
      }
    };
    if job.enabled {
      state.due_map.insert(due_key(&job), key);
    }
    state
      .tenant_jobs
      .entry(job.tenant_id)
      .or_default()
      .insert(job.job_id);
    let epoch = prev_epoch.max(state.epoch.get());
    state.job_map.insert(
      key,
      JobSlot {
        meta: job,
        owner_epoch: epoch,
        job_gen,
      },
    );
    Ok(())
  }

  async fn remove_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    let key = (tenant_id, job_id);
    let Some(prev) = state.job_map.remove(&key) else {
      return Ok(false);
    };
    state.due_map.remove(&due_key(&prev.meta));
    if let Some(job_set) = state.tenant_jobs.get_mut(&tenant_id) {
      job_set.remove(&job_id);
      if job_set.is_empty() {
        state.tenant_jobs.remove(&tenant_id);
      }
    }
    Ok(true)
  }

  async fn get_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<Option<CronJobMeta>> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    Ok(
      state
        .job_map
        .get(&(tenant_id, job_id))
        .map(|slot| slot.meta.clone()),
    )
  }

  async fn list_job(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    let Some(job_ids) = state.tenant_jobs.get(&tenant_id) else {
      return Ok(Vec::new());
    };
    Ok(
      job_ids
        .iter()
        .filter_map(|&job_id| {
          state
            .job_map
            .get(&(tenant_id, job_id))
            .map(|slot| slot.meta.clone())
        })
        .collect(),
    )
  }

  async fn poll_due(&self, now_sec: i64, limit: usize) -> CronResult<Vec<CronJobMeta>> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    if limit == 0 {
      return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let upper = (now_sec, u64::MAX, u64::MAX);
    for (_, key) in state.due_map.range(..=upper) {
      if let Some(slot) = state.job_map.get(key)
        && slot.meta.enabled
      {
        out.push(slot.meta.clone());
        if out.len() >= limit {
          break;
        }
      }
    }
    Ok(out)
  }

  async fn poll_expired_run(&self, now_ms: u64, limit: usize) -> CronResult<Vec<CronRunRecord>> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    if limit == 0 {
      return Ok(Vec::new());
    }
    let upper = (now_ms, u64::MAX, u64::MAX, i64::MAX);
    let scan_budget = limit.max(EXPIRED_SCAN_BATCH_MIN);
    let mut out = Vec::new();
    let mut orphan_keys = Vec::new();
    for &(lease_ms, t_raw, j_raw, fire_sec) in
      state.running_lease_map.range(..=upper).take(scan_budget)
    {
      let (Some(tenant_id), Some(job_id)) = (TenantId::new(t_raw), JobId::new(j_raw)) else {
        orphan_keys.push((lease_ms, t_raw, j_raw, fire_sec));
        continue;
      };
      let key = (tenant_id, job_id);
      if let Some(job_slot) = state.job_map.get(&key)
        && let Some(slot) = state.run_map.get(&key).and_then(|tree| tree.get(&fire_sec))
        && job_slot.job_gen == slot.job_gen
      {
        out.push(slot.rec.clone());
        if out.len() >= limit {
          break;
        }
      } else {
        orphan_keys.push((lease_ms, t_raw, j_raw, fire_sec));
      }
    }
    let finished_sec = i64::try_from(now_ms / 1000).unwrap_or(0);
    for lease_key in orphan_keys {
      state.running_lease_map.remove(&lease_key);
      let (Some(tenant_id), Some(job_id)) = (TenantId::new(lease_key.1), JobId::new(lease_key.2))
      else {
        continue;
      };
      if let Some(slot) = state
        .run_map
        .get_mut(&(tenant_id, job_id))
        .and_then(|tree| tree.get_mut(&lease_key.3))
      {
        slot.rec.status = CronRunStatus::Failed;
        slot.rec.finished_sec = finished_sec;
        slot
          .rec
          .err_msg
          .get_or_insert_with(|| Box::from("job removed"));
        slot.lease_until_ms = 0;
      }
    }
    Ok(out)
  }

  async fn claim_due(&self, req: CronClaimReq) -> CronResult<Option<CronClaim>> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    if req.owner_epoch != state.epoch {
      return Err(CronErr::EpochFenced);
    }
    let key = (req.tenant_id, req.job_id);
    let Some(slot) = state.job_map.get(&key) else {
      return Err(CronErr::JobNotFound);
    };
    if req.owner_epoch.get() < slot.owner_epoch {
      return Err(CronErr::EpochFenced);
    }
    let job_fire_sec = slot.meta.next_fire_sec;
    let job_enabled = slot.meta.enabled;
    let job_gen = slot.job_gen;

    let lease_until_ms = req.now_ms.saturating_add(req.lease_ms.max(1));
    let mut orphan_prev: Option<(u64, u64)> = None;
    if let Some(existing) = state
      .run_map
      .get(&key)
      .and_then(|tree| tree.get(&req.fire_sec))
    {
      if existing.job_gen == job_gen {
        if existing.rec.status != CronRunStatus::Running || existing.lease_until_ms > req.now_ms {
          return Ok(None);
        }
        let next_gen = existing.rec.claim_gen.saturating_add(1);
        let next_attempt = existing.rec.attempt.saturating_add(1);
        if job_enabled && job_fire_sec == req.fire_sec {
          state
            .due_map
            .remove(&due_key_of(job_fire_sec, req.tenant_id, req.job_id));
          state.due_map.insert(
            due_key_of(req.next_fire_sec, req.tenant_id, req.job_id),
            key,
          );
          if let Some(slot_mut) = state.job_map.get_mut(&key) {
            slot_mut.meta.next_fire_sec = req.next_fire_sec;
            slot_mut.owner_epoch = req.owner_epoch.get();
          }
        } else if let Some(slot_mut) = state.job_map.get_mut(&key) {
          slot_mut.owner_epoch = req.owner_epoch.get();
        }
        let old_lease_ms = state
          .run_map
          .get_mut(&key)
          .and_then(|tree| tree.get_mut(&req.fire_sec))
          .map(|run_slot| {
            let prev = run_slot.lease_until_ms;
            run_slot.rec.claim_gen = next_gen;
            run_slot.rec.attempt = next_attempt;
            run_slot.rec.node_id = req.owner_node;
            run_slot.lease_until_ms = lease_until_ms;
            prev
          });
        if let Some(prev_ms) = old_lease_ms {
          state.running_lease_map.remove(&(
            prev_ms,
            req.tenant_id.get(),
            req.job_id.get(),
            req.fire_sec,
          ));
        }
        state.running_lease_map.insert((
          lease_until_ms,
          req.tenant_id.get(),
          req.job_id.get(),
          req.fire_sec,
        ));
        return Ok(Some(CronClaim {
          tenant_id: req.tenant_id,
          job_id: req.job_id,
          fire_sec: req.fire_sec,
          owner_node: req.owner_node,
          owner_epoch: req.owner_epoch,
          claim_gen: next_gen,
          attempt: next_attempt,
        }));
      }
      orphan_prev = Some((existing.lease_until_ms, existing.rec.claim_gen));
    }

    if !job_enabled || job_fire_sec != req.fire_sec {
      return Ok(None);
    }
    if let Some((old_lease_ms, _)) = orphan_prev
      && old_lease_ms > 0
    {
      state.running_lease_map.remove(&(
        old_lease_ms,
        req.tenant_id.get(),
        req.job_id.get(),
        req.fire_sec,
      ));
    }
    let claim_gen = orphan_prev.map_or(1, |(_, prev_gen)| prev_gen.saturating_add(1));
    state
      .due_map
      .remove(&due_key_of(job_fire_sec, req.tenant_id, req.job_id));
    state.due_map.insert(
      due_key_of(req.next_fire_sec, req.tenant_id, req.job_id),
      key,
    );
    if let Some(slot_mut) = state.job_map.get_mut(&key) {
      slot_mut.meta.next_fire_sec = req.next_fire_sec;
      slot_mut.owner_epoch = req.owner_epoch.get();
    }
    let rec = CronRunRecord {
      job_id: req.job_id,
      tenant_id: req.tenant_id,
      fire_sec: req.fire_sec,
      finished_sec: 0,
      status: CronRunStatus::Running,
      attempt: 1,
      node_id: req.owner_node,
      claim_gen,
      err_msg: None,
    };
    state.run_map.entry(key).or_default().insert(
      req.fire_sec,
      RunSlot {
        rec,
        lease_until_ms,
        job_gen,
      },
    );
    state.running_lease_map.insert((
      lease_until_ms,
      req.tenant_id.get(),
      req.job_id.get(),
      req.fire_sec,
    ));
    Ok(Some(CronClaim {
      tenant_id: req.tenant_id,
      job_id: req.job_id,
      fire_sec: req.fire_sec,
      owner_node: req.owner_node,
      owner_epoch: req.owner_epoch,
      claim_gen,
      attempt: 1,
    }))
  }

  async fn complete_run(
    &self,
    claim: &CronClaim,
    finished_sec: i64,
    status: CronRunStatus,
    err_msg: Option<Box<str>>,
  ) -> CronResult<()> {
    if matches!(status, CronRunStatus::Running) {
      return Err(CronErr::Store(Box::from(
        "complete_run requires Succeeded or Failed status",
      )));
    }
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    if claim.owner_epoch != state.epoch {
      return Err(CronErr::EpochFenced);
    }
    let key = (claim.tenant_id, claim.job_id);
    let Some(run_slot) = state
      .run_map
      .get_mut(&key)
      .and_then(|tree| tree.get_mut(&claim.fire_sec))
    else {
      return Err(CronErr::ClaimFenced);
    };
    if run_slot.rec.status != CronRunStatus::Running
      || run_slot.rec.claim_gen != claim.claim_gen
      || run_slot.rec.node_id != claim.owner_node
    {
      return Err(CronErr::ClaimFenced);
    }
    let old_lease_ms = run_slot.lease_until_ms;
    run_slot.rec.status = status;
    run_slot.rec.finished_sec = finished_sec;
    run_slot.rec.err_msg = err_msg;
    run_slot.lease_until_ms = 0;
    state.running_lease_map.remove(&(
      old_lease_ms,
      claim.tenant_id.get(),
      claim.job_id.get(),
      claim.fire_sec,
    ));
    Ok(())
  }

  async fn list_run(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    if limit == 0 {
      return Ok(Vec::new());
    }
    let Some(run_tree) = state.run_map.get(&(tenant_id, job_id)) else {
      return Ok(Vec::new());
    };
    let upper = match before_fire_sec {
      Some(sec) => Bound::Excluded(sec),
      None => Bound::Unbounded,
    };
    Ok(
      run_tree
        .range((Bound::Unbounded, upper))
        .rev()
        .take(limit)
        .map(|(_, slot)| slot.rec.clone())
        .collect(),
    )
  }
}

struct TargetState {
  call_li: Vec<TargetCall>,
  fault: Option<FaultState>,
}

/// Shareable single-core recording implementation of [`CronTarget`].
#[derive(Clone)]
pub struct MockCronTarget {
  state: Rc<RefCell<TargetState>>,
}

impl Default for MockCronTarget {
  fn default() -> Self {
    Self::new()
  }
}

impl MockCronTarget {
  /// Creates a target recorder with no pending fault injection.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(TargetState {
        call_li: Vec::new(),
        fault: None,
      })),
    }
  }

  /// Returns a snapshot of all recorded `(tenant_id, job_id, fire_sec)` calls.
  pub fn call_li(&self) -> Vec<TargetCall> {
    self.state.borrow().call_li.clone()
  }

  /// Clears recorded invocations.
  pub fn clear_call_li(&self) {
    self.state.borrow_mut().call_li.clear();
  }

  /// Injects `CronErr::Target(msg)` for the next `n` executions (invocations are still recorded).
  pub fn fail_next_target(&self, n: usize, msg: impl Into<Box<str>>) {
    let mut state = self.state.borrow_mut();
    if n == 0 {
      state.fault = None;
    } else {
      state.fault = Some(FaultState {
        remaining: n,
        err: CronErr::Target(msg.into()),
      });
    }
  }
}

impl CronTarget for MockCronTarget {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let mut state = self.state.borrow_mut();
    state.call_li.push((job.tenant_id, job.job_id, fire_sec));
    if let Some(fault) = &mut state.fault
      && let Some(err) = fault.take()
    {
      if fault.remaining == 0 {
        state.fault = None;
      }
      return Err(err);
    }
    Ok(())
  }
}
