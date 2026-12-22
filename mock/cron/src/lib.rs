//! Deterministic in-memory simulator and conformance suite for `anydb_spi_cron`.

#![forbid(unsafe_code)]

pub mod conformance;

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
};

use anydb_spi_cron::{CronErr, CronJobMeta, CronResult, CronRunRecord, CronStore, CronTarget};
use anydb_spi_type::{Epoch, JobId, TenantId};
use ihash::{HashMap, HashMapExt};

type DueKey = (i64, u64, u64);
type JobKey = (TenantId, JobId);
type TargetCall = (TenantId, JobId, i64);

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
  msg: Box<str>,
}

impl FaultState {
  fn take(&mut self) -> Option<Box<str>> {
    if self.remaining == 0 {
      return None;
    }
    self.remaining -= 1;
    Some(self.msg.clone())
  }
}

struct StoreState {
  epoch: Epoch,
  job_map: HashMap<JobKey, CronJobMeta>,
  due_map: BTreeMap<DueKey, JobKey>,
  run_map: HashMap<JobId, Vec<CronRunRecord>>,
  fault: Option<FaultState>,
}

impl StoreState {
  fn maybe_fail(&mut self) -> CronResult<()> {
    if let Some(fault) = &mut self.fault
      && let Some(msg) = fault.take()
    {
      if fault.remaining == 0 {
        self.fault = None;
      }
      return Err(CronErr::Store(msg));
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
        job_map: HashMap::new(),
        due_map: BTreeMap::new(),
        run_map: HashMap::new(),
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
        msg: msg.into(),
      });
    }
  }
}

impl CronStore for MockCronStore {
  async fn upsert_job(&self, job: CronJobMeta) -> CronResult<()> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    let key = (job.tenant_id, job.job_id);
    if let Some(prev) = state.job_map.get(&key) {
      let prev_due = due_key(prev);
      state.due_map.remove(&prev_due);
    }
    if job.enabled {
      state.due_map.insert(due_key(&job), key);
    }
    state.job_map.insert(key, job);
    Ok(())
  }

  async fn remove_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    let key = (tenant_id, job_id);
    let Some(prev) = state.job_map.remove(&key) else {
      return Ok(false);
    };
    state.due_map.remove(&due_key(&prev));
    Ok(true)
  }

  async fn get_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<Option<CronJobMeta>> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    Ok(state.job_map.get(&(tenant_id, job_id)).cloned())
  }

  async fn list_jobs(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    let mut job_li: Vec<CronJobMeta> = state
      .job_map
      .values()
      .filter(|job| job.tenant_id == tenant_id)
      .cloned()
      .collect();
    job_li.sort_by_key(|job| job.job_id);
    Ok(job_li)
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
      if let Some(job) = state.job_map.get(key)
        && job.enabled
      {
        out.push(job.clone());
        if out.len() >= limit {
          break;
        }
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
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    if owner_epoch < state.epoch {
      return Err(CronErr::EpochFenced);
    }
    let key = (tenant_id, job_id);
    let Some(job) = state.job_map.get_mut(&key) else {
      return Err(CronErr::JobNotFound);
    };
    let prev_fire_sec = job.next_fire_sec;
    let enabled = job.enabled;
    job.next_fire_sec = next_fire_sec;
    state
      .due_map
      .remove(&due_key_of(old_fire_sec, tenant_id, job_id));
    if prev_fire_sec != old_fire_sec {
      state
        .due_map
        .remove(&due_key_of(prev_fire_sec, tenant_id, job_id));
    }
    if enabled {
      state
        .due_map
        .insert(due_key_of(next_fire_sec, tenant_id, job_id), key);
    }
    Ok(())
  }

  async fn record_run(&self, rec: CronRunRecord) -> CronResult<()> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    state.run_map.entry(rec.job_id).or_default().push(rec);
    Ok(())
  }

  async fn list_runs(&self, job_id: JobId, limit: usize) -> CronResult<Vec<CronRunRecord>> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    if limit == 0 {
      return Ok(Vec::new());
    }
    let Some(run_li) = state.run_map.get(&job_id) else {
      return Ok(Vec::new());
    };
    Ok(run_li.iter().rev().take(limit).cloned().collect())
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
        msg: msg.into(),
      });
    }
  }
}

impl CronTarget for MockCronTarget {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let mut state = self.state.borrow_mut();
    state.call_li.push((job.tenant_id, job.job_id, fire_sec));
    if let Some(fault) = &mut state.fault
      && let Some(msg) = fault.take()
    {
      if fault.remaining == 0 {
        state.fault = None;
      }
      return Err(CronErr::Target(msg));
    }
    Ok(())
  }
}
