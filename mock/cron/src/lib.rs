//! Deterministic in-memory simulator and conformance suite for `anydb_spi_cron`.

#![forbid(unsafe_code)]

pub mod conformance;

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet},
  ops::{Bound, Deref},
  rc::Rc,
};

use anydb_spi_cron::{
  CronClaim, CronClaimReq, CronErr, CronExecOutcome, CronJobMeta, CronResult, CronRunRecord,
  CronRunStatus, CronStore, CronTarget, is_one_shot_expr,
};
use anydb_spi_type::{Epoch, JobId, NodeId, ShardId, TenantId};
use ihash::{HashMap, HashMapExt};

const STORAGE_SHARD: ShardId = ShardId::new(1);
const STORAGE_OWNER: NodeId = NodeId::new(1);

thread_local! {
  static NEXT_STORE_ID: Cell<u64> = const { Cell::new(1) };
}

fn next_store_id() -> u64 {
  NEXT_STORE_ID.with(|cell| {
    let id = cell.get();
    cell.set(id.wrapping_add(1).max(1));
    id
  })
}

/// Read-only claim receipt issued exclusively by [`MockCronStore::claim_due`].
///
/// External callers can read claim metadata via [`Deref`] but cannot forge,
/// mutate, or mix receipts across independent stores:
///
/// ```compile_fail
/// use anydb_mock_cron::MockCronClaim;
/// use anydb_spi_cron::CronClaim;
/// use anydb_spi_type::{Epoch, JobId, NodeId, ShardId, TenantId};
///
/// let _forged = MockCronClaim {
///   inner: CronClaim {
///     tenant_id: TenantId::new(1).unwrap(),
///     job_id: JobId::new(1).unwrap(),
///     fire_sec: 100,
///     owner_node: NodeId::new(1),
///     shard: ShardId::new(1),
///     shard_owner: NodeId::new(1),
///     owner_epoch: Epoch::new(1),
///     claim_gen: 1,
///     attempt: 1,
///   },
///   store_id: 1,
/// };
/// ```
///
/// ```compile_fail
/// use anydb_mock_cron::MockCronClaim;
/// use anydb_spi_type::{Epoch, NodeId, ShardId};
///
/// fn rewrite(mut claim: MockCronClaim) {
///   claim.shard = ShardId::new(9);
///   claim.shard_owner = NodeId::new(9);
///   claim.owner_epoch = Epoch::new(99);
///   claim.claim_gen = 99;
/// }
/// ```
///
/// ```compile_fail
/// use anydb_mock_cron::MockCronStore;
/// use anydb_spi_cron::{CronClaim, CronRunStatus, CronStore};
/// use anydb_spi_type::{Epoch, JobId, NodeId, ShardId, TenantId};
///
/// async fn forge_raw(store: &MockCronStore) {
///   let forged = CronClaim {
///     tenant_id: TenantId::new(1).unwrap(),
///     job_id: JobId::new(1).unwrap(),
///     fire_sec: 100,
///     owner_node: NodeId::new(1),
///     shard: ShardId::new(1),
///     shard_owner: NodeId::new(1),
///     owner_epoch: Epoch::new(0),
///     claim_gen: 1,
///     attempt: 1,
///   };
///   let _ = store.complete_run(&forged, 101, CronRunStatus::Succeeded, None).await;
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MockCronClaim {
  inner: CronClaim,
  store_id: u64,
}

impl Deref for MockCronClaim {
  type Target = CronClaim;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.inner
  }
}

type DueKey = (i64, u64, u64);
type LeaseKey = (u64, u64, u64, i64);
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
  job_gen: u64,
}

struct RunSlot {
  rec: CronRunRecord,
  lease_until_ms: u64,
  job_gen: u64,
}

struct StoreState {
  store_id: u64,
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

  fn advance_job_schedule(&mut self, req: &CronClaimReq, job_enabled: bool, job_fire_sec: i64) {
    let key = (req.tenant_id, req.job_id);
    if job_enabled && job_fire_sec == req.fire_sec {
      self
        .due_map
        .remove(&due_key_of(job_fire_sec, req.tenant_id, req.job_id));
      self.due_map.insert(
        due_key_of(req.next_fire_sec, req.tenant_id, req.job_id),
        key,
      );
      if let Some(slot_mut) = self.job_map.get_mut(&key) {
        slot_mut.meta.next_fire_sec = req.next_fire_sec;
      }
    }
  }

  fn replace_running_lease(&mut self, req: &CronClaimReq, old_lease_ms: u64, new_lease_ms: u64) {
    if old_lease_ms > 0 {
      self.running_lease_map.remove(&(
        old_lease_ms,
        req.tenant_id.get(),
        req.job_id.get(),
        req.fire_sec,
      ));
    }
    self.running_lease_map.insert((
      new_lease_ms,
      req.tenant_id.get(),
      req.job_id.get(),
      req.fire_sec,
    ));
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
        store_id: next_store_id(),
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
  type Claim = MockCronClaim;

  async fn upsert_job(&self, job: CronJobMeta) -> CronResult<()> {
    job.validate_tz_offset()?;
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    let key = (job.tenant_id, job.job_id);
    let prev = state
      .job_map
      .get(&key)
      .map(|slot| (due_key(&slot.meta), slot.job_gen));
    let job_gen = match prev {
      Some((prev_due, existing_gen)) => {
        state.due_map.remove(&prev_due);
        existing_gen
      }
      None => {
        let allocated = state.next_job_gen;
        state.next_job_gen = state.next_job_gen.saturating_add(1);
        allocated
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
    state.job_map.insert(key, JobSlot { meta: job, job_gen });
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
    let mut out = Vec::new();
    let mut orphan_keys = Vec::new();
    for &(lease_ms, t_raw, j_raw, fire_sec) in state.running_lease_map.range(..=upper) {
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
          .get_or_insert_with(|| Box::from("orphaned"));
        if slot.rec.return_message.is_empty() {
          slot.rec.return_message = Box::from("orphaned");
        }
        slot.lease_until_ms = 0;
      }
    }
    Ok(out)
  }

  async fn claim_due(&self, req: CronClaimReq) -> CronResult<Option<MockCronClaim>> {
    let mut state = self.state.borrow_mut();
    state.maybe_fail()?;
    if req.owner_epoch != state.epoch {
      return Err(CronErr::EpochFenced);
    }
    let key = (req.tenant_id, req.job_id);
    let Some(slot) = state.job_map.get(&key) else {
      return Err(CronErr::JobNotFound);
    };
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
        let next_gen = existing
          .rec
          .claim_gen
          .checked_add(1)
          .ok_or(CronErr::ClaimExhausted)?;
        let next_attempt = existing.rec.attempt.saturating_add(1);
        state.advance_job_schedule(&req, job_enabled, job_fire_sec);
        let old_lease_ms = state
          .run_map
          .get_mut(&key)
          .and_then(|tree| tree.get_mut(&req.fire_sec))
          .map_or(0, |run_slot| {
            let prev = run_slot.lease_until_ms;
            run_slot.rec.claim_gen = next_gen;
            run_slot.rec.attempt = next_attempt;
            run_slot.rec.node_id = req.owner_node;
            run_slot.lease_until_ms = lease_until_ms;
            prev
          });
        state.replace_running_lease(&req, old_lease_ms, lease_until_ms);
        return Ok(Some(MockCronClaim {
          inner: CronClaim {
            tenant_id: req.tenant_id,
            job_id: req.job_id,
            fire_sec: req.fire_sec,
            owner_node: req.owner_node,
            shard: STORAGE_SHARD,
            shard_owner: STORAGE_OWNER,
            owner_epoch: req.owner_epoch,
            claim_gen: next_gen,
            attempt: next_attempt,
          },
          store_id: state.store_id,
        }));
      }
      orphan_prev = Some((existing.lease_until_ms, existing.rec.claim_gen));
    }

    if !job_enabled || job_fire_sec != req.fire_sec {
      return Ok(None);
    }
    let old_lease_ms = orphan_prev.map_or(0, |(ms, _)| ms);
    let claim_gen = orphan_prev
      .map_or(Some(1), |(_, prev_gen)| prev_gen.checked_add(1))
      .ok_or(CronErr::ClaimExhausted)?;
    state.advance_job_schedule(&req, job_enabled, job_fire_sec);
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
      job_pid: 0,
      return_message: Box::from(""),
    };
    state.run_map.entry(key).or_default().insert(
      req.fire_sec,
      RunSlot {
        rec,
        lease_until_ms,
        job_gen,
      },
    );
    state.replace_running_lease(&req, old_lease_ms, lease_until_ms);
    Ok(Some(MockCronClaim {
      inner: CronClaim {
        tenant_id: req.tenant_id,
        job_id: req.job_id,
        fire_sec: req.fire_sec,
        owner_node: req.owner_node,
        shard: STORAGE_SHARD,
        shard_owner: STORAGE_OWNER,
        owner_epoch: req.owner_epoch,
        claim_gen,
        attempt: 1,
      },
      store_id: state.store_id,
    }))
  }

  async fn complete_run(
    &self,
    claim: &MockCronClaim,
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
    if claim.store_id != state.store_id {
      return Err(CronErr::ClaimFenced);
    }
    if claim.owner_epoch != state.epoch
      || claim.shard != STORAGE_SHARD
      || claim.shard_owner != STORAGE_OWNER
    {
      return Err(CronErr::EpochFenced);
    }
    let key = (claim.tenant_id, claim.job_id);
    let old_lease_ms = {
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
      run_slot.rec.return_message = err_msg
        .as_ref()
        .map_or_else(|| Box::from(""), |msg| msg.clone());
      run_slot.rec.err_msg = err_msg;
      run_slot.lease_until_ms = 0;
      old_lease_ms
    };
    state.running_lease_map.remove(&(
      old_lease_ms,
      claim.tenant_id.get(),
      claim.job_id.get(),
      claim.fire_sec,
    ));
    let disabled_due = if let Some(job_slot) = state.job_map.get_mut(&key)
      && job_slot.meta.enabled
      && is_one_shot_expr(&job_slot.meta.expr)
    {
      let prev_due = due_key(&job_slot.meta);
      job_slot.meta.enabled = false;
      job_slot.meta.next_fire_sec = 0;
      Some(prev_due)
    } else {
      None
    };
    if let Some(prev_due) = disabled_due {
      state.due_map.remove(&prev_due);
    }
    Ok(())
  }

  async fn complete_run_with_outcome(
    &self,
    claim: &MockCronClaim,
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
      .complete_run(claim, finished_sec, status, err_msg)
      .await?;
    let mut state = self.state.borrow_mut();
    if let Some(slot) = state
      .run_map
      .get_mut(&(claim.tenant_id, claim.job_id))
      .and_then(|tree| tree.get_mut(&claim.fire_sec))
    {
      slot.rec.job_pid = outcome.job_pid;
      slot.rec.return_message = outcome.return_message;
    }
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
