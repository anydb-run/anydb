//! Core 0 cross-pool background rebalance scheduler with checkpointing and single-owner lease (`SR1_02`).

mod adapter;

use core::time::Duration;
use std::{cell::RefCell, rc::Rc};

use anydb_net::Shutdown;
use anydb_obj_heal::{
  HealBudget, HealBudgetCfg, HealErr, HioClock, PoolRebalancer, RebalanceCfg, RebalanceCheckpoint,
  RebalanceTarget, SharedIoBudget,
};
use anydb_obj_pool::{PoolCluster, PoolErr, PoolState};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::PoolId;
use hio_ctrl::{BackoffState, ExpBackoff};
use hio_exec::{Either, cold_pin, select, sleep, try_spawn_local_in, yield_now};
use hio_sync::Notify;
use log::{debug, warn};
use serde::Serialize;

use self::adapter::{PoolRebalanceDst, PoolRebalanceSrc, PoolRebalanceSwitch, RelocatePassState};
use super::ec_pool::{GcClusterCoord, default_cluster_coord};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    bootstrap::ListenerHandle,
    obj_adapter::{NodeObjDrive, NodePoolMetaStore},
    sched::BACKGROUND_GROUP,
  },
};

/// Distributed lease key serializing cross-pool rebalance across cluster hosts.
pub const REBALANCE_LEASE_KEY: &str = "sys/heal/rebalance/lease";
const REBALANCE_CKPT_PREFIX: &str = "sys/heal/rebalance/";
const DEFAULT_REBALANCE_INITIAL_DELAY: Duration = Duration::from_secs(2);
const DEFAULT_REBALANCE_IDLE_INTERVAL: Duration = Duration::from_secs(2);
const DEFAULT_REBALANCE_ACTIVE_PAUSE: Duration = Duration::from_millis(5);
const DEFAULT_REBALANCE_RETRY_BACKOFF: Duration = Duration::from_millis(250);
const DEFAULT_REBALANCE_MAX_BACKOFF: Duration = Duration::from_secs(5);

thread_local! {
  static REBALANCE_REGISTRY: RefCell<Vec<(usize, EcRebalanceObs, Rc<Notify>)>> =
    const { RefCell::new(Vec::new()) };
}

fn rebalance_ckpt_key(pool_id: PoolId) -> Result<ObjKey> {
  ObjKey::parse(&format!("{REBALANCE_CKPT_PREFIX}{}/v1", pool_id.0))
    .map_err(|err| Error::Server(format!("invalid rebalance checkpoint key: {err}")))
}

struct RegistryGuard {
  instance_id: usize,
  obs: EcRebalanceObs,
}

impl Drop for RegistryGuard {
  fn drop(&mut self) {
    REBALANCE_REGISTRY.with(|reg| {
      reg.borrow_mut().retain(|(id, entry_obs, _)| {
        *id != self.instance_id || !Rc::ptr_eq(&entry_obs.inner, &self.obs.inner)
      });
    });
  }
}

fn register_rebalance_handle(
  instance_id: usize,
  obs: EcRebalanceObs,
  wake: Rc<Notify>,
) -> RegistryGuard {
  REBALANCE_REGISTRY.with(|reg| {
    let mut reg = reg.borrow_mut();
    reg.retain(|(id, ..)| *id != instance_id);
    reg.push((instance_id, obs.clone(), wake));
  });
  RegistryGuard { instance_id, obs }
}

/// Wakes the background rebalance loop registered for `pool`, if any.
pub(crate) fn wake_rebalance<B, M>(pool: &PoolCluster<B, M>) {
  let target_id = pool.instance_id();
  let notify = REBALANCE_REGISTRY.with(|reg| {
    reg
      .borrow()
      .iter()
      .find(|(id, ..)| *id == target_id)
      .map(|(_, _, n)| Rc::clone(n))
  });
  if let Some(n) = notify {
    n.notify_one();
  }
}

/// Returns the latest rebalance snapshot for `pool`, enriched with live draining pool IDs.
#[must_use]
pub(crate) fn rebalance_snapshot<B, M>(pool: &PoolCluster<B, M>) -> EcRebalanceSnapshot {
  let target_id = pool.instance_id();
  let mut snap = REBALANCE_REGISTRY.with(|reg| {
    reg
      .borrow()
      .iter()
      .find(|(id, ..)| *id == target_id)
      .map(|(_, obs, _)| obs.snapshot())
      .unwrap_or_default()
  });
  snap.draining_pool_li = pool
    .list_draining_pools()
    .into_iter()
    .map(|p| p.0)
    .collect();
  snap.active = !snap.draining_pool_li.is_empty() && !snap.stopped;
  snap
}

/// Serializable progress snapshot exposed by `GET /api/v1/obj/pool/rebalance`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct EcRebalanceSnapshot {
  /// Whether any draining pool is currently active and the scheduler is running.
  pub active: bool,
  /// Pool IDs currently in `Draining` state waiting for or undergoing migration.
  pub draining_pool_li: Vec<u32>,
  /// Pool ID processed in the latest scheduler pass, if any.
  pub current_pool_id: Option<u32>,
  /// Cumulative objects successfully relocated and switched out of draining pools.
  pub migrated_objs: u64,
  /// Cumulative payload bytes successfully relocated.
  pub migrated_bytes: u64,
  /// Cumulative objects skipped due to conflicts or concurrent mutations.
  pub skipped_objs: u64,
  /// Cumulative destination content conflicts observed.
  pub conflicts: u64,
  /// Cumulative source version conflicts observed under concurrent writes/deletes.
  pub version_conflicts: u64,
  /// Cumulative previously committed switch records cleaned up during recovery.
  pub cleaned_up: u64,
  /// Cumulative draining pools transitioned to `Decommissioned`.
  pub decommissioned_pools: u64,
  /// Cumulative scheduler pass errors retried after backoff.
  pub errors: u64,
  /// Diagnostic message from the latest error, if any.
  pub last_error: Option<String>,
  /// Cumulative batches executed for the latest pool checkpoint.
  pub batch_cnt: u64,
  /// Whether the latest pool checkpoint reached end-of-listing.
  pub completed: bool,
  /// Whether the scheduler loop exited cleanly on shutdown.
  pub stopped: bool,
}

#[derive(Default)]
struct EcRebalanceObsInner {
  snap: RefCell<EcRebalanceSnapshot>,
  notify: Notify,
}

/// Single-core explicit observer handle for [`ObjRebalanceLoopCfg`].
#[derive(Clone, Default)]
pub struct EcRebalanceObs {
  inner: Rc<EcRebalanceObsInner>,
}

impl EcRebalanceObs {
  /// Creates a zeroed rebalance observer handle.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Returns a cloned copy of the latest rebalance telemetry snapshot.
  #[must_use]
  pub fn snapshot(&self) -> EcRebalanceSnapshot {
    self.inner.snap.borrow().clone()
  }

  /// Awaits until `pred` evaluates to `true` for the latest observed snapshot.
  pub async fn wait_until(
    &self,
    mut pred: impl FnMut(&EcRebalanceSnapshot) -> bool,
  ) -> EcRebalanceSnapshot {
    loop {
      let cur = self.snapshot();
      if pred(&cur) {
        return cur;
      }
      self.inner.notify.notified().await;
    }
  }

  fn update(&self, f: impl FnOnce(&mut EcRebalanceSnapshot)) {
    f(&mut self.inner.snap.borrow_mut());
    self.inner.notify.notify_waiter_li();
  }

  fn record_ckpt(&self, pool_id: PoolId, ckpt: &RebalanceCheckpoint, draining_li: Vec<u32>) {
    self.update(|s| {
      s.active = !draining_li.is_empty();
      s.draining_pool_li = draining_li;
      s.current_pool_id = Some(pool_id.0);
      s.migrated_objs = ckpt.total.migrated as u64;
      s.migrated_bytes = ckpt.total.bytes_moved;
      s.skipped_objs = ckpt.total.skipped as u64;
      s.conflicts = ckpt.total.conflicts as u64;
      s.version_conflicts = ckpt.total.version_conflicts as u64;
      s.cleaned_up = ckpt.total.cleaned_up as u64;
      s.batch_cnt = ckpt.batch_cnt as u64;
      s.completed = ckpt.completed;
      s.last_error = None;
    });
  }

  fn record_decommissioned(&self, pool_id: PoolId, ckpt: &RebalanceCheckpoint) {
    self.update(|s| {
      s.current_pool_id = None;
      s.migrated_objs = ckpt.total.migrated as u64;
      s.migrated_bytes = ckpt.total.bytes_moved;
      s.skipped_objs = ckpt.total.skipped as u64;
      s.conflicts = ckpt.total.conflicts as u64;
      s.version_conflicts = ckpt.total.version_conflicts as u64;
      s.cleaned_up = ckpt.total.cleaned_up as u64;
      s.batch_cnt = ckpt.batch_cnt as u64;
      s.completed = true;
      s.decommissioned_pools = s.decommissioned_pools.saturating_add(1);
      s.draining_pool_li.retain(|&id| id != pool_id.0);
      s.active = !s.draining_pool_li.is_empty();
      s.last_error = None;
    });
  }

  fn record_error(&self, pool_id: Option<PoolId>, msg: String) {
    self.update(|s| {
      s.current_pool_id = pool_id.map(|p| p.0);
      s.errors = s.errors.saturating_add(1);
      s.last_error = Some(msg);
    });
  }

  fn mark_stopped(&self) {
    self.update(|s| {
      s.active = false;
      s.stopped = true;
    });
  }
}

/// Cadence, backoff, and rate-budget settings for [`spawn_ec_rebalance_loop_with_cfg`].
#[derive(Clone)]
pub struct ObjRebalanceLoopCfg {
  /// Delay before running the first rebalance check after startup.
  pub initial_delay: Duration,
  /// Idle wait interval when no draining pool requires work.
  pub idle_interval: Duration,
  /// Short cooperative pause between consecutive active migration batches.
  pub active_pause: Duration,
  /// Base retry backoff after errors or missing writable target pool.
  pub retry_backoff: Duration,
  /// Upper bound on exponential retry backoff.
  pub max_backoff: Duration,
  /// Per-pass object and byte migration limits.
  pub rebalance: RebalanceCfg,
  /// Shared foreground-aware rate budget configuration.
  pub budget: HealBudgetCfg,
  /// Optional shared foreground/background I/O pressure handle.
  pub io_budget: Option<SharedIoBudget>,
  /// Optional explicit single-core observer handle.
  pub obs: Option<EcRebalanceObs>,
  /// Optional preferred destination pool ID override.
  pub preferred_dst_pool: Option<PoolId>,
}

impl Default for ObjRebalanceLoopCfg {
  fn default() -> Self {
    Self {
      initial_delay: DEFAULT_REBALANCE_INITIAL_DELAY,
      idle_interval: DEFAULT_REBALANCE_IDLE_INTERVAL,
      active_pause: DEFAULT_REBALANCE_ACTIVE_PAUSE,
      retry_backoff: DEFAULT_REBALANCE_RETRY_BACKOFF,
      max_backoff: DEFAULT_REBALANCE_MAX_BACKOFF,
      rebalance: RebalanceCfg::default(),
      budget: HealBudgetCfg {
        rate_byte_per_sec: Some(128 * 1024 * 1024),
        burst_byte: Some(2 * 1024 * 1024),
        ..HealBudgetCfg::default()
      },
      io_budget: None,
      obs: None,
      preferred_dst_pool: None,
    }
  }
}

impl ObjRebalanceLoopCfg {
  /// Attaches a shared foreground/background I/O pressure handle.
  #[must_use]
  pub fn with_io_budget(mut self, io_budget: SharedIoBudget) -> Self {
    self.io_budget = Some(io_budget);
    self
  }

  /// Overrides per-pass [`RebalanceCfg`].
  #[must_use]
  pub fn with_rebalance(mut self, rebalance: RebalanceCfg) -> Self {
    self.rebalance = rebalance;
    self
  }

  /// Overrides shared [`HealBudgetCfg`].
  #[must_use]
  pub fn with_budget(mut self, budget: HealBudgetCfg) -> Self {
    self.budget = budget;
    self
  }

  /// Attaches an explicit [`EcRebalanceObs`] observer handle.
  #[must_use]
  pub fn with_obs(mut self, obs: EcRebalanceObs) -> Self {
    self.obs = Some(obs);
    self
  }

  /// Pins a preferred destination pool ID for relocated objects.
  #[must_use]
  pub fn with_preferred_dst_pool(mut self, pool_id: PoolId) -> Self {
    self.preferred_dst_pool = Some(pool_id);
    self
  }
}

async fn wait_wake_or_stop(stop: &Shutdown, wake: &Notify, delay: Duration) -> bool {
  if stop.hit() {
    return true;
  }
  if delay.is_zero() {
    yield_now().await;
    return stop.hit();
  }
  matches!(
    select(stop.wait(), select(wake.notified(), sleep(delay))).await,
    Either::Left(())
  )
}

enum PassOutcome {
  Idle,
  Progress,
  Decommissioned,
  Retry,
}

struct RebalanceLoopState<B, M> {
  pool: PoolCluster<B, M>,
  meta_store: M,
  stop: Shutdown,
  wake: Rc<Notify>,
  cfg: ObjRebalanceLoopCfg,
  obs: EcRebalanceObs,
  budget: HealBudget<SharedIoBudget, HioClock>,
  retry_backoff: Option<BackoffState>,
  coord: Option<GcClusterCoord<M>>,
}

impl<B, M> RebalanceLoopState<B, M>
where
  B: ObjStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  fn new(
    pool: PoolCluster<B, M>,
    meta_store: M,
    stop: Shutdown,
    cfg: ObjRebalanceLoopCfg,
    coord: Option<GcClusterCoord<M>>,
  ) -> Self {
    let obs = cfg.obs.clone().unwrap_or_default();
    let pressure = cfg
      .io_budget
      .clone()
      .unwrap_or_else(|| SharedIoBudget::new(0));
    let budget = HealBudget::with_pressure(cfg.budget, pressure);
    let retry_backoff = (!cfg.retry_backoff.is_zero() && !cfg.max_backoff.is_zero())
      .then(|| ExpBackoff::from_duration(cfg.retry_backoff, cfg.max_backoff).state());
    Self {
      pool,
      meta_store,
      stop,
      wake: Rc::new(Notify::new()),
      cfg,
      obs,
      budget,
      retry_backoff,
      coord,
    }
  }

  fn next_retry_wait(&mut self) -> Duration {
    self
      .retry_backoff
      .as_mut()
      .map_or(Duration::ZERO, BackoffState::next_delay)
  }

  fn reset_backoff(&mut self) {
    if let Some(ref mut backoff) = self.retry_backoff {
      backoff.reset();
    }
  }

  async fn run_pool_step(&mut self, pool_id: PoolId, draining_li: Vec<u32>) -> PassOutcome {
    if self.pool.pool_state(pool_id) != Some(PoolState::Draining) {
      return PassOutcome::Idle;
    }
    if !self.pool.has_writable_pool_except(pool_id) {
      self.obs.record_error(
        Some(pool_id),
        format!(
          "no writable destination pool available to drain pool {}",
          pool_id.0
        ),
      );
      return PassOutcome::Retry;
    }
    let ckpt_key = match rebalance_ckpt_key(pool_id) {
      Ok(key) => key,
      Err(err) => {
        self.obs.record_error(Some(pool_id), err.to_string());
        return PassOutcome::Retry;
      }
    };
    let rebalancer =
      PoolRebalancer::new(self.cfg.rebalance).with_allow_oversized_single_stream(true);
    let mut ckpt = match rebalancer
      .load_checkpoint(&self.meta_store, &ckpt_key)
      .await
    {
      Ok(opt) => opt.unwrap_or_default(),
      Err(err) => {
        warn!(
          "load rebalance checkpoint for pool {} failed: {err}",
          pool_id.0
        );
        self.obs.record_error(Some(pool_id), err.to_string());
        return PassOutcome::Retry;
      }
    };
    if ckpt.completed {
      match self.pool.has_live_objects_in_pool(pool_id).await {
        Ok(false) => match self.pool.has_pending_gc_or_handoff(pool_id).await {
          Ok(false) => match self.pool.decommission_pool_persisted(pool_id).await {
            Ok(_) | Err(PoolErr::InvalidStateTransition { .. }) => {
              self.obs.record_decommissioned(pool_id, &ckpt);
              return PassOutcome::Decommissioned;
            }
            Err(err) => {
              warn!("decommission drained pool {} failed: {err}", pool_id.0);
              self.obs.record_error(Some(pool_id), err.to_string());
              return PassOutcome::Retry;
            }
          },
          Ok(true) => {
            debug!(
              "deferring decommission of drained pool {} until pending gc completes",
              pool_id.0
            );
            return PassOutcome::Retry;
          }
          Err(err) => {
            warn!(
              "verify pending gc for drained pool {} failed: {err}",
              pool_id.0
            );
            self.obs.record_error(Some(pool_id), err.to_string());
            return PassOutcome::Retry;
          }
        },
        Ok(true) => {
          ckpt.next_cursor = None;
          ckpt.completed = false;
        }
        Err(err) => {
          warn!("verify zero refs for pool {} failed: {err}", pool_id.0);
          self.obs.record_error(Some(pool_id), err.to_string());
          return PassOutcome::Retry;
        }
      }
    }

    self.budget.reset_pass();
    let prev_cursor = ckpt.next_cursor.clone();
    let pass_state = Rc::new(RefCell::new(RelocatePassState::default()));
    let src = PoolRebalanceSrc {
      pool: self.pool.clone(),
      src_pool_id: pool_id,
      pass_state: Rc::clone(&pass_state),
    };
    let dst = PoolRebalanceDst {
      pool: self.pool.clone(),
      src_pool_id: pool_id,
      preferred_dst_pool: self.cfg.preferred_dst_pool,
      pass_state: Rc::clone(&pass_state),
    };
    let switch = PoolRebalanceSwitch {
      pool: self.pool.clone(),
      src_pool_id: pool_id,
      pass_state: Rc::clone(&pass_state),
    };
    let res = rebalancer
      .rebalance_stream_budgeted(
        RebalanceTarget::new(&src, &dst, &switch, ""),
        &mut ckpt,
        &mut self.budget,
      )
      .await;
    RelocatePassState::discard_uncommitted(&pass_state, &self.pool).await;
    let stats = match res {
      Ok(stats) => stats,
      Err(err) => {
        if matches!(err, HealErr::Obj(ref msg) if msg.contains("conflict")) {
          debug!(
            "rebalance batch for pool {} hit transient conflict: {err}",
            pool_id.0
          );
        } else {
          warn!("rebalance batch for pool {} failed: {err}", pool_id.0);
        }
        self.obs.record_error(Some(pool_id), err.to_string());
        return PassOutcome::Retry;
      }
    };
    if let Err(err) = rebalancer
      .save_checkpoint(&self.meta_store, &ckpt_key, &ckpt)
      .await
    {
      warn!(
        "save rebalance checkpoint for pool {} failed: {err}",
        pool_id.0
      );
      self.obs.record_error(Some(pool_id), err.to_string());
      return PassOutcome::Retry;
    }
    self.obs.record_ckpt(pool_id, &ckpt, draining_li);
    let cursor_advanced = ckpt.next_cursor != prev_cursor;
    if ckpt.completed
      || cursor_advanced
      || stats.migrated > 0
      || stats.cleaned_up > 0
      || stats.version_conflicts > 0
    {
      PassOutcome::Progress
    } else {
      PassOutcome::Retry
    }
  }

  async fn run(mut self) -> Result<()> {
    let _guard = register_rebalance_handle(
      self.pool.instance_id(),
      self.obs.clone(),
      Rc::clone(&self.wake),
    );
    let initial_delay = self.cfg.initial_delay.saturating_add(
      self
        .coord
        .as_ref()
        .map_or(Duration::ZERO, GcClusterCoord::initial_stagger),
    );
    if !initial_delay.is_zero() && wait_wake_or_stop(&self.stop, &self.wake, initial_delay).await {
      self.obs.mark_stopped();
      return Ok(());
    }
    while !self.stop.hit() {
      let draining = self.pool.list_draining_pools();
      if draining.is_empty() {
        self.reset_backoff();
        self.obs.update(|s| {
          s.active = false;
          s.draining_pool_li.clear();
          s.current_pool_id = None;
        });
        if wait_wake_or_stop(&self.stop, &self.wake, self.cfg.idle_interval).await {
          break;
        }
        continue;
      }
      if let Some(ref mut coord) = self.coord {
        match coord.try_acquire_or_renew().await {
          Ok(true) => {}
          Ok(false) => {
            self.reset_backoff();
            if wait_wake_or_stop(&self.stop, &self.wake, self.cfg.idle_interval).await {
              break;
            }
            continue;
          }
          Err(err) => {
            warn!("ec rebalance lease check failed: {err}");
            let wait_dur = self.next_retry_wait();
            if wait_wake_or_stop(&self.stop, &self.wake, wait_dur).await {
              break;
            }
            continue;
          }
        }
      }
      let draining_ids: Vec<u32> = draining.iter().map(|p| p.0).collect();
      let pool_id = draining[0];
      let delay = match self.run_pool_step(pool_id, draining_ids).await {
        PassOutcome::Idle => {
          self.reset_backoff();
          self.cfg.idle_interval
        }
        PassOutcome::Progress | PassOutcome::Decommissioned => {
          self.reset_backoff();
          self.cfg.active_pause
        }
        PassOutcome::Retry => self.next_retry_wait(),
      };
      if self.stop.hit() {
        break;
      }
      if wait_wake_or_stop(&self.stop, &self.wake, delay).await {
        break;
      }
    }
    self.obs.mark_stopped();
    Ok(())
  }
}

/// Spawns the production Core 0 cross-pool rebalance loop with shared foreground I/O budget.
pub(super) fn spawn_ec_rebalance_loop(
  cfg: &DaemonCfg,
  meta_store: NodePoolMetaStore,
  pool: PoolCluster<NodeObjDrive, NodePoolMetaStore>,
  io_budget: SharedIoBudget,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let coord = default_cluster_coord(cfg, meta_store.clone(), REBALANCE_LEASE_KEY);
  let loop_cfg = ObjRebalanceLoopCfg::default().with_io_budget(io_budget);
  let task_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      RebalanceLoopState::new(pool, meta_store, task_stop, loop_cfg, coord)
        .run()
        .await
    }),
  )
  .map_err(|err| Error::Server(format!("spawn ec rebalance loop failed: {err}")))
}

/// Spawns a cross-pool rebalance loop with explicit [`ObjRebalanceLoopCfg`].
pub fn spawn_ec_rebalance_loop_with_cfg<B, M>(
  pool: PoolCluster<B, M>,
  meta_store: M,
  stop: &Shutdown,
  cfg: ObjRebalanceLoopCfg,
) -> Result<ListenerHandle>
where
  B: ObjStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  let task_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      RebalanceLoopState::new(pool, meta_store, task_stop, cfg, None)
        .run()
        .await
    }),
  )
  .map_err(|err| Error::Server(format!("spawn ec rebalance loop failed: {err}")))
}

/// Spawns a cross-pool rebalance loop with explicit config and cluster lease coordinator.
pub fn spawn_ec_rebalance_loop_with_coord<B, M>(
  pool: PoolCluster<B, M>,
  meta_store: M,
  stop: &Shutdown,
  cfg: ObjRebalanceLoopCfg,
  coord: GcClusterCoord<M>,
) -> Result<ListenerHandle>
where
  B: ObjStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  let task_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      RebalanceLoopState::new(pool, meta_store, task_stop, cfg, Some(coord))
        .run()
        .await
    }),
  )
  .map_err(|err| Error::Server(format!("spawn ec rebalance loop failed: {err}")))
}
