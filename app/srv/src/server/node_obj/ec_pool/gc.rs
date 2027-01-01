//! Bounded background EC garbage-collection scheduler and explicit observer (`IF262`).

use core::{cell::Cell, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_pool::{GcBoundedOutcome, GcPassBudget, PoolCluster, PoolErr, PoolResult};
use anydb_obj_wal_rep::{WalGcCfg, WalRepStore};
use anydb_spi_obj::{CodecKind, ListPageReq, ObjErr, ObjKey, ObjResult, ObjStore, PutCond};
use hio_ctrl::{BackoffState, ExpBackoff};
use hio_exec::{Either, cold_pin, now_instant, select, sleep, try_spawn_local_in, yield_now};
use hio_sync::Notify;
use icode::{Decode, Encode};
use log::{debug, warn};

use super::layout::{peer_addresses, self_obj_addrs};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    bootstrap::ListenerHandle,
    obj_adapter::{NodeObjDrive, NodePoolMetaStore},
    sched::BACKGROUND_GROUP,
  },
};

const DEFAULT_GC_IDLE_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_GC_ACTIVE_PAUSE: Duration = Duration::from_millis(5);
const DEFAULT_GC_RETRY_BACKOFF: Duration = Duration::from_millis(250);
const DEFAULT_GC_MAX_BACKOFF: Duration = Duration::from_secs(5);
const DEFAULT_WAL_GC_INTERVAL: Duration = Duration::from_secs(30);
const GC_LEASE_KEY: &str = "sys/pool/gc_lease";
const GC_INTENT_PREFIX: &str = "sys/pool/gc/";
const GC_HANDOFF_PREFIX: &str = "sys/pool/handoff/";
const GC_LEASE_STALE_TIMEOUT: Duration = Duration::from_secs(25);
const GC_LEASE_RANK_STAGGER: Duration = Duration::from_secs(5);
const GC_LEASE_RENEW_DIVISOR: u32 = 3;
const IDLE_TRANSITION_EMPTY_ROUNDS: u32 = 2;
const GC_ACTIVE_PAUSE_MAX_EXP: u32 = 5;
const GC_ACTIVE_PAUSE_MAX_STREAK: u32 = 8;
const GC_MIN_ACTIVE_PAUSE: Duration = Duration::from_millis(1);

#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
struct GcLeaseRecord {
  owner_id: String,
  heartbeat_seq: u64,
  #[icode(default)]
  idle: bool,
}

/// Distributed lease coordinator ensuring only one pool host drives EC GC at a time.
pub struct GcClusterCoord<M> {
  meta_store: M,
  lease_key: &'static str,
  owner_id: String,
  rank: usize,
  stale_timeout: Duration,
  rank_stagger: Duration,
  last_renewed_at: Option<Instant>,
  my_seq: u64,
  lease_idle: bool,
  observed_owner: Option<(String, u64, Instant)>,
}

impl<M: ObjStore + Clone + 'static> GcClusterCoord<M> {
  /// Creates a cluster GC coordinator for `owner_id` with deterministic `rank`.
  #[must_use]
  pub fn new(meta_store: M, owner_id: String, rank: usize) -> Self {
    Self {
      meta_store,
      lease_key: GC_LEASE_KEY,
      owner_id,
      rank,
      stale_timeout: GC_LEASE_STALE_TIMEOUT,
      rank_stagger: GC_LEASE_RANK_STAGGER,
      last_renewed_at: None,
      my_seq: 0,
      lease_idle: false,
      observed_owner: None,
    }
  }

  /// Overrides the persisted lease object key used for single-owner coordination.
  #[must_use]
  pub fn with_lease_key(mut self, lease_key: &'static str) -> Self {
    self.lease_key = lease_key;
    self
  }

  /// Overrides stale-owner detection timeout and per-rank startup/takeover stagger.
  #[must_use]
  pub fn with_timeouts(mut self, stale_timeout: Duration, rank_stagger: Duration) -> Self {
    self.stale_timeout = stale_timeout;
    self.rank_stagger = rank_stagger;
    self
  }

  fn effective_renew_interval(&self) -> Duration {
    self.stale_timeout / GC_LEASE_RENEW_DIVISOR
  }

  /// Returns the startup and failover stagger delay derived from `rank`.
  #[must_use]
  pub fn initial_stagger(&self) -> Duration {
    self
      .rank_stagger
      .saturating_mul(u32::try_from(self.rank).unwrap_or(u32::MAX))
  }

  /// Acquires, renews, or stands down from the cluster EC GC lease.
  pub async fn try_acquire_or_renew(&mut self) -> ObjResult<bool> {
    self.try_acquire_or_renew_mode(true).await
  }

  async fn has_pending_cluster_work(&self) -> ObjResult<bool> {
    let gc_page = self
      .meta_store
      .list_page(&ListPageReq::prefix(GC_INTENT_PREFIX, 1))
      .await?;
    if !gc_page.item_li.is_empty() {
      return Ok(true);
    }
    let handoff_page = self
      .meta_store
      .list_page(&ListPageReq::prefix(GC_HANDOFF_PREFIX, 1))
      .await?;
    Ok(!handoff_page.item_li.is_empty())
  }

  async fn try_acquire_or_renew_mode(&mut self, active_work: bool) -> ObjResult<bool> {
    let key = ObjKey::parse(self.lease_key)?;
    match self.meta_store.get(&key).await {
      Ok(obj) => match icode::decode::<GcLeaseRecord>(&obj.data) {
        Ok(rec) if rec.owner_id == self.owner_id => {
          self.observed_owner = None;
          self.my_seq = self.my_seq.max(rec.heartbeat_seq);
          self.lease_idle = rec.idle;
          if !active_work {
            if rec.idle {
              // Lease is already parked in idle mode; skip redundant CAS writes.
              return Ok(true);
            }
            let next_seq = rec
              .heartbeat_seq
              .saturating_add(1)
              .max(self.my_seq.saturating_add(1));
            return self
              .cas_claim_mode(&key, Some(obj.meta.version), next_seq, true)
              .await;
          }
          let renew_window = self.effective_renew_interval();
          if !rec.idle
            && self.last_renewed_at.is_some_and(|renewed_at| {
              now_instant().saturating_duration_since(renewed_at) < renew_window
            })
          {
            return Ok(true);
          }
          let next_seq = rec
            .heartbeat_seq
            .saturating_add(1)
            .max(self.my_seq.saturating_add(1));
          self
            .cas_claim_mode(&key, Some(obj.meta.version), next_seq, false)
            .await
        }
        Ok(rec) => {
          self.lease_idle = false;
          // While the active holder is legitimately parked in idle mode and no GC intents
          // exist, standbys must not start the stale-owner countdown or steal the lease.
          if rec.idle && !active_work && !self.has_pending_cluster_work().await? {
            self.observed_owner = None;
            self.last_renewed_at = None;
            return Ok(false);
          }
          let stale = self
            .observed_owner
            .as_ref()
            .filter(|(owner, seq, _)| *owner == rec.owner_id && *seq == rec.heartbeat_seq)
            .is_some_and(|(_, _, seen_at)| {
              now_instant().saturating_duration_since(*seen_at)
                >= self.stale_timeout + self.initial_stagger()
            });
          if stale {
            let next_seq = rec.heartbeat_seq.saturating_add(1);
            self
              .cas_claim_mode(&key, Some(obj.meta.version), next_seq, !active_work)
              .await
          } else {
            let changed = self
              .observed_owner
              .as_ref()
              .is_none_or(|(owner, seq, _)| *owner != rec.owner_id || *seq != rec.heartbeat_seq);
            if changed {
              self.observed_owner = Some((rec.owner_id, rec.heartbeat_seq, now_instant()));
            }
            self.last_renewed_at = None;
            Ok(false)
          }
        }
        Err(err) => {
          warn!(
            "corrupt ec gc lease record `{}` (version {}): {err}",
            self.lease_key, obj.meta.version
          );
          Err(ObjErr::Backend(
            format!(
              "corrupt ec gc lease record `{}` (version {}): {err}",
              self.lease_key, obj.meta.version
            )
            .into(),
          ))
        }
      },
      Err(ObjErr::NotFound) => {
        let want_idle = !active_work && !self.has_pending_cluster_work().await?;
        self.cas_claim_mode(&key, None, 1, want_idle).await
      }
      Err(err) => Err(err),
    }
  }

  async fn promote_to_active(&mut self) -> ObjResult<bool> {
    if !self.lease_idle {
      return Ok(true);
    }
    self.try_acquire_or_renew_mode(true).await
  }

  async fn cas_claim_mode(
    &mut self,
    key: &ObjKey,
    prev_ver: Option<u64>,
    seq: u64,
    idle: bool,
  ) -> ObjResult<bool> {
    let rec = GcLeaseRecord {
      owner_id: self.owner_id.clone(),
      heartbeat_seq: seq,
      idle,
    };
    let payload = icode::encode(&rec);
    let cond = match prev_ver {
      Some(ver) => PutCond::if_version(ver).with_codec(CodecKind::Raw),
      None => PutCond::if_absent().with_codec(CodecKind::Raw),
    };
    match self.meta_store.put(key, &payload, cond).await {
      Ok(_) => {
        self.my_seq = seq;
        self.lease_idle = idle;
        self.last_renewed_at = Some(now_instant());
        self.observed_owner = None;
        Ok(true)
      }
      Err(ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists) => {
        self.last_renewed_at = None;
        self.lease_idle = false;
        self.observed_owner = None;
        Ok(false)
      }
      Err(err) => Err(err),
    }
  }
}

/// Cumulative telemetry exposed by [`EcGcObs`] across bounded EC GC scheduler rounds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EcGcSchedStats {
  /// Number of scheduled `run_gc_cycle_bounded` rounds completed.
  pub passes: u64,
  /// Total durable handoff records promoted from `sys/pool/handoff/`.
  pub replayed_handoffs: u64,
  /// Total GC intent keys inspected across all rounds.
  pub scanned: u64,
  /// Total GC intents reclaimed and removed from `sys/pool/gc/`.
  pub reclaimed_intents: u64,
  /// Total physical shard deletes confirmed across drives.
  pub deleted_shards: u64,
  /// Total intent visits deferred due to an active grace deadline.
  pub deferred_grace: u64,
  /// Total intent visits deferred for pin, offline drive, or late-shard confirmation.
  pub retry_later: u64,
  /// Total failed scheduler cycles retried after backoff.
  pub errors: u64,
  /// Whether the latest pass reported remaining work (`has_more`).
  pub has_more: bool,
  /// Whether the latest pass stopped due to shard or wall-clock budget exhaustion.
  pub budget_exhausted: bool,
  /// Whether the pool cursor currently points mid-queue.
  pub cursor_active: bool,
  /// Whether the scheduler exited cleanly after receiving `Shutdown`.
  pub stopped: bool,
}

#[derive(Debug, Default)]
struct EcGcObsInner {
  stats: Cell<EcGcSchedStats>,
  notify: Notify,
}

/// Single-core explicit observer handle for [`ObjGcLoopCfg`].
#[derive(Debug, Clone, Default)]
pub struct EcGcObs {
  inner: Rc<EcGcObsInner>,
}

impl EcGcObs {
  /// Creates a zeroed observer handle.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Returns a snapshot of the cumulative scheduler counters.
  #[must_use]
  pub fn snapshot(&self) -> EcGcSchedStats {
    self.inner.stats.get()
  }

  /// Awaits until `pred` holds for the latest observed scheduler snapshot.
  pub async fn wait_until(&self, mut pred: impl FnMut(EcGcSchedStats) -> bool) -> EcGcSchedStats {
    loop {
      let cur = self.snapshot();
      if pred(cur) {
        return cur;
      }
      self.inner.notify.notified().await;
    }
  }

  /// Awaits until at least `min_passes` rounds have completed.
  pub async fn wait_passes(&self, min_passes: u64) -> EcGcSchedStats {
    self.wait_until(|s| s.passes >= min_passes).await
  }

  fn record_outcome(&self, res: &PoolResult<GcBoundedOutcome>, cursor_active: bool) {
    let mut cur = self.inner.stats.get();
    cur.passes = cur.passes.saturating_add(1);
    cur.cursor_active = cursor_active;
    match res {
      Ok(out) => {
        cur.replayed_handoffs = cur
          .replayed_handoffs
          .saturating_add(u64::try_from(out.replayed_handoffs).unwrap_or(u64::MAX));
        cur.scanned = cur
          .scanned
          .saturating_add(u64::try_from(out.stats.scanned).unwrap_or(u64::MAX));
        cur.reclaimed_intents = cur
          .reclaimed_intents
          .saturating_add(u64::try_from(out.stats.reclaimed_intents).unwrap_or(u64::MAX));
        cur.deleted_shards = cur
          .deleted_shards
          .saturating_add(u64::try_from(out.stats.deleted_shards).unwrap_or(u64::MAX));
        cur.deferred_grace = cur
          .deferred_grace
          .saturating_add(u64::try_from(out.stats.deferred_grace).unwrap_or(u64::MAX));
        cur.retry_later = cur
          .retry_later
          .saturating_add(u64::try_from(out.stats.retry_later).unwrap_or(u64::MAX));
        cur.has_more = out.has_more;
        cur.budget_exhausted = out.budget_exhausted;
      }
      Err(_) => {
        cur.errors = cur.errors.saturating_add(1);
        cur.has_more = true;
        cur.budget_exhausted = false;
      }
    }
    self.inner.stats.set(cur);
    self.inner.notify.notify_waiter_li();
  }

  fn mark_stopped(&self) {
    let mut cur = self.inner.stats.get();
    cur.stopped = true;
    self.inner.stats.set(cur);
    self.inner.notify.notify_waiter_li();
  }
}

/// Cadence, backoff, and per-pass budget knobs for [`spawn_ec_gc_loop_with_cfg`].
#[derive(Debug, Clone)]
pub struct ObjGcLoopCfg {
  /// Delay before running the first GC sweep after pool startup.
  pub initial_delay: Duration,
  /// Idle wait interval when no pending GC work remains.
  pub idle_interval: Duration,
  /// Short cooperative pause between consecutive passes while draining backlog.
  pub active_pause: Duration,
  /// Base backoff used when pending work made no forward progress or a cycle failed.
  pub retry_backoff: Duration,
  /// Upper bound on exponential retry backoff.
  pub max_backoff: Duration,
  /// Per-pass intent, shard-delete, and wall-clock execution budget.
  pub budget: GcPassBudget,
  /// Optional explicit single-core observer handle.
  pub obs: Option<EcGcObs>,
}

impl Default for ObjGcLoopCfg {
  fn default() -> Self {
    Self {
      initial_delay: DEFAULT_GC_IDLE_INTERVAL,
      idle_interval: DEFAULT_GC_IDLE_INTERVAL,
      active_pause: DEFAULT_GC_ACTIVE_PAUSE,
      retry_backoff: DEFAULT_GC_RETRY_BACKOFF,
      max_backoff: DEFAULT_GC_MAX_BACKOFF,
      budget: GcPassBudget::default(),
      obs: None,
    }
  }
}

impl ObjGcLoopCfg {
  /// Overrides the per-pass [`GcPassBudget`].
  #[must_use]
  pub fn with_budget(mut self, budget: GcPassBudget) -> Self {
    self.budget = budget;
    self
  }
}

async fn gc_sleep_or_stop(stop: &Shutdown, delay: Duration) -> bool {
  if stop.hit() {
    return true;
  }
  if delay.is_zero() {
    yield_now().await;
    return stop.hit();
  }
  matches!(select(stop.wait(), sleep(delay)).await, Either::Left(()))
}

struct GcLoopState<B, M> {
  pool: PoolCluster<B, M>,
  stop: Shutdown,
  cfg: ObjGcLoopCfg,
  retry_backoff: Option<BackoffState>,
  active_pause_streak: u32,
  empty_rounds: u32,
  coord: Option<GcClusterCoord<M>>,
  wal_gc: Option<Rc<WalRepStore<B>>>,
  last_wal_gc: Option<Instant>,
  wal_gc_has_more: bool,
}

impl<B, M> GcLoopState<B, M>
where
  B: ObjStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  fn new(
    pool: PoolCluster<B, M>,
    stop: Shutdown,
    cfg: ObjGcLoopCfg,
    coord: Option<GcClusterCoord<M>>,
    wal_gc: Option<Rc<WalRepStore<B>>>,
  ) -> Self {
    let retry_backoff = (!cfg.retry_backoff.is_zero() && !cfg.max_backoff.is_zero())
      .then(|| ExpBackoff::from_duration(cfg.retry_backoff, cfg.max_backoff).state());
    Self {
      pool,
      stop,
      cfg,
      retry_backoff,
      active_pause_streak: 0,
      empty_rounds: IDLE_TRANSITION_EMPTY_ROUNDS,
      coord,
      wal_gc,
      last_wal_gc: None,
      wal_gc_has_more: false,
    }
  }

  async fn maybe_run_wal_gc(&mut self) {
    let Some(ref wal) = self.wal_gc else {
      return;
    };
    let now = now_instant();
    let due = self.wal_gc_has_more
      || self
        .last_wal_gc
        .is_none_or(|last| now.saturating_duration_since(last) >= DEFAULT_WAL_GC_INTERVAL);
    if !due {
      return;
    }
    self.last_wal_gc = Some(now);
    match wal.gc_stale_blobs(WalGcCfg::default()).await {
      Ok(stats) => {
        self.wal_gc_has_more = stats.has_more;
      }
      Err(err) => {
        self.wal_gc_has_more = false;
        warn!("wal rep stale blob gc failed: {err}");
      }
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

  fn next_active_pause(&mut self) -> Duration {
    self.active_pause_streak = self.active_pause_streak.saturating_add(1);
    let exp = self
      .active_pause_streak
      .saturating_sub(1)
      .min(GC_ACTIVE_PAUSE_MAX_EXP);
    let base = self.cfg.active_pause.max(GC_MIN_ACTIVE_PAUSE);
    let backoff = base.saturating_mul(1_u32 << exp);
    let cap = self.cfg.max_backoff.max(base);
    let bounded = backoff.min(cap);
    if self.active_pause_streak >= GC_ACTIVE_PAUSE_MAX_STREAK {
      self.active_pause_streak = 0;
      let cooldown = self.next_retry_wait();
      return cooldown.max(bounded);
    }
    bounded
  }

  fn next_wait(&mut self, res: &PoolResult<GcBoundedOutcome>) -> Duration {
    let Ok(out) = res else {
      self.active_pause_streak = 0;
      return self.next_retry_wait();
    };
    if !out.has_more {
      self.reset_backoff();
      self.active_pause_streak = 0;
      return self.cfg.idle_interval;
    }
    let reclaimed = out.stats.reclaimed_intents > 0
      || out.stats.deleted_shards > 0
      || out.stats.advanced_intents > 0;
    let made_progress = out.replayed_handoffs > 0 || reclaimed;
    let max_handoffs_hit =
      self.cfg.budget.max_intents > 0 && out.replayed_handoffs >= self.cfg.budget.max_intents;
    if made_progress && (out.budget_exhausted || self.pool.has_gc_cursor() || max_handoffs_hit) {
      if !reclaimed {
        self.active_pause_streak = 0;
        return self.next_retry_wait();
      }
      self.reset_backoff();
      return self.next_active_pause();
    }
    self.active_pause_streak = 0;
    self.next_retry_wait()
  }

  async fn run(mut self) -> Result<()> {
    let _ = self.pool.spawn_drop_gc_flusher();
    let initial_delay = self.cfg.initial_delay.saturating_add(
      self
        .coord
        .as_ref()
        .map_or(Duration::ZERO, GcClusterCoord::initial_stagger),
    );
    if !initial_delay.is_zero() && gc_sleep_or_stop(&self.stop, initial_delay).await {
      if let Some(ref obs) = self.cfg.obs {
        obs.mark_stopped();
      }
      return Ok(());
    }
    while !self.stop.hit() {
      // Flush node-local dropped-future handoffs even on non-leader nodes before the lease check.
      if let Err(err) = self
        .pool
        .flush_drop_gc_queue(self.cfg.budget.max_intents)
        .await
      {
        warn!("ec drop gc queue flush failed: {err}");
      }
      if let Some(ref mut coord) = self.coord {
        let local_work =
          self.pool.has_gc_cursor() || self.pool.gc_seen_len() > 0 || self.wal_gc_has_more;
        let want_active = local_work || self.empty_rounds < IDLE_TRANSITION_EMPTY_ROUNDS;
        match coord.try_acquire_or_renew_mode(want_active).await {
          Ok(true) => {}
          Ok(false) => {
            self.pool.reset_gc_lease_state();
            self.wal_gc_has_more = false;
            self.empty_rounds = IDLE_TRANSITION_EMPTY_ROUNDS;
            self.reset_backoff();
            if gc_sleep_or_stop(&self.stop, self.cfg.idle_interval).await {
              break;
            }
            continue;
          }
          Err(err) => {
            warn!("ec gc lease check failed: {err}");
            self.pool.reset_gc_lease_state();
            self.wal_gc_has_more = false;
            self.empty_rounds = IDLE_TRANSITION_EMPTY_ROUNDS;
            let wait_dur = self.next_retry_wait();
            if gc_sleep_or_stop(&self.stop, wait_dur).await {
              break;
            }
            continue;
          }
        }
      }
      let res = self.pool.run_gc_cycle_bounded(self.cfg.budget).await;
      let cycle_active = match &res {
        Ok(out) => {
          out.replayed_handoffs > 0
            || out.stats.scanned > 0
            || out.has_more
            || self.pool.has_gc_cursor()
            || self.pool.gc_seen_len() > 0
        }
        Err(_) => true,
      };
      if cycle_active {
        self.empty_rounds = 0;
        if let Some(ref mut coord) = self.coord
          && coord.lease_idle
          && let Err(err) = coord.promote_to_active().await
        {
          warn!("ec gc active lease promote failed: {err}");
        }
      } else {
        self.empty_rounds = self
          .empty_rounds
          .saturating_add(1)
          .min(IDLE_TRANSITION_EMPTY_ROUNDS);
      }
      if let Err(ref err) = res {
        if matches!(
          err,
          PoolErr::Obj(ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists)
        ) {
          debug!("ec gc cycle absorbed concurrent peer conflict: {err}");
        } else {
          warn!("ec gc cycle failed: {err}");
        }
      }
      if let Some(ref obs) = self.cfg.obs {
        obs.record_outcome(&res, self.pool.has_gc_cursor());
      }
      if self.stop.hit() {
        break;
      }
      self.maybe_run_wal_gc().await;
      if self.stop.hit() {
        break;
      }
      let wait_dur = self.next_wait(&res);
      if gc_sleep_or_stop(&self.stop, wait_dur).await {
        break;
      }
    }
    if let Some(ref obs) = self.cfg.obs {
      obs.mark_stopped();
    }
    Ok(())
  }
}

/// Builds the default rank-staggered cluster lease coordinator for replicated metadata stores.
pub(in super::super) fn default_cluster_coord(
  cfg: &DaemonCfg,
  meta_store: NodePoolMetaStore,
  lease_key: &'static str,
) -> Option<GcClusterCoord<NodePoolMetaStore>> {
  match meta_store {
    NodePoolMetaStore::Single(_) => None,
    NodePoolMetaStore::Replicated(_) => {
      let peers = peer_addresses(cfg);
      let self_addrs = self_obj_addrs(cfg);
      let self_entry = peers
        .iter()
        .enumerate()
        .find(|(_, addr)| self_addrs.contains(addr));
      let rank = self_entry.map_or(0, |(idx, _)| idx);
      let addr_tag = self_entry.map_or_else(|| String::from("local"), |(_, addr)| addr.to_string());
      let owner_id = format!(
        "n{}-r{rank}-{addr_tag}",
        cfg.engine.shared.node_id.unwrap_or(0)
      );
      Some(GcClusterCoord::new(meta_store, owner_id, rank).with_lease_key(lease_key))
    }
  }
}

/// Spawns the single-owner background EC GC loop with default production cadence and budget.
pub(in super::super) fn spawn_ec_gc_loop(
  cfg: &DaemonCfg,
  meta_store: NodePoolMetaStore,
  pool: PoolCluster<NodeObjDrive, NodePoolMetaStore>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let wal_gc = match &meta_store {
    NodePoolMetaStore::Replicated(wal) => Some(Rc::clone(wal)),
    NodePoolMetaStore::Single(_) => None,
  };
  let coord = default_cluster_coord(cfg, meta_store, GC_LEASE_KEY);
  let task_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      GcLoopState::new(pool, task_stop, ObjGcLoopCfg::default(), coord, wal_gc)
        .run()
        .await
    }),
  )
  .map_err(|err| Error::Server(format!("spawn ec gc loop failed: {err}")))
}

/// Spawns the single-owner background EC GC loop with explicit [`ObjGcLoopCfg`].
pub fn spawn_ec_gc_loop_with_cfg<B, M>(
  pool: PoolCluster<B, M>,
  stop: &Shutdown,
  cfg: ObjGcLoopCfg,
) -> Result<ListenerHandle>
where
  B: ObjStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  let task_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      GcLoopState::new(pool, task_stop, cfg, None, None)
        .run()
        .await
    }),
  )
  .map_err(|err| Error::Server(format!("spawn ec gc loop failed: {err}")))
}

/// Spawns the background EC GC loop with explicit [`ObjGcLoopCfg`] and [`GcClusterCoord`].
pub fn spawn_ec_gc_loop_with_coord<B, M>(
  pool: PoolCluster<B, M>,
  stop: &Shutdown,
  cfg: ObjGcLoopCfg,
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
      GcLoopState::new(pool, task_stop, cfg, Some(coord), None)
        .run()
        .await
    }),
  )
  .map_err(|err| Error::Server(format!("spawn ec gc loop failed: {err}")))
}
