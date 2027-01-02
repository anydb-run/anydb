//! Pool cluster topology, persistent bootstrap/tamper verification, expansion, and lifecycle.

mod lifecycle;
mod placement;
mod rebalance_api;
mod sync;
mod topology;

use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_spi_obj::{ListCursor, ObjErr, ObjStore};
use anydb_spi_type::{PoolId, SetId};
use hio_ctrl::cas_backoff_wait;
use hio_exec::now_instant;
use hio_sync::KeyGate;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use tier_codec::LocalTierCodec;

pub use self::sync::{TopoPoolResolver, TopoSyncReport};
pub(crate) use self::topology::load_persisted_topo;
use self::{
  sync::{collect_pool_locators, register_locators},
  topology::{persist_topo_cas, snapshot_topology_from, validate_persisted_pool_topology},
};
use crate::{
  catalog::{DriveLocator, PersistedSetMeta, PersistedTopo},
  error::{PoolErr, PoolResult},
  gc::{DropGcQueue, ExtentPinTable, GcSeenTable},
  heal_signal::RepairQueue,
  health::{DriveHealth, DriveHealthTracker, DriveRecoveryClass, ShardReadCost},
  hedged::WriteTailGate,
  io::LocalShardPool,
  stats::StatsDelta,
  types::{
    ClusterCfg, ErasureSetCfg, ExpandTicket, PoolCfg, PoolCodec, PoolLayout, PoolState,
    PoolStorageStats, validate_pool_profile,
  },
};

pub(crate) type DriveSnapshot<B> = Vec<(Box<str>, Option<B>)>;
type RawDriveRow<B> = (Box<str>, bool, B);

pub(crate) struct ActivePool<B> {
  pub(crate) pool_id: PoolId,
  pub(crate) weight: u32,
  pub(crate) swrr_weight: i128,
  pub(crate) state: PoolState,
  pub(crate) tier: Box<str>,
  pub(crate) codec: PoolCodec,
  pub(crate) set_li: Vec<ErasureSetCfg<B>>,
  pub(crate) set_swrr_weights: Vec<i128>,
  pub(crate) set_idx_map: HashMap<SetId, usize>,
}

/// Outcome of a persisted drive online toggle: the committed generation and whether it changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DriveOnlineChange {
  /// Whether the requested state differs from the previous persisted state.
  pub toggled: bool,
  /// Topology generation that records the requested state.
  pub generation: u64,
}

pub(crate) struct WriteTarget {
  pub(crate) pool_id: PoolId,
  pub(crate) set_id: SetId,
  pub(crate) codec: PoolCodec,
  pub(crate) pool_idx: usize,
  pub(crate) set_idx: usize,
}

pub(crate) struct ClusterState<B, M> {
  pub(crate) cfg: ClusterCfg,
  pub(crate) meta_store: M,
  pub(crate) cluster_gen: u64,
  pub(crate) pool_li: Vec<ActivePool<B>>,
  pub(crate) pool_idx_map: HashMap<PoolId, usize>,
  pub(crate) endpoint_set: HashSet<Box<str>>,
  pub(crate) locator_map: HashMap<Box<str>, DriveLocator>,
  pub(crate) topo_resolver: Option<TopoPoolResolver<B>>,
  pub(crate) health_map: HashMap<Box<str>, DriveHealthTracker>,
  pub(crate) read_cost_map: HashMap<Box<str>, ShardReadCost>,
  pub(crate) drive_cap_map: HashMap<Box<str>, (u64, u64)>,
  pub(crate) codec: RefCell<Option<LocalTierCodec>>,
  pub(crate) gc_cursor: Option<ListCursor>,
  pub(crate) gc_seen_at: GcSeenTable,
  pub(crate) pinned_extents: Rc<RefCell<ExtentPinTable>>,
  pub(crate) drop_gc_queue: Rc<RefCell<DropGcQueue>>,
  pub(crate) identity_cache: Option<[u8; 16]>,
  pub(crate) node_epoch: u64,
  pub(crate) local_seq: u64,
  pub(crate) max_allocated_ver: u64,
  pub(crate) storage_stats: PoolStorageStats,
  pub(crate) pack_raw_needle_bytes: u64,
  pub(crate) pack_dead_reported_bytes: u64,
  pub(crate) stats_delta: StatsDelta,
  pub(crate) aux_dirty: bool,
  pub(crate) stats_dirty_ops: u32,
  pub(crate) stats_flush_err_cnt: u64,
  pub(crate) last_stats_flush_err: Option<Box<str>>,
  pub(crate) corrupt_handoff_cnt: u64,
  pub(crate) pool_idx_err_cnt: u64,
  pub(crate) key_locks: KeyGate,
  pub(crate) repair_queue: RepairQueue,
  pub(crate) shard_pool: LocalShardPool,
  pub(crate) write_tails: Rc<RefCell<WriteTailGate>>,
  pub(crate) staged_relocates: HashMap<(Box<str>, u64), rebalance_api::StagedPoolObj>,
}

impl<B, M> Drop for ClusterState<B, M> {
  fn drop(&mut self) {
    if let Ok(queue) = self.drop_gc_queue.try_borrow() {
      queue.notify_one();
    }
    if let Ok(mut gate) = self.write_tails.try_borrow_mut() {
      gate.shutdown();
    }
  }
}

/// Single-threaded erasure-coded storage pool cluster with persistent version catalog.
#[derive(Clone)]
pub struct PoolCluster<B, M> {
  pub(crate) state: Rc<RefCell<ClusterState<B, M>>>,
}

impl<B, M> PoolCluster<B, M> {
  /// Creates an empty pool cluster backed by a caller-supplied persistent catalog store.
  pub fn with_meta_store(meta_store: M, cfg: ClusterCfg) -> Self {
    Self {
      state: Rc::new(RefCell::new(ClusterState {
        cfg,
        meta_store,
        cluster_gen: 0,
        pool_li: Vec::new(),
        pool_idx_map: HashMap::new(),
        endpoint_set: HashSet::new(),
        locator_map: HashMap::new(),
        topo_resolver: None,
        health_map: HashMap::new(),
        read_cost_map: HashMap::new(),
        drive_cap_map: HashMap::new(),
        codec: RefCell::new(None),
        gc_cursor: None,
        gc_seen_at: GcSeenTable::new(),
        pinned_extents: Rc::new(RefCell::new(ExtentPinTable::default())),
        drop_gc_queue: Rc::new(RefCell::new(DropGcQueue::new())),
        identity_cache: None,
        node_epoch: 0,
        local_seq: 1,
        max_allocated_ver: 0,
        storage_stats: PoolStorageStats::default(),
        pack_raw_needle_bytes: 0,
        pack_dead_reported_bytes: 0,
        stats_delta: StatsDelta::default(),
        aux_dirty: false,
        stats_dirty_ops: 0,
        stats_flush_err_cnt: 0,
        last_stats_flush_err: None,
        corrupt_handoff_cnt: 0,
        pool_idx_err_cnt: 0,
        key_locks: KeyGate::default(),
        repair_queue: RepairQueue::default(),
        shard_pool: LocalShardPool::default(),
        write_tails: Rc::new(RefCell::new(WriteTailGate::new())),
        staged_relocates: HashMap::new(),
      })),
    }
  }

  pub(crate) fn with_codec<R>(
    &self,
    f: impl FnOnce(&mut LocalTierCodec) -> PoolResult<R>,
  ) -> PoolResult<R> {
    let st = self.state.borrow();
    let mut codec_opt = st.codec.borrow_mut();
    if codec_opt.is_none() {
      let initialized = LocalTierCodec::new()
        .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
      *codec_opt = Some(initialized);
    }
    let Some(codec) = codec_opt.as_mut() else {
      return Err(PoolErr::Obj(ObjErr::Backend(
        "tier codec uninitialized".into(),
      )));
    };
    f(codec)
  }

  /// Current routing topology generation, incremented on every committed topology change.
  pub fn generation(&self) -> u64 {
    self.state.borrow().cluster_gen
  }

  /// Returns dual-view logical-vs-physical storage statistics recovered on [`Self::open`].
  #[must_use]
  pub fn storage_stats(&self) -> PoolStorageStats {
    self.state.borrow().storage_stats
  }

  /// Returns the cumulative number of failed background or shutdown `stats/aux` flush attempts.
  #[must_use]
  pub fn stats_flush_err_cnt(&self) -> u64 {
    self.state.borrow().stats_flush_err_cnt
  }

  /// Returns the error message from the most recent failed `stats/aux` flush, if any.
  #[must_use]
  pub fn last_stats_flush_err(&self) -> Option<Box<str>> {
    self.state.borrow().last_stats_flush_err.clone()
  }

  /// Returns the cumulative count of corrupt GC handoff records skipped during replay.
  #[must_use]
  pub fn corrupt_handoff_cnt(&self) -> u64 {
    self.state.borrow().corrupt_handoff_cnt
  }

  /// Returns the cumulative count of secondary pool-index sync/cleanup failures.
  #[must_use]
  pub fn pool_idx_err_cnt(&self) -> u64 {
    self.state.borrow().pool_idx_err_cnt
  }

  /// Applies an incremental signed byte delta to pack volume and live needle statistics.
  pub fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    self
      .state
      .borrow_mut()
      .apply_pack_delta(total_delta, live_delta);
  }

  /// Applies an incremental signed byte delta to deduplicated blob reference statistics.
  pub fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    self
      .state
      .borrow_mut()
      .apply_blob_ref_delta(logical_delta, unique_delta);
  }

  /// Number of pools currently registered (including draining or decommissioned pools).
  pub fn pool_cnt(&self) -> usize {
    self.state.borrow().pool_li.len()
  }

  /// Returns the current lifecycle state of `pool_id`.
  pub fn pool_state(&self, pool_id: PoolId) -> Option<PoolState> {
    let st = self.state.borrow();
    let idx = *st.pool_idx_map.get(&pool_id)?;
    Some(st.pool_li[idx].state)
  }

  /// Returns the current circuit-breaker health state for `endpoint`.
  pub fn drive_health(&self, endpoint: &str) -> DriveHealth {
    self
      .state
      .borrow()
      .health_map
      .get(endpoint)
      .map_or(DriveHealth::Healthy, DriveHealthTracker::health)
  }

  /// Returns the offline duration tier classified when `endpoint` last left `CircuitOpen`.
  pub fn drive_recovery_class(&self, endpoint: &str) -> Option<DriveRecoveryClass> {
    self
      .state
      .borrow()
      .health_map
      .get(endpoint)
      .and_then(DriveHealthTracker::last_recovery_class)
  }

  /// Assigns a static locality read-cost tier for `endpoint`.
  pub fn set_drive_read_cost(&self, endpoint: &str, cost: ShardReadCost) {
    self
      .state
      .borrow_mut()
      .read_cost_map
      .insert(endpoint.into(), cost);
  }

  /// Returns the static locality read-cost tier assigned to `endpoint`.
  pub fn drive_read_cost(&self, endpoint: &str) -> ShardReadCost {
    let st = self.state.borrow();
    let Some(&cost) = st.read_cost_map.get(endpoint) else {
      return ShardReadCost::Unknown;
    };
    cost
  }

  /// Forces `endpoint` into [`DriveHealth::CircuitOpen`] for degraded cold-start recovery.
  pub fn mark_drive_circuit_open(&self, endpoint: &str) {
    let now = now_instant();
    let mut st = self.state.borrow_mut();
    st.health_map
      .entry(endpoint.into())
      .or_default()
      .mark_circuit_open(now);
  }

  /// Marks every online drive in non-decommissioned pools whose locator `remote_addr`
  /// matches `is_offline` as [`DriveHealth::CircuitOpen`].
  pub fn mark_offline_peer_drives_circuit_open(&self, mut is_offline: impl FnMut(&str) -> bool) {
    let now = now_instant();
    let mut st = self.state.borrow_mut();
    let endpoints: Vec<Box<str>> = st
      .pool_li
      .iter()
      .filter(|pool| pool.state != PoolState::Decommissioned)
      .flat_map(|pool| pool.set_li.iter())
      .flat_map(|set| set.drive_li.iter())
      .filter(|drv| drv.online)
      .filter(|drv| {
        st.locator_map
          .get(drv.endpoint.as_ref())
          .is_some_and(|loc| is_offline(loc.remote_addr.as_ref()))
      })
      .map(|drv| drv.endpoint.clone())
      .collect();
    for ep in endpoints {
      st.health_map.entry(ep).or_default().mark_circuit_open(now);
    }
  }

  /// Returns an opaque per-instance identity key for single-core coordinator registries.
  #[must_use]
  pub fn instance_id(&self) -> usize {
    Rc::as_ptr(&self.state) as usize
  }

  /// Returns all pool IDs currently in [`PoolState::Draining`].
  #[must_use]
  pub fn list_draining_pools(&self) -> Vec<PoolId> {
    self
      .state
      .borrow()
      .pool_li
      .iter()
      .filter(|p| p.state == PoolState::Draining)
      .map(|p| p.pool_id)
      .collect()
  }

  /// Returns `true` when at least one writable `Active` pool exists other than `excluded`.
  #[must_use]
  pub fn has_writable_pool_except(&self, excluded: PoolId) -> bool {
    self
      .state
      .borrow()
      .pool_li
      .iter()
      .any(|p| p.pool_id != excluded && p.state == PoolState::Active && p.weight > 0)
  }

  /// Returns how many times I/O was skipped for `endpoint` while circuit-broken.
  pub fn drive_skipped_cnt(&self, endpoint: &str) -> u64 {
    self
      .state
      .borrow()
      .health_map
      .get(endpoint)
      .map_or(0, DriveHealthTracker::skipped_cnt)
  }

  /// Toggles the online flag of a specific drive endpoint across active pools.
  ///
  /// This is a transient in-memory switch used by fault-injection and healing paths; the
  /// durable admin toggle is [`Self::set_drive_online_persisted`].
  pub fn set_drive_online(&self, endpoint: &str, online: bool) -> bool {
    let mut state = self.state.borrow_mut();
    let mut toggled = false;
    let mut recovered = false;
    for pool in &mut state.pool_li {
      for set in &mut pool.set_li {
        for drive in &mut set.drive_li {
          if drive.endpoint.as_ref() == endpoint {
            if !drive.online && online {
              recovered = true;
            }
            drive.online = online;
            toggled = true;
          }
        }
      }
    }
    if recovered {
      state.repair_queue.notify_sweep();
    }
    toggled
  }

  /// Returns the online state recorded for `endpoint`, or `None` when it is unknown.
  pub fn drive_online(&self, endpoint: &str) -> Option<bool> {
    let state = self.state.borrow();
    for pool in &state.pool_li {
      for set in &pool.set_li {
        for drive in &set.drive_li {
          if drive.endpoint.as_ref() == endpoint {
            return Some(drive.online);
          }
        }
      }
    }
    None
  }

  /// Step 1 of online expansion: validates candidate pool without altering routing.
  ///
  /// Heterogeneous pools may freely choose any valid `K+M` policy within `max_ec_width`.
  pub fn preflight_expand(&self, cfg: PoolCfg<B>) -> PoolResult<ExpandTicket<B>> {
    let state = self.state.borrow();
    validate_expand_layout(&state, &cfg.layout())?;
    for set in &cfg.set_li {
      for drive in &set.drive_li {
        if !drive.online {
          return Err(PoolErr::DriveOffline(drive.endpoint.clone()));
        }
      }
    }
    Ok(ExpandTicket {
      expected_gen: state.cluster_gen,
      cfg,
    })
  }

  /// Validates a store-less candidate layout without touching any drive store.
  ///
  /// Returns the topology generation that a subsequent expansion commit expects.
  pub fn preflight_expand_layout(&self, layout: &PoolLayout) -> PoolResult<u64> {
    let state = self.state.borrow();
    validate_expand_layout(&state, layout)?;
    Ok(state.cluster_gen)
  }

  pub(crate) fn snapshot_topology(&self, cluster_gen: u64) -> PersistedTopo {
    let st = self.state.borrow();
    snapshot_topology_from(&st, cluster_gen)
  }

  pub(crate) fn snapshot_drives_for_read(
    &self,
    pool_idx: usize,
    set_idx: usize,
    now: Instant,
    min_needed: usize,
  ) -> (DriveSnapshot<B>, DriveSnapshot<B>)
  where
    B: Clone,
  {
    let mut st = self.state.borrow_mut();
    let hcfg = st.cfg.health;
    let drives: Vec<RawDriveRow<B>> = st.pool_li[pool_idx].set_li[set_idx]
      .drive_li
      .iter()
      .map(|d| (d.endpoint.clone(), d.online, d.store.clone()))
      .collect();
    let mut online_cnt = 0_usize;
    let mut active_cnt = 0_usize;
    let mut active = Vec::with_capacity(drives.len());
    let mut fallback = Vec::with_capacity(drives.len());
    let mut skipped_idx = Vec::new();
    for (idx, (ep, online, store)) in drives.iter().enumerate() {
      if !*online {
        active.push((ep.clone(), None));
        fallback.push((ep.clone(), None));
        continue;
      }
      online_cnt += 1;
      let skip = st
        .health_map
        .entry(ep.clone())
        .or_default()
        .should_skip(now, &hcfg);
      if skip {
        skipped_idx.push(idx);
        active.push((ep.clone(), None));
        fallback.push((ep.clone(), Some(store.clone())));
      } else {
        active_cnt += 1;
        active.push((ep.clone(), Some(store.clone())));
        fallback.push((ep.clone(), None));
      }
    }
    // Include skipped online CircuitOpen drives immediately when active drives fall below `k`.
    if active_cnt < min_needed && online_cnt >= min_needed {
      for idx in skipped_idx {
        active[idx].1 = fallback[idx].1.take();
      }
    }
    (active, fallback)
  }

  pub(crate) fn snapshot_drives_for_write(
    &self,
    pool_idx: usize,
    set_idx: usize,
    now: Instant,
    min_needed: usize,
  ) -> DriveSnapshot<B>
  where
    B: Clone,
  {
    self
      .snapshot_drives_for_read(pool_idx, set_idx, now, min_needed)
      .0
  }
}

fn attach_pool<B, M>(
  state: &mut ClusterState<B, M>,
  cfg: PoolCfg<B>,
  pool_state: PoolState,
) -> PoolResult<()> {
  let codec = validate_pool_profile(cfg.profile, state.cfg.max_ec_width)?;
  let mut set_idx_map = HashMap::with_capacity(cfg.set_li.len());
  for (idx, set) in cfg.set_li.iter().enumerate() {
    set_idx_map.insert(set.set_id, idx);
    for drive in &set.drive_li {
      state.endpoint_set.insert(drive.endpoint.clone());
      state.health_map.entry(drive.endpoint.clone()).or_default();
    }
  }
  let pool_idx = state.pool_li.len();
  state.pool_idx_map.insert(cfg.pool_id, pool_idx);
  state.identity_cache = None;
  let set_swrr_weights = vec![0_i128; cfg.set_li.len()];
  state.pool_li.push(ActivePool {
    pool_id: cfg.pool_id,
    weight: cfg.weight,
    swrr_weight: 0,
    state: pool_state,
    tier: cfg.tier,
    codec,
    set_li: cfg.set_li,
    set_swrr_weights,
    set_idx_map,
  });
  Ok(())
}

/// Rejects candidate layouts that conflict with the live routing topology.
fn validate_expand_layout<B, M>(state: &ClusterState<B, M>, layout: &PoolLayout) -> PoolResult<()> {
  if state.pool_idx_map.contains_key(&layout.pool_id) {
    return Err(PoolErr::DuplicatePool(layout.pool_id));
  }
  if layout.weight == 0 {
    return Err(PoolErr::ZeroWeight);
  }
  if layout.set_li.is_empty() {
    return Err(PoolErr::EmptyConfig);
  }
  let codec = validate_pool_profile(layout.profile, state.cfg.max_ec_width)?;
  let expected_drives = codec.profile().total_cnt();
  let mut seen_endpoint = HashSet::new();
  let mut seen_set = HashSet::new();
  for set in &layout.set_li {
    if !seen_set.insert(set.set_id) {
      return Err(PoolErr::EmptyConfig);
    }
    if set.endpoint_li.len() != expected_drives {
      return Err(PoolErr::DriveCountMismatch {
        expected: expected_drives,
        actual: set.endpoint_li.len(),
      });
    }
    for endpoint in &set.endpoint_li {
      if state.endpoint_set.contains(endpoint.as_ref()) || !seen_endpoint.insert(endpoint.clone()) {
        return Err(PoolErr::DuplicateEndpoint(endpoint.clone()));
      }
    }
  }
  Ok(())
}

/// Applies persisted per-drive online flags onto a matching local pool configuration.
fn apply_persisted_drive_online<B>(
  cfg: &mut PoolCfg<B>,
  set_meta_li: &[PersistedSetMeta],
) -> PoolResult<()> {
  for set_meta in set_meta_li {
    if set_meta.online_li.len() != set_meta.endpoints.len() {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: set_meta.endpoints.len() as u32,
        actual: set_meta.online_li.len() as u32,
      }));
    }
    let Some(local_set) = cfg
      .set_li
      .iter_mut()
      .find(|set| set.set_id == set_meta.set_id)
    else {
      continue;
    };
    for (drive, &online) in local_set.drive_li.iter_mut().zip(&set_meta.online_li) {
      drive.online = online;
    }
  }
  Ok(())
}

fn validate_persisted_expand<B>(
  candidate: &PersistedTopo,
  cfg: &PoolCfg<B>,
  expected_drives: usize,
) -> PoolResult<()> {
  if cfg.weight == 0 {
    return Err(PoolErr::ZeroWeight);
  }
  if cfg.set_li.is_empty() {
    return Err(PoolErr::EmptyConfig);
  }
  if candidate.pools.iter().any(|p| p.pool_id == cfg.pool_id) {
    return Err(PoolErr::DuplicatePool(cfg.pool_id));
  }
  let mut seen_endpoint = HashSet::new();
  for pool in &candidate.pools {
    for set in &pool.sets {
      for endpoint in &set.endpoints {
        seen_endpoint.insert(endpoint.clone());
      }
    }
  }
  let mut seen_set = HashSet::new();
  for set in &cfg.set_li {
    if !seen_set.insert(set.set_id) {
      return Err(PoolErr::EmptyConfig);
    }
    if set.drive_li.len() != expected_drives {
      return Err(PoolErr::DriveCountMismatch {
        expected: expected_drives,
        actual: set.drive_li.len(),
      });
    }
    for drive in &set.drive_li {
      if !drive.online {
        return Err(PoolErr::DriveOffline(drive.endpoint.clone()));
      }
      if !seen_endpoint.insert(drive.endpoint.clone()) {
        return Err(PoolErr::DuplicateEndpoint(drive.endpoint.clone()));
      }
    }
  }
  Ok(())
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Opens a cluster backed by `meta_store`, verifying locked `K+M` profiles on every restart.
  pub async fn open(
    meta_store: M,
    cfg: ClusterCfg,
    initial_pools: Vec<PoolCfg<B>>,
  ) -> PoolResult<Self> {
    Self::open_inner(meta_store, cfg, initial_pools, &[], true).await
  }

  /// Opens a cluster and persists `locators` alongside initial pools on first creation.
  pub async fn open_with_locators(
    meta_store: M,
    cfg: ClusterCfg,
    initial_pools: Vec<PoolCfg<B>>,
    locators: &[(Box<str>, DriveLocator)],
  ) -> PoolResult<Self> {
    Self::open_inner(meta_store, cfg, initial_pools, locators, true).await
  }

  /// Restores a known pool without ever creating a replacement topology.
  pub async fn open_existing(
    meta_store: M,
    cfg: ClusterCfg,
    initial_pools: Vec<PoolCfg<B>>,
  ) -> PoolResult<Self> {
    Self::open_inner(meta_store, cfg, initial_pools, &[], false).await
  }

  async fn open_inner(
    meta_store: M,
    cfg: ClusterCfg,
    initial_pools: Vec<PoolCfg<B>>,
    locators: &[(Box<str>, DriveLocator)],
    allow_create: bool,
  ) -> PoolResult<Self> {
    for attempt in 0..8 {
      let cluster = Self::with_meta_store(meta_store.clone(), cfg);
      if let Some(persisted) = load_persisted_topo(&meta_store).await? {
        let mut local_map: HashMap<PoolId, PoolCfg<B>> =
          HashMap::with_capacity(initial_pools.len());
        for p in initial_pools {
          let pid = p.pool_id;
          if local_map.insert(pid, p).is_some() {
            return Err(PoolErr::DuplicatePool(pid));
          }
        }
        for pmeta in &persisted.pools {
          if let Some(local) = local_map.get(&pmeta.pool_id) {
            validate_persisted_pool_topology(pmeta, local)?;
          }
        }
        {
          let mut st = cluster.state.borrow_mut();
          st.cluster_gen = persisted.cluster_gen;
          st.cfg.max_ec_width = st.cfg.max_ec_width.max(persisted.max_ec_width);
          for pmeta in persisted.pools {
            let pmeta_locators = collect_pool_locators(&pmeta);
            register_locators(&mut st, &pmeta_locators);
            if let Some(mut local) = local_map.remove(&pmeta.pool_id) {
              local.weight = pmeta.weight;
              local.tier = pmeta.tier;
              apply_persisted_drive_online(&mut local, &pmeta.sets)?;
              attach_pool(&mut st, local, pmeta.state)?;
            }
          }
          if !allow_create && let Some(&id) = local_map.keys().next() {
            return Err(PoolErr::UnknownPool(id));
          }
          // Attach any newly declared local pools only after validating persisted ones.
          register_locators(&mut st, locators);
          for (_, extra) in local_map {
            attach_pool(&mut st, extra, PoolState::Active)?;
          }
        }
        cluster.recover_open_state().await?;
        return Ok(cluster);
      }

      if !allow_create {
        return Err(PoolErr::StaleTicket);
      }

      if !initial_pools.is_empty() {
        let topo = {
          let mut st = cluster.state.borrow_mut();
          register_locators(&mut st, locators);
          for p in initial_pools.iter().cloned() {
            attach_pool(&mut st, p, PoolState::Active)?;
          }
          st.cluster_gen = 1;
          snapshot_topology_from(&st, 1)
        };
        if let Err(err) = persist_topo_cas(&meta_store, &topo).await {
          if matches!(err, PoolErr::StaleTicket) {
            cas_backoff_wait(attempt, None)
              .await
              .map_err(|_| PoolErr::Obj(ObjErr::Backend("cas backoff interrupted".into())))?;
            continue;
          }
          return Err(err);
        }
      }
      cluster.recover_open_state().await?;
      return Ok(cluster);
    }
    Err(PoolErr::StaleTicket)
  }
}
