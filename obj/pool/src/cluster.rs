//! Pool cluster topology, persistent bootstrap/tamper verification, expansion, and lifecycle.

use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_obj_ec::EcProfile;
use anydb_spi_obj::{CodecKind, ListCursor, ListPageReq, ObjErr, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use tier_codec::LocalTierCodec;

use crate::{
  catalog::{PersistedPoolMeta, PersistedSetMeta, PersistedTopo, topo_gen_key, topo_head_key},
  error::{PoolErr, PoolResult},
  heal_signal::RepairQueue,
  health::{DriveHealth, DriveHealthTracker, HealthCfg},
  stats::{KeyLock, StatsDelta},
  types::{
    ClusterCfg, ErasureSetCfg, ExpandTicket, POOL_ALG_EC_SIMD, PoolCfg, PoolCodec, PoolState,
    PoolStorageStats, validate_pool_profile,
  },
};

pub(crate) type DriveSnapshot<B> = Vec<(Box<str>, Option<B>)>;
type RawDriveRow<B> = (Box<str>, bool, B);

pub(crate) struct ActivePool<B> {
  pub(crate) pool_id: PoolId,
  pub(crate) weight: u32,
  pub(crate) state: PoolState,
  pub(crate) tier: Box<str>,
  pub(crate) codec: PoolCodec,
  pub(crate) set_li: Vec<ErasureSetCfg<B>>,
  pub(crate) set_idx_map: HashMap<SetId, usize>,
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
  pub(crate) health_map: HashMap<Box<str>, DriveHealthTracker>,
  pub(crate) codec: RefCell<Option<LocalTierCodec>>,
  pub(crate) write_cursor: u64,
  pub(crate) node_epoch: u64,
  pub(crate) local_seq: u64,
  pub(crate) max_allocated_ver: u64,
  pub(crate) storage_stats: PoolStorageStats,
  pub(crate) pack_raw_needle_bytes: u64,
  pub(crate) pack_dead_reported_bytes: u64,
  pub(crate) stats_delta: StatsDelta,
  pub(crate) aux_dirty: bool,
  pub(crate) stats_dirty_ops: u32,
  pub(crate) key_locks: KeyLock,
  pub(crate) repair_queue: RepairQueue,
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
        health_map: HashMap::new(),
        codec: RefCell::new(None),
        write_cursor: 0,
        node_epoch: 0,
        local_seq: 1,
        max_allocated_ver: 0,
        storage_stats: PoolStorageStats::default(),
        pack_raw_needle_bytes: 0,
        pack_dead_reported_bytes: 0,
        stats_delta: StatsDelta::default(),
        aux_dirty: false,
        stats_dirty_ops: 0,
        key_locks: KeyLock::default(),
        repair_queue: RepairQueue::default(),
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

  /// Current routing topology generation, incremented on every committed expansion.
  pub fn generation(&self) -> u64 {
    self.state.borrow().cluster_gen
  }

  /// Returns dual-view logical-vs-physical storage statistics recovered on [`Self::open`].
  #[must_use]
  pub fn storage_stats(&self) -> PoolStorageStats {
    self.state.borrow().storage_stats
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

  /// Overrides circuit-breaker parameters at runtime.
  pub fn set_health_cfg(&self, health: HealthCfg) {
    self.state.borrow_mut().cfg.health = health;
  }

  /// Returns the current lifecycle state of `pool_id`.
  pub fn pool_state(&self, pool_id: PoolId) -> Option<PoolState> {
    let st = self.state.borrow();
    let idx = *st.pool_idx_map.get(&pool_id)?;
    Some(st.pool_li[idx].state)
  }

  /// Returns the storage tier label of `pool_id`.
  pub fn pool_tier(&self, pool_id: PoolId) -> Option<Box<str>> {
    let st = self.state.borrow();
    let idx = *st.pool_idx_map.get(&pool_id)?;
    Some(st.pool_li[idx].tier.clone())
  }

  /// Returns the locked `K+M` erasure profile of `pool_id`.
  pub fn pool_profile(&self, pool_id: PoolId) -> Option<EcProfile> {
    let st = self.state.borrow();
    let idx = *st.pool_idx_map.get(&pool_id)?;
    Some(st.pool_li[idx].codec.profile())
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

  /// Returns how many times I/O was skipped for `endpoint` while circuit-broken.
  pub fn drive_skipped_cnt(&self, endpoint: &str) -> u64 {
    self
      .state
      .borrow()
      .health_map
      .get(endpoint)
      .map_or(0, DriveHealthTracker::skipped_cnt)
  }

  /// Updates the write weight of an existing pool (`0` drains new writes while preserving reads).
  pub fn set_pool_weight(&self, pool_id: PoolId, weight: u32) -> PoolResult<()> {
    let mut state = self.state.borrow_mut();
    let idx = *state
      .pool_idx_map
      .get(&pool_id)
      .ok_or(PoolErr::UnknownPool(pool_id))?;
    state.pool_li[idx].weight = weight;
    if weight == 0 && state.pool_li[idx].state == PoolState::Active {
      state.pool_li[idx].state = PoolState::Draining;
    } else if weight > 0 && state.pool_li[idx].state == PoolState::Draining {
      state.pool_li[idx].state = PoolState::Active;
    }
    Ok(())
  }

  /// Toggles the online flag of a specific drive endpoint across active pools.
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
      if toggled {
        break;
      }
    }
    if recovered {
      state.repair_queue.notify_sweep();
    }
    toggled
  }

  /// Step 1 of online expansion: validates candidate pool without altering routing.
  ///
  /// Heterogeneous pools may freely choose any valid `K+M` policy within `max_ec_width`.
  pub fn preflight_expand(&self, cfg: PoolCfg<B>) -> PoolResult<ExpandTicket<B>> {
    let state = self.state.borrow();
    if state.pool_idx_map.contains_key(&cfg.pool_id) {
      return Err(PoolErr::DuplicatePool(cfg.pool_id));
    }
    if cfg.weight == 0 {
      return Err(PoolErr::ZeroWeight);
    }
    if cfg.set_li.is_empty() {
      return Err(PoolErr::EmptyConfig);
    }
    let codec = validate_pool_profile(cfg.profile, state.cfg.max_ec_width)?;
    let expected_drives = codec.profile().total_cnt();
    let mut seen_endpoint = HashSet::new();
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
        if state.endpoint_set.contains(drive.endpoint.as_ref())
          || !seen_endpoint.insert(drive.endpoint.clone())
        {
          return Err(PoolErr::DuplicateEndpoint(drive.endpoint.clone()));
        }
      }
    }

    Ok(ExpandTicket {
      expected_gen: state.cluster_gen,
      cfg,
    })
  }

  /// Step 2 of online expansion (in-memory): atomically attaches a preflighted pool.
  pub fn commit_expand(&self, ticket: ExpandTicket<B>) -> PoolResult<u64> {
    let mut state = self.state.borrow_mut();
    if ticket.expected_gen != state.cluster_gen {
      return Err(PoolErr::StaleTicket);
    }
    attach_pool(&mut state, ticket.cfg, PoolState::Active)?;
    state.cluster_gen = state.cluster_gen.wrapping_add(1);
    Ok(state.cluster_gen)
  }

  pub(crate) fn select_target(&self, tier: Option<&str>) -> PoolResult<WriteTarget> {
    let mut state = self.state.borrow_mut();
    if state.pool_li.is_empty() {
      return Err(PoolErr::NoActivePool);
    }
    let mut total_weight = 0_u64;
    for pool in &state.pool_li {
      if pool.state != PoolState::Active || pool.weight == 0 {
        continue;
      }
      if let Some(want) = tier
        && pool.tier.as_ref() != want
      {
        continue;
      }
      total_weight += u64::from(pool.weight);
    }
    if total_weight == 0 {
      return if let Some(want) = tier {
        Err(PoolErr::NoMatchingTier(want.into()))
      } else {
        Err(PoolErr::NoWritablePool)
      };
    }

    let pick = state.write_cursor % total_weight;
    state.write_cursor = state.write_cursor.wrapping_add(1);
    let mut acc = 0_u64;
    let mut chosen_pool_idx = 0;
    for (idx, pool) in state.pool_li.iter().enumerate() {
      if pool.state != PoolState::Active || pool.weight == 0 {
        continue;
      }
      if let Some(want) = tier
        && pool.tier.as_ref() != want
      {
        continue;
      }
      acc += u64::from(pool.weight);
      if pick < acc {
        chosen_pool_idx = idx;
        break;
      }
    }
    let pool = &state.pool_li[chosen_pool_idx];
    let set_idx = (state.write_cursor as usize) % pool.set_li.len();
    let set_id = pool.set_li[set_idx].set_id;
    Ok(WriteTarget {
      pool_id: pool.pool_id,
      set_id,
      codec: pool.codec.clone(),
      pool_idx: chosen_pool_idx,
      set_idx,
    })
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
  state.pool_li.push(ActivePool {
    pool_id: cfg.pool_id,
    weight: cfg.weight,
    state: pool_state,
    tier: cfg.tier,
    codec,
    set_li: cfg.set_li,
    set_idx_map,
  });
  Ok(())
}

fn snapshot_topology_from<B, M>(st: &ClusterState<B, M>, cluster_gen: u64) -> PersistedTopo {
  let pools = st
    .pool_li
    .iter()
    .map(|p| PersistedPoolMeta {
      pool_id: p.pool_id,
      profile: p.codec.profile(),
      weight: p.weight,
      state: p.state,
      tier: p.tier.clone(),
      alg_id: POOL_ALG_EC_SIMD,
      incompat_flags: 0,
      sets: p
        .set_li
        .iter()
        .map(|s| PersistedSetMeta {
          set_id: s.set_id,
          endpoints: s.drive_li.iter().map(|d| d.endpoint.clone()).collect(),
        })
        .collect(),
    })
    .collect();
  PersistedTopo {
    cluster_gen,
    max_ec_width: st.cfg.max_ec_width,
    pools,
  }
}

fn topo_mismatch(msg: String) -> PoolErr {
  PoolErr::Obj(ObjErr::InvalidArg(msg.into()))
}

fn validate_persisted_pool_topology<B>(
  pmeta: &PersistedPoolMeta,
  local: &PoolCfg<B>,
) -> PoolResult<()> {
  if local.profile != pmeta.profile {
    return Err(PoolErr::PoolProfileTampered {
      pool_id: pmeta.pool_id,
      expected_k: pmeta.profile.data_cnt,
      expected_m: pmeta.profile.parity_cnt,
      actual_k: local.profile.data_cnt,
      actual_m: local.profile.parity_cnt,
    });
  }
  if local.set_li.len() != pmeta.sets.len() {
    let msg = format!(
      "pool {} set count: {} != {}",
      pmeta.pool_id.0,
      pmeta.sets.len(),
      local.set_li.len()
    );
    return Err(topo_mismatch(msg));
  }
  let mut local_sets: HashMap<SetId, &ErasureSetCfg<B>> =
    HashMap::with_capacity(local.set_li.len());
  for set in &local.set_li {
    if local_sets.insert(set.set_id, set).is_some() {
      return Err(PoolErr::EmptyConfig);
    }
  }
  for pset in &pmeta.sets {
    let lset = local_sets.get(&pset.set_id).ok_or_else(|| {
      topo_mismatch(format!(
        "pool {} missing set {}",
        pmeta.pool_id.0, pset.set_id.0
      ))
    })?;
    if lset.drive_li.len() != pset.endpoints.len() {
      return Err(PoolErr::DriveCountMismatch {
        expected: pset.endpoints.len(),
        actual: lset.drive_li.len(),
      });
    }
    for (idx, (want_ep, drv)) in pset.endpoints.iter().zip(&lset.drive_li).enumerate() {
      if want_ep.as_ref() != drv.endpoint.as_ref() {
        let msg = format!(
          "pool {} set {} drive {idx}: {want_ep} != {}",
          pmeta.pool_id.0, pset.set_id.0, drv.endpoint
        );
        return Err(topo_mismatch(msg));
      }
    }
  }
  Ok(())
}

pub(crate) async fn load_persisted_topo<M: ObjStore>(
  meta: &M,
) -> PoolResult<Option<PersistedTopo>> {
  let head_key = topo_head_key()?;
  let mut best = match meta.get(&head_key).await {
    Ok(obj) => Some(PersistedTopo::decode(&obj.data)?),
    Err(ObjErr::NotFound) => None,
    Err(err) => return Err(err.into()),
  };
  let mut cursor = best
    .as_ref()
    .map(|t| topo_gen_key(t.cluster_gen).map(|k| ListCursor::new(k.as_str())))
    .transpose()?;
  let mut last_key = None;
  loop {
    let page = meta
      .list_page(&ListPageReq {
        prefix: "sys/pool/topo/g/".into(),
        start_after: cursor,
        limit: 256,
      })
      .await?;
    if let Some(last) = page.item_li.last() {
      last_key = Some(last.key.clone());
    }
    if !page.truncated || page.next_cursor.is_none() {
      break;
    }
    cursor = page.next_cursor;
  }
  if let Some(gkey) = last_key {
    match meta.get(&gkey).await {
      Ok(obj) => {
        let cand = PersistedTopo::decode(&obj.data)?;
        if best
          .as_ref()
          .is_none_or(|cur| cand.cluster_gen > cur.cluster_gen)
        {
          best = Some(cand);
        }
      }
      Err(ObjErr::NotFound) => {}
      Err(err) => return Err(err.into()),
    }
  }
  Ok(best)
}

async fn persist_topo_cas<M: ObjStore>(meta: &M, topo: &PersistedTopo) -> PoolResult<()> {
  let encoded = topo.encode();
  let gkey = topo_gen_key(topo.cluster_gen)?;
  let raw_absent = PutCond::if_absent().with_codec(CodecKind::Raw);
  match meta.put(&gkey, &encoded, raw_absent.clone()).await {
    Ok(_) => {}
    Err(ObjErr::AlreadyExists) => return Err(PoolErr::StaleTicket),
    Err(err) => return Err(err.into()),
  }
  let head_key = topo_head_key()?;
  for _ in 0..64 {
    let cond = match meta.get(&head_key).await {
      Ok(obj) => {
        if PersistedTopo::decode(&obj.data)?.cluster_gen >= topo.cluster_gen {
          return Ok(());
        }
        PutCond::if_version(obj.meta.version).with_codec(CodecKind::Raw)
      }
      Err(ObjErr::NotFound) => raw_absent.clone(),
      Err(err) => return Err(err.into()),
    };
    match meta.put(&head_key, &encoded, cond).await {
      Ok(_) => return Ok(()),
      Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => continue,
      Err(err) => return Err(err.into()),
    }
  }
  Err(PoolErr::Obj(ObjErr::Backend("topo head cas limit".into())))
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Opens a cluster backed by `meta_store`, verifying locked `K+M` profiles on every restart.
  pub async fn open(
    meta_store: M,
    cfg: ClusterCfg,
    initial_pools: Vec<PoolCfg<B>>,
  ) -> PoolResult<Self> {
    for _ in 0..8 {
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
            if let Some(mut local) = local_map.remove(&pmeta.pool_id) {
              local.weight = pmeta.weight;
              local.tier = pmeta.tier;
              attach_pool(&mut st, local, pmeta.state)?;
            }
          }
          // Attach any newly declared local pools only after validating persisted ones.
          for (_, extra) in local_map {
            attach_pool(&mut st, extra, PoolState::Active)?;
          }
        }
        cluster.recover_open_state().await?;
        return Ok(cluster);
      }

      if !initial_pools.is_empty() {
        let topo = {
          let mut st = cluster.state.borrow_mut();
          for p in initial_pools.iter().cloned() {
            attach_pool(&mut st, p, PoolState::Active)?;
          }
          st.cluster_gen = 1;
          snapshot_topology_from(&st, 1)
        };
        if let Err(err) = persist_topo_cas(&meta_store, &topo).await {
          if matches!(err, PoolErr::StaleTicket) {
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

  /// Persists a preflighted expansion atomically using compare-and-swap on `cluster_gen`.
  pub async fn commit_expand_persisted(&self, ticket: ExpandTicket<B>) -> PoolResult<u64> {
    let meta = self.state.borrow().meta_store.clone();
    let persisted_gen = load_persisted_topo(&meta)
      .await?
      .map_or(0, |t| t.cluster_gen);
    let cur_gen = self.state.borrow().cluster_gen.max(persisted_gen);
    if ticket.expected_gen != cur_gen {
      return Err(PoolErr::StaleTicket);
    }
    let next_gen = cur_gen.saturating_add(1);
    let mut candidate = self.snapshot_topology(next_gen);
    let cfg = ticket.cfg;
    let codec = validate_pool_profile(cfg.profile, self.state.borrow().cfg.max_ec_width)?;
    candidate.pools.push(PersistedPoolMeta {
      pool_id: cfg.pool_id,
      profile: codec.profile(),
      weight: cfg.weight,
      state: PoolState::Active,
      tier: cfg.tier.clone(),
      alg_id: POOL_ALG_EC_SIMD,
      incompat_flags: 0,
      sets: cfg
        .set_li
        .iter()
        .map(|s| PersistedSetMeta {
          set_id: s.set_id,
          endpoints: s.drive_li.iter().map(|d| d.endpoint.clone()).collect(),
        })
        .collect(),
    });
    persist_topo_cas(&meta, &candidate).await?;

    let mut st = self.state.borrow_mut();
    attach_pool(&mut st, cfg, PoolState::Active)?;
    st.cluster_gen = next_gen;
    Ok(next_gen)
  }

  /// Transitions an `Active` pool to `Draining` and persists the new topology generation.
  pub async fn drain_pool_persisted(&self, pool_id: PoolId) -> PoolResult<u64> {
    self
      .transition_pool_persisted(pool_id, PoolState::Draining)
      .await
  }

  /// Transitions a `Draining` pool to `Decommissioned` and persists the new topology generation.
  pub async fn decommission_pool_persisted(&self, pool_id: PoolId) -> PoolResult<u64> {
    self
      .transition_pool_persisted(pool_id, PoolState::Decommissioned)
      .await
  }

  async fn transition_pool_persisted(&self, pool_id: PoolId, target: PoolState) -> PoolResult<u64> {
    let (meta, mem_state, mem_gen) = {
      let st = self.state.borrow();
      let idx = *st
        .pool_idx_map
        .get(&pool_id)
        .ok_or(PoolErr::UnknownPool(pool_id))?;
      (st.meta_store.clone(), st.pool_li[idx].state, st.cluster_gen)
    };
    let (cur_state, cur_gen, mut topo) = match load_persisted_topo(&meta).await? {
      Some(pt) => {
        let st = pt
          .pools
          .iter()
          .find(|p| p.pool_id == pool_id)
          .map_or(mem_state, |p| p.state);
        (st, pt.cluster_gen.max(mem_gen), pt)
      }
      None => (mem_state, mem_gen, self.snapshot_topology(mem_gen)),
    };
    let allowed = matches!(
      (cur_state, target),
      (PoolState::Active, PoolState::Draining) | (PoolState::Draining, PoolState::Decommissioned)
    );
    if !allowed {
      return Err(PoolErr::InvalidStateTransition {
        pool_id,
        from: cur_state,
        to: target,
      });
    }
    let next_gen = cur_gen.saturating_add(1);
    topo.cluster_gen = next_gen;
    if let Some(p) = topo.pools.iter_mut().find(|p| p.pool_id == pool_id) {
      (p.state, p.weight) = (target, 0);
    } else if let Some(mut p) = self
      .snapshot_topology(next_gen)
      .pools
      .into_iter()
      .find(|p| p.pool_id == pool_id)
    {
      (p.state, p.weight) = (target, 0);
      topo.pools.push(p);
    }
    persist_topo_cas(&meta, &topo).await?;
    let mut st = self.state.borrow_mut();
    if let Some(&idx) = st.pool_idx_map.get(&pool_id) {
      (st.pool_li[idx].state, st.pool_li[idx].weight) = (target, 0);
    }
    st.cluster_gen = next_gen;
    Ok(next_gen)
  }

  /// Returns the number of active entries currently retained in the per-key lock table.
  pub fn key_lock_table_len(&self) -> usize {
    self.state.borrow().key_locks.len()
  }
}
