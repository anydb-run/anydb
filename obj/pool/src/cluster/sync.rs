//! Hot persisted-topology synchronization, cold-start multi-pool recovery, and drive locators.

use core::{future::Future, pin::Pin};
use std::rc::Rc;

use anydb_spi_obj::ObjStore;
use ihash::{HashMap, HashSet, HashSetExt};

use super::{
  ClusterState, PoolCluster, apply_persisted_drive_online, attach_pool,
  topology::{
    ensure_persisted_cluster_uuid, load_persisted_topo, validate_persisted_pool_topology,
  },
};
use crate::{
  catalog::{DriveLocator, PersistedPoolMeta, PersistedTopo, TopoPoolDesc},
  error::{PoolErr, PoolResult},
  types::{ClusterCfg, PoolCfg, PoolState},
};

/// Shared async resolver translating persisted pool descriptors into live drive handles.
pub type TopoPoolResolver<B> =
  Rc<dyn Fn(TopoPoolDesc) -> Pin<Box<dyn Future<Output = PoolResult<PoolCfg<B>>>>>>;

/// Summary returned by [`PoolCluster::sync_persisted_topo`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TopoSyncReport {
  /// Persisted cluster generation observed after sync (`0` when no topology exists).
  pub generation: u64,
  /// Number of newly mounted pools attached during this sync.
  pub mounted_pools: usize,
  /// Number of existing pools whose weight, state, or tier changed.
  pub updated_pools: usize,
  /// Number of per-drive online flags changed.
  pub updated_drives: usize,
}

pub(super) fn format_vol_uuid_hex(uuid: [u8; 16]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(32);
  for b in uuid {
    out.push(char::from(HEX[usize::from(b >> 4)]));
    out.push(char::from(HEX[usize::from(b & 0x0f)]));
  }
  out
}

pub(super) fn collect_pool_locators(pmeta: &PersistedPoolMeta) -> Vec<(Box<str>, DriveLocator)> {
  let mut out = Vec::new();
  for set in &pmeta.sets {
    for (idx, ep) in set.endpoints.iter().enumerate() {
      if let Some(loc) = set.locators.get(idx) {
        out.push((ep.clone(), loc.clone()));
      }
    }
  }
  out
}

pub(super) fn register_locators<B, M>(
  state: &mut ClusterState<B, M>,
  locators: &[(Box<str>, DriveLocator)],
) {
  for (endpoint, locator) in locators {
    state.locator_map.insert(endpoint.clone(), locator.clone());
  }
}

pub(super) fn validate_no_vol_uuid_conflict<B>(
  candidate: &PersistedTopo,
  cfg: &PoolCfg<B>,
  locator_map: &HashMap<Box<str>, DriveLocator>,
) -> PoolResult<()> {
  let mut seen_uuid: HashSet<[u8; 16]> = HashSet::new();
  for pool in &candidate.pools {
    for set in &pool.sets {
      for loc in &set.locators {
        if loc.vol_uuid != [0; 16] {
          seen_uuid.insert(loc.vol_uuid);
        }
      }
    }
  }
  for set in &cfg.set_li {
    for drive in &set.drive_li {
      if let Some(loc) = locator_map.get(drive.endpoint.as_ref())
        && loc.vol_uuid != [0; 16]
        && !seen_uuid.insert(loc.vol_uuid)
      {
        return Err(PoolErr::DuplicateEndpoint(
          format!("vol_uuid#{}", format_vol_uuid_hex(loc.vol_uuid)).into(),
        ));
      }
    }
  }
  Ok(())
}

impl<B, M> PoolCluster<B, M> {
  /// Records durable physical locator metadata for `endpoint`.
  pub fn set_drive_locator(&self, endpoint: impl Into<Box<str>>, locator: DriveLocator) {
    self
      .state
      .borrow_mut()
      .locator_map
      .insert(endpoint.into(), locator);
  }

  /// Records durable physical locator metadata for multiple drive endpoints.
  pub fn set_drive_locators(&self, locators: &[(Box<str>, DriveLocator)]) {
    let mut st = self.state.borrow_mut();
    register_locators(&mut st, locators);
  }

  /// Returns the persisted physical locator recorded for `endpoint`, if any.
  #[must_use]
  pub fn drive_locator(&self, endpoint: &str) -> Option<DriveLocator> {
    self.state.borrow().locator_map.get(endpoint).cloned()
  }

  /// Returns `true` when any currently registered drive owns the non-zero `vol_uuid`.
  #[must_use]
  pub fn has_vol_uuid(&self, vol_uuid: [u8; 16]) -> bool {
    if vol_uuid == [0; 16] {
      return false;
    }
    let st = self.state.borrow();
    st.locator_map.values().any(|loc| loc.vol_uuid == vol_uuid)
  }

  /// Installs a resolver used for on-demand refresh when read/write hits [`PoolErr::UnknownPool`].
  pub fn set_topo_resolver(&self, resolver: TopoPoolResolver<B>) {
    self.state.borrow_mut().topo_resolver = Some(resolver);
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Restores all non-`Decommissioned` pools from persisted `sys/pool/topo/head`.
  ///
  /// Fails with [`PoolErr::StaleTicket`] when no persisted topology exists yet.
  pub async fn open_from_persisted<F, Fut>(
    meta_store: M,
    cfg: ClusterCfg,
    mut resolver: F,
  ) -> PoolResult<Self>
  where
    F: FnMut(&TopoPoolDesc) -> Fut,
    Fut: Future<Output = PoolResult<PoolCfg<B>>>,
  {
    let Some(persisted) = load_persisted_topo(&meta_store).await? else {
      return Err(PoolErr::StaleTicket);
    };
    let cluster = Self::with_meta_store(meta_store.clone(), cfg);
    let mut resolved = Vec::new();
    for pmeta in &persisted.pools {
      if pmeta.state == PoolState::Decommissioned {
        continue;
      }
      let desc = TopoPoolDesc::from_meta(pmeta);
      let mut local = resolver(&desc).await?;
      validate_persisted_pool_topology(pmeta, &local)?;
      local.weight = pmeta.weight;
      local.tier = pmeta.tier.clone();
      apply_persisted_drive_online(&mut local, &pmeta.sets)?;
      resolved.push((pmeta.state, local, collect_pool_locators(pmeta)));
    }
    {
      let mut st = cluster.state.borrow_mut();
      st.cluster_gen = persisted.cluster_gen;
      st.cfg.max_ec_width = st.cfg.max_ec_width.max(persisted.max_ec_width);
      for (pstate, local, locators) in resolved {
        register_locators(&mut st, &locators);
        attach_pool(&mut st, local, pstate)?;
      }
      for pmeta in &persisted.pools {
        register_locators(&mut st, &collect_pool_locators(pmeta));
      }
    }
    let uuid = ensure_persisted_cluster_uuid(&meta_store).await?;
    cluster.state.borrow_mut().cluster_uuid = Some(uuid);
    cluster.recover_open_state().await?;
    Ok(cluster)
  }

  /// Refreshes persisted topology using the installed resolver, if one is configured.
  pub async fn sync_persisted_topo_if_configured(&self) -> PoolResult<Option<TopoSyncReport>> {
    let Some(resolver) = self.state.borrow().topo_resolver.clone() else {
      return Ok(None);
    };
    self
      .sync_persisted_topo(|desc| resolver(desc.clone()))
      .await
      .map(Some)
  }

  /// Incrementally syncs pools, weights, states, and drive online flags from persisted `PTOP`.
  ///
  /// When the persisted `cluster_gen` is greater than the in-memory generation, any missing
  /// non-`Decommissioned` pool is resolved via `resolver` and attached without restart, while
  /// existing pools and drive online flags are updated in place.
  pub async fn sync_persisted_topo<F, Fut>(&self, mut resolver: F) -> PoolResult<TopoSyncReport>
  where
    F: FnMut(&TopoPoolDesc) -> Fut,
    Fut: Future<Output = PoolResult<PoolCfg<B>>>,
  {
    let (meta, mem_gen, has_uuid) = {
      let st = self.state.borrow();
      (
        st.meta_store.clone(),
        st.cluster_gen,
        st.cluster_uuid.is_some(),
      )
    };
    let Some(persisted) = load_persisted_topo(&meta).await? else {
      return Ok(TopoSyncReport {
        generation: mem_gen,
        ..TopoSyncReport::default()
      });
    };
    if persisted.cluster_gen <= mem_gen {
      return Ok(TopoSyncReport {
        generation: mem_gen,
        ..TopoSyncReport::default()
      });
    }
    let resolved_uuid = if has_uuid {
      None
    } else {
      Some(ensure_persisted_cluster_uuid(&meta).await?)
    };

    let missing_li: Vec<PersistedPoolMeta> = {
      let st = self.state.borrow();
      persisted
        .pools
        .iter()
        .filter(|p| {
          p.state != PoolState::Decommissioned && !st.pool_idx_map.contains_key(&p.pool_id)
        })
        .cloned()
        .collect()
    };

    let mut newly_resolved = Vec::with_capacity(missing_li.len());
    for pmeta in &missing_li {
      let desc = TopoPoolDesc::from_meta(pmeta);
      let mut local = resolver(&desc).await?;
      validate_persisted_pool_topology(pmeta, &local)?;
      local.weight = pmeta.weight;
      local.tier = pmeta.tier.clone();
      apply_persisted_drive_online(&mut local, &pmeta.sets)?;
      newly_resolved.push((pmeta.state, local, collect_pool_locators(pmeta)));
    }

    let mut st = self.state.borrow_mut();
    if persisted.cluster_gen <= st.cluster_gen {
      return Ok(TopoSyncReport {
        generation: st.cluster_gen,
        ..TopoSyncReport::default()
      });
    }
    st.cfg.max_ec_width = st.cfg.max_ec_width.max(persisted.max_ec_width);
    if st.cluster_uuid.is_none()
      && let Some(uuid) = resolved_uuid
    {
      st.cluster_uuid = Some(uuid);
    }

    let mut report = TopoSyncReport {
      generation: persisted.cluster_gen,
      ..TopoSyncReport::default()
    };
    let mut recovered = false;

    for (pstate, local, locators) in newly_resolved {
      if !st.pool_idx_map.contains_key(&local.pool_id) {
        register_locators(&mut st, &locators);
        attach_pool(&mut st, local, pstate)?;
        report.mounted_pools += 1;
      }
    }

    for pmeta in &persisted.pools {
      register_locators(&mut st, &collect_pool_locators(pmeta));
      let Some(&pool_idx) = st.pool_idx_map.get(&pmeta.pool_id) else {
        continue;
      };
      let pool = &mut st.pool_li[pool_idx];
      let mut changed = false;
      if pool.weight != pmeta.weight {
        pool.weight = pmeta.weight;
        changed = true;
      }
      if pool.state != pmeta.state {
        pool.state = pmeta.state;
        changed = true;
      }
      if pool.tier != pmeta.tier {
        pool.tier = pmeta.tier.clone();
        changed = true;
      }
      if changed {
        report.updated_pools += 1;
      }
      for pset in &pmeta.sets {
        let Some(&set_idx) = pool.set_idx_map.get(&pset.set_id) else {
          continue;
        };
        let local_set = &mut pool.set_li[set_idx];
        for (drive, &online) in local_set.drive_li.iter_mut().zip(&pset.online_li) {
          if drive.online != online {
            if !drive.online && online {
              recovered = true;
            }
            drive.online = online;
            report.updated_drives += 1;
          }
        }
      }
    }

    if recovered {
      st.repair_queue.notify_sweep();
    }
    st.cluster_gen = persisted.cluster_gen;
    Ok(report)
  }
}
