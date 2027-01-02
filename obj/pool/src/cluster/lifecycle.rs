//! Persistent topology lifecycle operations: expansion, drain, weight, and drive state.

use anydb_spi_obj::{ObjErr, ObjStore};
use anydb_spi_type::PoolId;

use super::{
  DriveOnlineChange, PoolCluster, attach_pool,
  sync::{register_locators, validate_no_vol_uuid_conflict},
  topology::{
    ensure_persisted_cluster_uuid, load_persisted_topo, persist_topo_cas, validate_persisted_expand,
  },
};
use crate::{
  catalog::{DriveLocator, PersistedPoolMeta, PersistedSetMeta, PersistedTopo},
  error::{PoolErr, PoolResult},
  types::{ExpandTicket, POOL_ALG_EC_SIMD, PoolState, validate_pool_profile},
};

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Persists a preflighted expansion by appending to the latest persisted topology.
  pub async fn commit_expand_persisted(&self, ticket: ExpandTicket<B>) -> PoolResult<u64> {
    self
      .commit_expand_persisted_with_locators(ticket, &[])
      .await
  }

  /// Persists a preflighted expansion together with durable physical drive locators.
  ///
  /// Rejects duplicate non-zero `vol_uuid` values against both the persisted topology and the
  /// candidate pool before CAS commit.
  pub async fn commit_expand_persisted_with_locators(
    &self,
    ticket: ExpandTicket<B>,
    locators: &[(Box<str>, DriveLocator)],
  ) -> PoolResult<u64> {
    let (meta, mem_gen, mem_max_width, mut loc_map) = {
      let st = self.state.borrow();
      (
        st.meta_store.clone(),
        st.cluster_gen,
        st.cfg.max_ec_width,
        st.locator_map.clone(),
      )
    };
    for (endpoint, locator) in locators {
      loc_map.insert(endpoint.clone(), locator.clone());
    }
    let persisted = load_persisted_topo(&meta).await?;
    let persisted_gen = persisted.as_ref().map_or(0, |t| t.cluster_gen);
    let cur_gen = mem_gen.max(persisted_gen);
    if ticket.expected_gen != cur_gen {
      return Err(PoolErr::StaleTicket);
    }
    let next_gen = cur_gen.saturating_add(1);
    let mut candidate = match persisted {
      Some(topo) => topo,
      None => self.snapshot_topology(next_gen),
    };
    let cfg = ticket.cfg;
    let width = mem_max_width.max(candidate.max_ec_width);
    let codec = validate_pool_profile(cfg.profile, width)?;
    let expected_drives = codec.profile().total_cnt();
    validate_persisted_expand(&candidate, &cfg, expected_drives)?;
    validate_no_vol_uuid_conflict(&candidate, &cfg, &loc_map)?;
    candidate.cluster_gen = next_gen;
    candidate.max_ec_width = width;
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
          online_li: s.drive_li.iter().map(|d| d.online).collect(),
          locators: s
            .drive_li
            .iter()
            .map(|d| {
              loc_map
                .get(d.endpoint.as_ref())
                .cloned()
                .unwrap_or_default()
            })
            .collect(),
        })
        .collect(),
    });
    persist_topo_cas(&meta, &candidate).await?;
    let uuid = if let Some(id) = self.state.borrow().cluster_uuid {
      id
    } else {
      ensure_persisted_cluster_uuid(&meta).await?
    };

    let mut st = self.state.borrow_mut();
    st.cluster_uuid = Some(uuid);
    st.cfg.max_ec_width = width;
    register_locators(&mut st, locators);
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

  /// Loads the latest topology (persisted or snapshot), lets `mutate` update it, CAS-persists the
  /// bumped generation when `mutate` returns `Ok(Some(out))`, and then updates in-memory state.
  async fn mutate_topo_persisted<R>(
    &self,
    mutate: impl FnOnce(&mut PersistedTopo, u64) -> PoolResult<Option<(bool, R)>>,
    apply_mem: impl FnOnce(&mut super::ClusterState<B, M>, &R, Option<u64>),
  ) -> PoolResult<Option<R>> {
    let (meta, mem_gen) = {
      let st = self.state.borrow();
      (st.meta_store.clone(), st.cluster_gen)
    };
    let (cur_gen, mut topo) = match load_persisted_topo(&meta).await? {
      Some(pt) => {
        if pt.cluster_gen > mem_gen {
          return Err(PoolErr::StaleTicket);
        }
        (pt.cluster_gen.max(mem_gen), pt)
      }
      None => (mem_gen, self.snapshot_topology(mem_gen)),
    };
    let next_gen = cur_gen.saturating_add(1);
    let Some((changed, out)) = mutate(&mut topo, next_gen)? else {
      return Ok(None);
    };
    let persisted_gen = if changed {
      topo.cluster_gen = next_gen;
      persist_topo_cas(&meta, &topo).await?;
      Some(next_gen)
    } else {
      None
    };
    let mut st = self.state.borrow_mut();
    apply_mem(&mut st, &out, persisted_gen);
    if let Some(topo_gen) = persisted_gen {
      st.cluster_gen = topo_gen;
    }
    Ok(Some(out))
  }

  /// Persists a drive online state change through topology CAS like `drain_pool_persisted`.
  ///
  /// Returns `Ok(None)` when `endpoint` is absent from the persisted topology. A request that
  /// matches the persisted state is idempotent and reports `toggled = false` without a new
  /// generation. The offline state survives restart because the generation records it per
  /// endpoint.
  pub async fn set_drive_online_persisted(
    &self,
    endpoint: &str,
    online: bool,
  ) -> PoolResult<Option<DriveOnlineChange>> {
    let known = self.state.borrow().endpoint_set.contains(endpoint);
    if !known {
      return Ok(None);
    }
    let cur_mem_gen = self.state.borrow().cluster_gen;
    let res = self
      .mutate_topo_persisted(
        |topo, next_gen| {
          let mut matched = false;
          let mut toggled = false;
          for pool in &mut topo.pools {
            for set in &mut pool.sets {
              if set.online_li.len() != set.endpoints.len() {
                return Err(PoolErr::Obj(ObjErr::Corrupt {
                  expected: set.endpoints.len() as u32,
                  actual: set.online_li.len() as u32,
                }));
              }
              for (idx, ep) in set.endpoints.iter().enumerate() {
                if ep.as_ref() == endpoint {
                  matched = true;
                  if set.online_li[idx] != online {
                    set.online_li[idx] = online;
                    toggled = true;
                  }
                }
              }
            }
          }
          if !matched {
            return Ok(None);
          }
          let topo_gen = if toggled {
            next_gen
          } else {
            topo.cluster_gen.max(cur_mem_gen)
          };
          Ok(Some((
            toggled,
            DriveOnlineChange {
              toggled,
              generation: topo_gen,
            },
          )))
        },
        |_, _, _| {},
      )
      .await?;
    if res.is_some() {
      self.set_drive_online(endpoint, online);
    }
    Ok(res)
  }

  /// Updates `pool_id` write weight (`0` enters `Draining`) and CAS-persists the new generation.
  pub async fn set_pool_weight_persisted(&self, pool_id: PoolId, weight: u32) -> PoolResult<u64> {
    let mem_state = {
      let st = self.state.borrow();
      let idx = *st
        .pool_idx_map
        .get(&pool_id)
        .ok_or(PoolErr::UnknownPool(pool_id))?;
      st.pool_li[idx].state
    };
    let out = self
      .mutate_topo_persisted(
        |topo, _| {
          let cur_state = topo
            .pools
            .iter()
            .find(|p| p.pool_id == pool_id)
            .map_or(mem_state, |p| p.state);
          if cur_state == PoolState::Decommissioned {
            return Err(PoolErr::PoolDecommissioned(pool_id));
          }
          let next_state = if weight == 0 && cur_state == PoolState::Active {
            PoolState::Draining
          } else if weight > 0 && cur_state == PoolState::Draining {
            PoolState::Active
          } else {
            cur_state
          };
          if let Some(p) = topo.pools.iter_mut().find(|p| p.pool_id == pool_id) {
            (p.weight, p.state) = (weight, next_state);
          }
          Ok(Some((true, next_state)))
        },
        |st, &next_state, _| {
          if let Some(&idx) = st.pool_idx_map.get(&pool_id) {
            (st.pool_li[idx].weight, st.pool_li[idx].state) = (weight, next_state);
          }
        },
      )
      .await?;
    debug_assert!(out.is_some());
    Ok(self.state.borrow().cluster_gen)
  }

  /// Transitions a `Draining` pool to `Decommissioned` and persists the new topology generation.
  ///
  /// Callers must first verify via an authoritative [`PoolCluster::has_live_objects_in_pool`]
  /// scan returning `Ok(false)` that no live objects remain in `pool_id`.
  pub async fn decommission_pool_persisted(&self, pool_id: PoolId) -> PoolResult<u64> {
    self
      .transition_pool_persisted(pool_id, PoolState::Decommissioned)
      .await
  }

  async fn transition_pool_persisted(&self, pool_id: PoolId, target: PoolState) -> PoolResult<u64> {
    let mem_state = {
      let st = self.state.borrow();
      let idx = *st
        .pool_idx_map
        .get(&pool_id)
        .ok_or(PoolErr::UnknownPool(pool_id))?;
      st.pool_li[idx].state
    };
    let snap = self.snapshot_topology(self.state.borrow().cluster_gen);
    let out = self
      .mutate_topo_persisted(
        |topo, _| {
          let cur_state = topo
            .pools
            .iter()
            .find(|p| p.pool_id == pool_id)
            .map_or(mem_state, |p| p.state);
          let allowed = matches!(
            (cur_state, target),
            (PoolState::Active, PoolState::Draining)
              | (PoolState::Draining, PoolState::Decommissioned)
          );
          if !allowed {
            return Err(PoolErr::InvalidStateTransition {
              pool_id,
              from: cur_state,
              to: target,
            });
          }
          if let Some(p) = topo.pools.iter_mut().find(|p| p.pool_id == pool_id) {
            (p.state, p.weight) = (target, 0);
          } else if let Some(mut p) = snap.pools.into_iter().find(|p| p.pool_id == pool_id) {
            (p.state, p.weight) = (target, 0);
            topo.pools.push(p);
          }
          Ok(Some((true, ())))
        },
        |st, _, _| {
          if let Some(&idx) = st.pool_idx_map.get(&pool_id) {
            (st.pool_li[idx].state, st.pool_li[idx].weight) = (target, 0);
          }
        },
      )
      .await?;
    debug_assert!(out.is_some());
    Ok(self.state.borrow().cluster_gen)
  }

  /// Returns the number of active entries currently retained in the per-key lock table.
  pub fn key_lock_table_len(&self) -> usize {
    self.state.borrow().key_locks.len()
  }
}
