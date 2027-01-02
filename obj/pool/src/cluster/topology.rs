//! Cross-check persisted erasure sets and ordered drive endpoints against local topology.

use anydb_spi_obj::{CodecKind, ListCursor, ListPageReq, ObjErr, ObjStore, PutCond};
use anydb_spi_type::SetId;
use hio_ctrl::cas_backoff_wait;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::ClusterState;
use crate::{
  catalog::{
    PersistedPoolMeta, PersistedSetMeta, PersistedTopo, cluster_id_key, decode_cluster_id,
    encode_cluster_id, gen_nonzero_cluster_uuid, topo_gen_key, topo_head_key,
  },
  error::{PoolErr, PoolResult},
  types::{ErasureSetCfg, POOL_ALG_EC_SIMD, PoolCfg},
};

const TOPO_GEN_PREFIX: &str = "sys/pool/topo/g/";
/// Hard bound on list probes used to locate the newest persisted topology generation.
const MAX_TOPO_GEN_LOOKUP_PROBES: u32 = 128;

fn topo_mismatch(msg: String) -> PoolErr {
  PoolErr::Obj(ObjErr::InvalidArg(msg.into()))
}

pub(super) fn snapshot_topology_from<B, M>(
  st: &ClusterState<B, M>,
  cluster_gen: u64,
) -> PersistedTopo {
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
          online_li: s.drive_li.iter().map(|d| d.online).collect(),
          locators: s
            .drive_li
            .iter()
            .map(|d| {
              st.locator_map
                .get(d.endpoint.as_ref())
                .cloned()
                .unwrap_or_default()
            })
            .collect(),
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

/// Reports whether any persisted topology generation `>= generation` exists.
///
/// Generation keys are fixed-width zero-padded hex, so their lexicographic order matches
/// numeric order and a single one-item page answers the predicate in bounded time.
async fn has_topo_gen_at_or_after<M: ObjStore>(meta: &M, generation: u64) -> PoolResult<bool> {
  let Some(prev) = generation.checked_sub(1) else {
    return Ok(true);
  };
  let start = ListCursor::new(topo_gen_key(prev)?.as_str());
  let page = meta
    .list_page(&ListPageReq {
      prefix: TOPO_GEN_PREFIX.into(),
      start_after: Some(start),
      limit: 1,
    })
    .await?;
  Ok(!page.item_li.is_empty())
}

/// Locates the newest persisted generation using at most [`MAX_TOPO_GEN_LOOKUP_PROBES`]
/// bounded one-item list probes.
///
/// Exponential probing from the known head generation keeps the common case (head is
/// already newest) at a single probe, while lag recovery and missing-head recovery stay
/// logarithmic in the generation count instead of scanning the whole history.
async fn latest_topo_gen<M: ObjStore>(meta: &M, known: u64) -> PoolResult<u64> {
  let mut probes = 0_u32;
  let mut low = known;
  let mut step = 1_u64;
  let mut high = None;
  while probes < MAX_TOPO_GEN_LOOKUP_PROBES {
    probes += 1;
    let Some(cand) = known.checked_add(step) else {
      high = Some(u64::MAX);
      break;
    };
    if cand <= low {
      break;
    }
    if has_topo_gen_at_or_after(meta, cand).await? {
      low = cand;
      if cand == u64::MAX {
        return Ok(cand);
      }
      step = step.saturating_mul(2);
    } else {
      high = Some(cand - 1);
      break;
    }
  }
  if let Some(mut hi) = high {
    while low < hi && probes < MAX_TOPO_GEN_LOOKUP_PROBES {
      probes += 1;
      let mid = low + (hi - low).div_ceil(2);
      if has_topo_gen_at_or_after(meta, mid).await? {
        low = mid;
      } else {
        hi = mid - 1;
      }
    }
  }
  Ok(low)
}

pub(crate) async fn load_persisted_topo<M: ObjStore>(
  meta: &M,
) -> PoolResult<Option<PersistedTopo>> {
  let head_key = topo_head_key()?;
  let head = match meta.get(&head_key).await {
    Ok(obj) => Some(PersistedTopo::decode(&obj.data)?),
    Err(ObjErr::NotFound) => None,
    Err(err) => return Err(err.into()),
  };
  let head_gen = head.as_ref().map_or(0, |t| t.cluster_gen);
  let latest_gen = latest_topo_gen(meta, head_gen).await?;
  if latest_gen <= head_gen {
    return Ok(head);
  }
  // Only the newest generation body is ever fetched.
  match meta.get(&topo_gen_key(latest_gen)?).await {
    Ok(obj) => Ok(Some(PersistedTopo::decode(&obj.data)?)),
    Err(ObjErr::NotFound) => Ok(head),
    Err(err) => Err(err.into()),
  }
}

pub(super) async fn persist_topo_cas<M: ObjStore>(
  meta: &M,
  topo: &PersistedTopo,
) -> PoolResult<()> {
  let encoded = topo.encode()?;
  let gkey = topo_gen_key(topo.cluster_gen)?;
  let raw_absent = PutCond::if_absent().with_codec(CodecKind::Raw);
  match meta.put(&gkey, &encoded, raw_absent.clone()).await {
    Ok(_) => {}
    Err(ObjErr::AlreadyExists) => return Err(PoolErr::StaleTicket),
    Err(err) => return Err(err.into()),
  }
  let head_key = topo_head_key()?;
  for attempt in 0..64_u32 {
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
      Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {
        cas_backoff_wait(attempt, None)
          .await
          .map_err(|_| PoolErr::Obj(ObjErr::Backend("cas backoff interrupted".into())))?;
        continue;
      }
      Err(err) => return Err(err.into()),
    }
  }
  Err(PoolErr::Obj(ObjErr::Backend("topo head cas limit".into())))
}

pub(crate) async fn ensure_persisted_cluster_uuid<M: ObjStore>(meta: &M) -> PoolResult<[u8; 16]> {
  let key = cluster_id_key()?;
  match meta.get(&key).await {
    Ok(obj) => return decode_cluster_id(&obj.data),
    Err(ObjErr::NotFound) => {}
    Err(err) => return Err(err.into()),
  }
  let candidate = gen_nonzero_cluster_uuid()?;
  let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
  match meta.put(&key, &encode_cluster_id(candidate)?, cond).await {
    Ok(_) => Ok(candidate),
    Err(ObjErr::AlreadyExists) => {
      let obj = meta.get(&key).await?;
      decode_cluster_id(&obj.data)
    }
    Err(err) => Err(err.into()),
  }
}

pub(super) fn validate_persisted_pool_topology<B>(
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

pub(super) fn validate_persisted_expand<B>(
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
