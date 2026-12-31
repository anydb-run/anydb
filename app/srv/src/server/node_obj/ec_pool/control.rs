//! Admin control plane for persistent object-pool expansion, drain, and drive online state.
//!
//! The node's authoritative `PoolCluster` lives on core 0 and is shared with sibling cores through
//! the object RPC client, so every committed topology change is visible node-wide without a
//! per-core reload broadcast.

use std::{
  fs,
  path::{Component, Path, PathBuf},
};

use anydb_obj_pool::{
  DriveLocator, DriveOnlineChange, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolLayout,
  PoolResult, SetLayout, single_drive_profile,
};
use anydb_spi_type::{PoolId, SetId};
use hio_exec::spawn_blocking;
use serde::Deserialize;

use super::{
  super::rebalance::{EcRebalanceSnapshot, rebalance_snapshot, wake_rebalance},
  cluster_expand::RemoteExpandCfg,
};
use crate::{
  config::DaemonCfg,
  error::Result as SrvResult,
  server::{
    local_stack::open_disk_obj,
    obj_adapter::{NodeObjDrive, NodePoolMetaStore},
  },
};

/// Local drive descriptor accepted by the object-pool expansion control plane.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalDriveSpec {
  /// Stable drive endpoint string.
  pub endpoint: String,
  /// Local directory path backing the drive.
  pub path: String,
}

/// Erasure set descriptor accepted by the object-pool expansion control plane.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalSetSpec {
  /// Erasure set identifier within the candidate pool.
  pub set_id: u32,
  /// Ordered drives belonging to the candidate set.
  pub drives: Vec<LocalDriveSpec>,
}

/// Candidate pool descriptor accepted by the object-pool expansion control plane.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalPoolSpec {
  /// Pool identifier for the new pool.
  pub pool_id: u32,
  /// Data shard count.
  pub data_cnt: u8,
  /// Parity shard count.
  pub parity_cnt: u8,
  /// Stripe size in bytes.
  pub stripe_byte: u32,
  /// Write weight for the new pool.
  pub weight: u32,
  /// Optional tier label override.
  pub tier: Option<String>,
  /// Erasure sets belonging to the new pool.
  pub sets: Vec<LocalSetSpec>,
}

/// Control-plane adapter bound to the local persistent pool cluster.
#[derive(Clone)]
pub struct PoolControlPlane {
  pub(super) cluster: PoolCluster<NodeObjDrive, NodePoolMetaStore>,
  /// Configured storage roots whose existing directories may back an expanded pool.
  pub(super) allowed_root_li: Vec<PathBuf>,
  /// Optional node identity and peer RPC configuration for multi-node expansion.
  pub(super) remote_cfg: Option<RemoteExpandCfg>,
}

impl PoolControlPlane {
  /// Binds one control-plane adapter to the authoritative local pool cluster.
  #[must_use]
  pub fn new(
    cluster: PoolCluster<NodeObjDrive, NodePoolMetaStore>,
    allowed_root_li: Vec<PathBuf>,
  ) -> Self {
    Self {
      cluster,
      allowed_root_li,
      remote_cfg: None,
    }
  }

  /// Attaches node identity and peer transport settings for multi-node cluster expansion.
  #[must_use]
  pub fn with_remote_cfg(mut self, remote_cfg: RemoteExpandCfg) -> Self {
    self.remote_cfg = Some(remote_cfg);
    self
  }

  /// Runs offline two-phase metadata replica replacement before daemon startup.
  ///
  /// # Errors
  ///
  /// Returns validation, quorum, I/O, or layout-switch errors without switching surviving
  /// layout state before the replacement drive is synced and flushed.
  pub fn replace_meta_replica_offline(
    cfg: &DaemonCfg,
    old_uuid: [u8; 16],
    new_drive: &Path,
  ) -> SrvResult<String> {
    super::replace_replica::replace_meta_replica_offline(cfg, old_uuid, new_drive)
  }

  /// Builds a candidate pool configuration and durable locators from local drive paths.
  async fn build_local_pool_cfg(
    &self,
    spec: &LocalPoolSpec,
    path_li: &[PathBuf],
  ) -> Result<(PoolCfg<NodeObjDrive>, Vec<(Box<str>, DriveLocator)>), String> {
    let PoolLayout {
      pool_id,
      profile,
      weight,
      set_li: set_layout_li,
    } = local_pool_layout(spec);
    let node_id: Box<str> = self
      .remote_cfg
      .as_ref()
      .map_or_else(|| Box::from(""), |cfg| cfg.node_id.clone());
    let remote_addr: Box<str> = self
      .remote_cfg
      .as_ref()
      .and_then(|cfg| cfg.self_obj_addr)
      .map_or_else(|| Box::from(""), |addr| Box::from(addr.to_string()));
    let mut path_cursor = path_li.iter();
    let mut set_li = Vec::with_capacity(spec.sets.len());
    let mut locators = Vec::with_capacity(path_li.len());
    for (set, set_layout) in spec.sets.iter().zip(set_layout_li) {
      let mut drive_li = Vec::with_capacity(set.drives.len());
      for endpoint in set_layout.endpoint_li {
        let path = path_cursor
          .next()
          .ok_or_else(|| String::from("drive path count mismatch"))?;
        let disk = open_disk_obj(path.clone())
          .await
          .map_err(|err| err.to_string())?;
        locators.push((
          endpoint.clone(),
          DriveLocator {
            vol_uuid: disk.vol_uuid(),
            node_id: node_id.clone(),
            local_path: Box::from(path.to_string_lossy().into_owned()),
            remote_addr: remote_addr.clone(),
          },
        ));
        drive_li.push(DriveSpec::new(endpoint, NodeObjDrive::Local(disk)));
      }
      set_li.push(ErasureSetCfg {
        set_id: SetId(set.set_id),
        drive_li,
      });
    }
    let mut cfg = PoolCfg::new(pool_id, profile, weight, set_li);
    if let Some(tier) = &spec.tier {
      cfg = cfg.with_tier(tier.as_str());
    }
    Ok((cfg, locators))
  }

  /// Validates a candidate local pool without opening drives or creating directories.
  ///
  /// Every drive path must already exist inside one of the node's configured storage roots.
  /// Returns the canonical drive paths in request order so expansion opens exactly the
  /// validated directories rather than re-resolving the request paths.
  pub async fn preflight_local_pool(&self, spec: &LocalPoolSpec) -> Result<Vec<PathBuf>, String> {
    let root_li = self.allowed_root_li.clone();
    let path_li: Vec<String> = spec
      .sets
      .iter()
      .flat_map(|set| set.drives.iter().map(|drive| drive.path.clone()))
      .collect();
    let normalized_li = spawn_blocking(move || validate_drive_path_li(&path_li, &root_li))
      .await
      .map_err(|err| format!("drive path check task failed: {err}"))??;
    let layout = local_pool_layout(spec);
    self
      .cluster
      .preflight_expand_layout(&layout)
      .map_err(|err| err.to_string())?;
    Ok(normalized_li)
  }

  /// Opens candidate drives and persistently appends the pool through topology CAS.
  pub async fn expand_local_pool(&self, spec: LocalPoolSpec) -> Result<u64, String> {
    let path_li = self.preflight_local_pool(&spec).await?;
    let (cfg, locators) = self.build_local_pool_cfg(&spec, &path_li).await?;
    let ticket = self
      .cluster
      .preflight_expand(cfg)
      .map_err(|err| err.to_string())?;
    self
      .cluster
      .commit_expand_persisted_with_locators(ticket, &locators)
      .await
      .map_err(|err| err.to_string())
  }

  /// Persists an `Active -> Draining` pool lifecycle transition and wakes the rebalance loop.
  pub async fn drain_pool(&self, pool_id: PoolId) -> PoolResult<u64> {
    let generation = self.cluster.drain_pool_persisted(pool_id).await?;
    wake_rebalance(&self.cluster);
    Ok(generation)
  }

  /// Returns the latest background cross-pool rebalance snapshot for this cluster.
  #[must_use]
  pub fn rebalance_status(&self) -> EcRebalanceSnapshot {
    rebalance_snapshot(&self.cluster)
  }

  /// Persists a pool write weight update.
  pub async fn set_pool_weight(&self, pool_id: PoolId, weight: u32) -> PoolResult<u64> {
    self
      .cluster
      .set_pool_weight_persisted(pool_id, weight)
      .await
  }

  /// Persists the online state of every matching drive endpoint across local pools.
  ///
  /// Returns `Ok(None)` when no pool owns `endpoint`.
  pub async fn set_drive_online(
    &self,
    endpoint: &str,
    online: bool,
  ) -> PoolResult<Option<DriveOnlineChange>> {
    self
      .cluster
      .set_drive_online_persisted(endpoint, online)
      .await
  }
}

/// Builds the store-less candidate layout from the expansion request body.
fn local_pool_layout(spec: &LocalPoolSpec) -> PoolLayout {
  let mut profile = single_drive_profile(u32::from(spec.data_cnt.max(1)) * 4096);
  profile.data_cnt = spec.data_cnt;
  profile.parity_cnt = spec.parity_cnt;
  profile.stripe_byte = spec.stripe_byte;
  PoolLayout {
    pool_id: PoolId(spec.pool_id),
    profile,
    weight: spec.weight,
    set_li: spec
      .sets
      .iter()
      .map(|set| SetLayout {
        set_id: SetId(set.set_id),
        endpoint_li: set
          .drives
          .iter()
          .map(|drive| Box::from(drive.endpoint.as_str()))
          .collect(),
      })
      .collect(),
  }
}

/// Validates candidate drive paths against configured storage roots without filesystem writes.
pub(super) fn validate_drive_path_li(
  path_li: &[String],
  root_li: &[PathBuf],
) -> Result<Vec<PathBuf>, String> {
  let mut root_canonical_li = Vec::with_capacity(root_li.len());
  let mut root_err_li = Vec::new();
  for root in root_li {
    match fs::canonicalize(root) {
      Ok(canonical) if canonical.is_dir() => root_canonical_li.push(canonical),
      Ok(canonical) => root_err_li.push(format!(
        "storage root `{}` is not a directory",
        canonical.display()
      )),
      Err(err) => root_err_li.push(format!(
        "storage root `{}` is unavailable: {err}",
        root.display()
      )),
    }
  }
  if root_canonical_li.is_empty() {
    let detail = if root_err_li.is_empty() {
      String::from("no storage roots configured")
    } else {
      root_err_li.join("; ")
    };
    return Err(format!("no configured storage root is available: {detail}"));
  }
  let mut seen_li: Vec<PathBuf> = Vec::with_capacity(path_li.len());
  for raw in path_li {
    let path = PathBuf::from(raw);
    if raw.is_empty() || !path.is_absolute() {
      return Err(format!("drive path must be absolute: `{raw}`"));
    }
    if path
      .components()
      .any(|component| matches!(component, Component::ParentDir | Component::CurDir))
    {
      return Err(format!("drive path must be normalized: `{raw}`"));
    }
    let canonical = fs::canonicalize(&path)
      .map_err(|err| format!("drive path is unavailable: `{raw}`: {err}"))?;
    if !fs::metadata(&canonical).is_ok_and(|meta| meta.is_dir()) {
      return Err(format!("drive path is not a directory: `{raw}`"));
    }
    if root_canonical_li.contains(&canonical) {
      return Err(format!(
        "drive path must be a subdirectory of storage root: `{raw}`"
      ));
    }
    if !root_canonical_li
      .iter()
      .any(|root| canonical.starts_with(root))
    {
      return Err(format!(
        "drive path outside configured storage roots: `{raw}`"
      ));
    }
    if seen_li.contains(&canonical) {
      return Err(format!("duplicate drive path: `{raw}`"));
    }
    seen_li.push(canonical);
  }
  Ok(seen_li)
}
