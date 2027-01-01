//! Multi-node cluster pool expansion specs, preflight checks, and CAS commit helpers.

use core::time::Duration;
use std::{net::SocketAddr, path::PathBuf, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_pool::{
  DriveLocator, DriveSpec, ErasureSetCfg, PoolCfg, PoolLayout, SetLayout, single_drive_profile,
};
use anydb_obj_server::{ObjPeerConn, PeerObjClient, RemoteOnly};
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_type::{NodeEndpointSet, PlaneMask as SpiPlaneMask, PoolId, SetId, offset_peer_addr};
use hio::PlatDriver;
use hio_exec::spawn_blocking;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use serde::Deserialize;

use super::{
  super::rpc::{PeerObjRpcConn, PeerRpcSecurity, connect_and_describe_peer},
  control::{PoolControlPlane, validate_drive_path_li},
  topo_resolver::EC_DRIVE_RPC_TIMEOUT,
};
use crate::server::{local_stack::open_disk_obj, obj_adapter::NodeObjDrive};

/// Cluster drive descriptor supporting either a local directory or a remote peer volume.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterDriveSpec {
  /// Stable drive endpoint identifier.
  pub endpoint: String,
  /// Optional logical node identifier owning this drive.
  pub node_id: Option<String>,
  /// Local directory path when this drive resides on the coordinating node.
  pub local_path: Option<String>,
  /// Remote peer object RPC socket address when this drive resides on another node.
  pub remote_addr: Option<String>,
  /// Hex-encoded 16-byte volume UUID (32 hex chars) expected on the target drive.
  pub vol_uuid: String,
}

/// Erasure set descriptor for a cluster-wide pool expansion request.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterSetSpec {
  /// Erasure set identifier within the candidate pool.
  pub set_id: u32,
  /// Ordered drives belonging to the candidate set.
  pub drives: Vec<ClusterDriveSpec>,
}

/// Candidate pool descriptor supporting mixed local and multi-node remote drives.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterPoolSpec {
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
  pub sets: Vec<ClusterSetSpec>,
}

/// Node and transport metadata attached to [`PoolControlPlane`] for multi-node expansion.
#[derive(Clone)]
pub struct RemoteExpandCfg {
  /// Logical node identifier written into persisted `DriveLocator::node_id`.
  pub node_id: Box<str>,
  /// Advertised object RPC address of this node written for local drives.
  pub self_obj_addr: Option<SocketAddr>,
  /// Reactor core index used when dialing remote peer object servers.
  pub core_idx: usize,
  /// Optional cluster endpoint metadata for network class checks.
  pub endpoints: Option<NodeEndpointSet>,
  /// Optional resolved peer mTLS configuration.
  pub peer_mtls: Option<ResolvedPeerMtlsCfg>,
  /// Per-peer RPC connect and describe deadline.
  pub connect_timeout: Duration,
  /// Per-drive remote RPC timeout.
  pub rpc_timeout: Duration,
  /// Optional shutdown latch propagated into peer RPC connect and probe operations.
  pub shutdown: Option<Shutdown>,
}

impl RemoteExpandCfg {
  /// Returns deduplicated, non-unspecified, non-zero-port local `BULK` addresses
  /// across `self_obj_addr` and `endpoints`.
  #[must_use]
  pub fn self_obj_addrs(&self) -> Vec<SocketAddr> {
    let mut addrs = Vec::new();
    let mut push = |addr: SocketAddr| {
      if !addr.ip().is_unspecified() && addr.port() != 0 && !addrs.contains(&addr) {
        addrs.push(addr);
      }
    };
    if let Some(addr) = self.self_obj_addr {
      push(addr);
    }
    if let Some(eps) = &self.endpoints {
      for ep in eps.for_plane(SpiPlaneMask::BULK) {
        let addr = if ep.plane.intersects(SpiPlaneMask::DATA | SpiPlaneMask::CONTROL) {
          offset_peer_addr(ep.addr, 1)
        } else {
          ep.addr
        };
        push(addr);
      }
    }
    addrs
  }
}

impl Default for RemoteExpandCfg {
  fn default() -> Self {
    Self {
      node_id: Box::from(""),
      self_obj_addr: None,
      core_idx: 0,
      endpoints: None,
      peer_mtls: None,
      connect_timeout: EC_DRIVE_RPC_TIMEOUT,
      rpc_timeout: EC_DRIVE_RPC_TIMEOUT,
      shutdown: None,
    }
  }
}

enum PreparedDriveTarget {
  Local(PathBuf),
  Remote(SocketAddr),
}

struct PreparedClusterDrive {
  endpoint: Box<str>,
  uuid: [u8; 16],
  locator: DriveLocator,
  target: PreparedDriveTarget,
}

struct PreparedClusterSet {
  set_id: SetId,
  drives: Vec<PreparedClusterDrive>,
}

/// Validated multi-node expansion plan ready to open drives and CAS-commit `PTOP`.
pub struct PreparedClusterExpand {
  pool_id: PoolId,
  data_cnt: u8,
  parity_cnt: u8,
  stripe_byte: u32,
  weight: u32,
  tier: Option<Box<str>>,
  sets: Vec<PreparedClusterSet>,
  peer_conns: HashMap<SocketAddr, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>>,
  rpc_timeout: Duration,
}

/// Parses a 32-character hexadecimal volume UUID and rejects the all-zero UUID.
pub(super) fn parse_vol_uuid_hex(raw: &str) -> Result<[u8; 16], String> {
  let bytes = raw.as_bytes();
  if bytes.len() != 32 {
    return Err(format!("invalid vol_uuid length {}: `{raw}`", bytes.len()));
  }
  let mut out = [0_u8; 16];
  for (idx, pair) in bytes.as_chunks::<2>().0.iter().enumerate() {
    let hi = hex_nibble(pair[0]).ok_or_else(|| format!("invalid vol_uuid hex: `{raw}`"))?;
    let lo = hex_nibble(pair[1]).ok_or_else(|| format!("invalid vol_uuid hex: `{raw}`"))?;
    out[idx] = (hi << 4) | lo;
  }
  if out == [0; 16] {
    return Err(String::from("vol_uuid must not be all zeros"));
  }
  Ok(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
  match b {
    b'0'..=b'9' => Some(b - b'0'),
    b'a'..=b'f' => Some(b - b'a' + 10),
    b'A'..=b'F' => Some(b - b'A' + 10),
    _ => None,
  }
}

pub(super) fn cluster_pool_layout(spec: &ClusterPoolSpec) -> PoolLayout {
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

fn wrap_remote_obj_drive(
  cli: Rc<PeerObjClient<PlatDriver, RemoteOnly, PeerObjRpcConn>>,
) -> NodeObjDrive {
  #[cfg(feature = "quic-mtls")]
  {
    NodeObjDrive::RemotePeer(cli)
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    NodeObjDrive::Remote(cli)
  }
}

impl PoolControlPlane {
  /// Validates a multi-node expansion request before opening any local drive or committing `PTOP`.
  ///
  /// Checks drive count matching, duplicate endpoint or `vol_uuid` conflicts against both the
  /// request and live cluster, local directory containment, remote peer reachability, and that
  /// each remote peer reports the declared `vol_uuid`.
  pub async fn preflight_cluster_pool(
    &self,
    spec: &ClusterPoolSpec,
  ) -> Result<PreparedClusterExpand, String> {
    let layout = cluster_pool_layout(spec);
    self
      .cluster
      .preflight_expand_layout(&layout)
      .map_err(|err| err.to_string())?;

    let remote_cfg = self.remote_cfg.clone().unwrap_or_default();
    let self_addrs = remote_cfg.self_obj_addrs();
    let mut seen_uuid: HashSet<[u8; 16]> = HashSet::new();
    let mut local_raw_paths = Vec::new();
    let mut remote_want_by_addr: HashMap<SocketAddr, Vec<(String, [u8; 16])>> = HashMap::new();

    for set in &spec.sets {
      for drv in &set.drives {
        let uuid = parse_vol_uuid_hex(&drv.vol_uuid)?;
        if !seen_uuid.insert(uuid) {
          return Err(format!("duplicate vol_uuid in request: `{}`", drv.vol_uuid));
        }
        if self.cluster.has_vol_uuid(uuid) {
          return Err(format!(
            "vol_uuid already registered in cluster: `{}`",
            drv.vol_uuid
          ));
        }
        let remote_addr = drv
          .remote_addr
          .as_deref()
          .filter(|s| !s.is_empty())
          .map(|raw| {
            raw
              .parse::<SocketAddr>()
              .map_err(|err| format!("invalid remote_addr `{raw}` for `{}`: {err}", drv.endpoint))
          })
          .transpose()?;
        let is_self_remote = remote_addr.is_some_and(|addr| self_addrs.contains(&addr));
        if let Some(path) = drv.local_path.as_deref().filter(|s| !s.is_empty())
          && (remote_addr.is_none() || is_self_remote)
        {
          local_raw_paths.push(path.to_owned());
        } else if let Some(addr) = remote_addr {
          if is_self_remote {
            return Err(format!(
              "drive `{}` points to self remote_addr `{addr}` without local_path",
              drv.endpoint
            ));
          }
          remote_want_by_addr
            .entry(addr)
            .or_default()
            .push((drv.endpoint.clone(), uuid));
        } else {
          return Err(format!(
            "drive `{}` must specify local_path or remote_addr",
            drv.endpoint
          ));
        }
      }
    }

    let local_canonical_li = if local_raw_paths.is_empty() {
      Vec::new()
    } else {
      let root_li = self.allowed_root_li.clone();
      spawn_blocking(move || validate_drive_path_li(&local_raw_paths, &root_li))
        .await
        .map_err(|err| format!("drive path check task failed: {err}"))??
    };

    let mut peer_conns = HashMap::with_capacity(remote_want_by_addr.len());
    let stop = remote_cfg.shutdown.clone().unwrap_or_default();
    let sec = PeerRpcSecurity {
      endpoints: remote_cfg.endpoints.as_ref(),
      peer_mtls: remote_cfg.peer_mtls.as_ref(),
    };
    for (addr, want_li) in remote_want_by_addr {
      let deadline = Instant::now() + remote_cfg.connect_timeout;
      let (conn, desc) = connect_and_describe_peer(addr, remote_cfg.core_idx, sec, &stop, deadline)
        .await
        .map_err(|err| format!("remote peer `{addr}` unavailable: {err}"))?;
      for (endpoint, uuid) in want_li {
        if !desc.drive_li.iter().any(|info| info.vol_uuid == uuid) {
          return Err(format!(
            "remote peer `{addr}` does not report vol_uuid for drive `{endpoint}`"
          ));
        }
      }
      peer_conns.insert(addr, conn);
    }

    let mut local_iter = local_canonical_li.into_iter();
    let mut sets = Vec::with_capacity(spec.sets.len());
    for set in &spec.sets {
      let mut drives = Vec::with_capacity(set.drives.len());
      for drv in &set.drives {
        let uuid = parse_vol_uuid_hex(&drv.vol_uuid)?;
        let remote_addr = drv
          .remote_addr
          .as_deref()
          .filter(|s| !s.is_empty())
          .map(|raw| {
            raw
              .parse::<SocketAddr>()
              .map_err(|err| format!("invalid remote_addr `{raw}`: {err}"))
          })
          .transpose()?;
        let is_self_remote = remote_addr.is_some_and(|addr| self_addrs.contains(&addr));
        let has_local_path = drv.local_path.as_deref().is_some_and(|s| !s.is_empty());

        if has_local_path && (remote_addr.is_none() || is_self_remote) {
          let node_id: Box<str> = drv
            .node_id
            .as_deref()
            .map(Box::from)
            .unwrap_or_else(|| remote_cfg.node_id.clone());
          let canonical = local_iter
            .next()
            .ok_or_else(|| String::from("local drive path count mismatch"))?;
          let loc_remote = remote_addr
            .or(remote_cfg.self_obj_addr)
            .map_or_else(|| Box::from(""), |a| Box::from(a.to_string()));
          drives.push(PreparedClusterDrive {
            endpoint: Box::from(drv.endpoint.as_str()),
            uuid,
            locator: DriveLocator {
              vol_uuid: uuid,
              node_id,
              local_path: Box::from(canonical.to_string_lossy().into_owned()),
              remote_addr: loc_remote,
            },
            target: PreparedDriveTarget::Local(canonical),
          });
        } else if let Some(addr) = remote_addr {
          // Never default a remote drive's owner node_id to the coordinator's node_id.
          let node_id: Box<str> = drv
            .node_id
            .as_deref()
            .map_or_else(|| Box::from(""), Box::from);
          drives.push(PreparedClusterDrive {
            endpoint: Box::from(drv.endpoint.as_str()),
            uuid,
            locator: DriveLocator {
              vol_uuid: uuid,
              node_id,
              local_path: Box::from(""),
              remote_addr: Box::from(addr.to_string()),
            },
            target: PreparedDriveTarget::Remote(addr),
          });
        } else {
          return Err(format!("missing drive target for `{}`", drv.endpoint));
        }
      }
      sets.push(PreparedClusterSet {
        set_id: SetId(set.set_id),
        drives,
      });
    }

    Ok(PreparedClusterExpand {
      pool_id: PoolId(spec.pool_id),
      data_cnt: spec.data_cnt,
      parity_cnt: spec.parity_cnt,
      stripe_byte: spec.stripe_byte,
      weight: spec.weight,
      tier: spec.tier.as_deref().map(Box::from),
      sets,
      peer_conns,
      rpc_timeout: remote_cfg.rpc_timeout,
    })
  }

  /// Preflights a multi-node expansion request, opens local/remote drive handles, and CAS-commits `PTOP`.
  pub async fn expand_cluster_pool(&self, spec: ClusterPoolSpec) -> Result<u64, String> {
    let prepared = self.preflight_cluster_pool(&spec).await?;
    let mut profile = single_drive_profile(u32::from(prepared.data_cnt.max(1)) * 4096);
    profile.data_cnt = prepared.data_cnt;
    profile.parity_cnt = prepared.parity_cnt;
    profile.stripe_byte = prepared.stripe_byte;

    let mut set_li = Vec::with_capacity(prepared.sets.len());
    let mut locators = Vec::new();
    for set in prepared.sets {
      let mut drive_li = Vec::with_capacity(set.drives.len());
      for drv in set.drives {
        let store = match drv.target {
          PreparedDriveTarget::Local(path) => {
            let disk = open_disk_obj(path).await.map_err(|err| err.to_string())?;
            if disk.vol_uuid() != drv.uuid {
              return Err(format!(
                "local drive `{}` vol_uuid mismatch after open",
                drv.endpoint
              ));
            }
            NodeObjDrive::Local(disk)
          }
          PreparedDriveTarget::Remote(addr) => {
            let conn = prepared
              .peer_conns
              .get(&addr)
              .cloned()
              .ok_or_else(|| format!("missing preflighted connection for peer `{addr}`"))?;
            let cli = Rc::new(PeerObjClient::remote_conn_reconnect(
              conn,
              drv.uuid,
              prepared.rpc_timeout,
            ));
            wrap_remote_obj_drive(cli)
          }
        };
        locators.push((drv.endpoint.clone(), drv.locator));
        drive_li.push(DriveSpec::new(drv.endpoint, store));
      }
      set_li.push(ErasureSetCfg {
        set_id: set.set_id,
        drive_li,
      });
    }
    let mut cfg = PoolCfg::new(prepared.pool_id, profile, prepared.weight, set_li);
    if let Some(tier) = &prepared.tier {
      cfg = cfg.with_tier(tier.as_ref());
    }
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
}
