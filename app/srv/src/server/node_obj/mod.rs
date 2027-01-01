//! Per-core local `DiskObjStore`, Option A multi-drive mounting, persisted `PoolCluster`, and `ObjRpcServer` (`P02` + `IF131` + `IF184` + `IF187`).

#[cfg(feature = "role-obj")]
use std::rc::Rc;

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use {
  super::{bootstrap::ListenerHandle, obj_adapter::NodeObjStore},
  crate::error::{Error, Result},
  anydb_net::Shutdown,
  hio_exec::cold_pin,
};

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use crate::{
  config::DaemonCfg,
  role::{RawDevCache, ResolvedRoles},
};

#[cfg(feature = "role-obj")]
mod boot;
#[cfg(feature = "role-obj")]
mod ec_pool;
#[cfg(feature = "role-obj")]
mod heal;
#[cfg(feature = "role-obj")]
mod init_intent;
mod io_cfg;
#[cfg(feature = "role-obj")]
mod raw_dev;
#[cfg(feature = "role-obj")]
mod rebalance;
#[cfg(feature = "role-obj")]
mod vol_owner;
#[cfg(feature = "role-obj")]
pub use ec_pool::{
  ClusterDriveSpec, ClusterPoolSpec, ClusterSetSpec, EcGcObs, EcGcSchedStats, EcPoolLayout,
  GcClusterCoord, LocalDriveSpec, LocalPoolSpec, LocalSetSpec, ObjGcLoopCfg, PoolControlPlane,
  PoolDriveResolver, PreparedClusterExpand, RemoteExpandCfg, decode_ec_pool_layout,
  make_disconnected_peer_conn_from_endpoints, sort_peer_addr_li, spawn_ec_gc_loop_with_cfg,
  spawn_ec_gc_loop_with_coord,
};
#[cfg(feature = "role-obj")]
pub(crate) use heal::io_budget::{enter_foreground_io, read_io_cost, write_io_cost};
#[cfg(feature = "role-obj")]
pub use heal::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg};
pub use io_cfg::{core_io_ctx_cfg_for_core, core_io_ctx_cfg_for_core_with_cache};
#[cfg(feature = "role-obj")]
pub use rebalance::{
  EcRebalanceObs, EcRebalanceSnapshot, ObjRebalanceLoopCfg, REBALANCE_LEASE_KEY,
  spawn_ec_rebalance_loop_with_cfg, spawn_ec_rebalance_loop_with_coord,
};
#[cfg(all(
  any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ),
  any(
    feature = "role-consensus",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  )
))]
mod hot_refresh;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
mod rpc;

#[cfg(all(
  any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ),
  any(
    feature = "role-consensus",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  )
))]
pub use hot_refresh::{
  ObjPeerHotRefresher, spawn_obj_topo_coord_refresh_loop, spawn_obj_topo_refresh_loop,
};
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub use rpc::PeerObjRpcConn;
#[cfg(feature = "role-obj")]
pub use rpc::local_ec_pool_mp_cfg;

#[cfg(feature = "role-obj")]
const POOL_LAYOUT_KEY: &str = "sys/node/pool_layout";

/// Deterministic stages of first-time EC pool initialization exposed to test hooks (`FD1_10`).
#[cfg(feature = "role-obj")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EcInitStage {
  /// Durable and verified `sys/node/pool_layout` before any topology write.
  AfterPecl,
  /// `PoolCluster` topology opened or created.
  AfterTopo,
  /// First missing `sys/node/vol_owner` stamp persisted.
  AfterFirstVolOwner,
}

/// Deterministic barrier callback invoked at each EC pool init stage (`FD1_10`).
#[cfg(feature = "role-obj")]
pub type EcInitHook = Rc<dyn Fn(EcInitStage)>;

#[cfg(any(
  feature = "role-obj",
  all(
    any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ),
    any(
      feature = "role-consensus",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    )
  )
))]
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

#[cfg(any(
  feature = "role-obj",
  all(
    any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ),
    any(
      feature = "role-consensus",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    )
  )
))]
pub(super) fn connect_local_service_addr(base: SocketAddr, port_offset: u16) -> SocketAddr {
  let target = anydb_spi_type::offset_peer_addr(base, port_offset);
  if !target.ip().is_unspecified() {
    return target;
  }
  let loopback = if target.is_ipv4() {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
  } else {
    IpAddr::V6(Ipv6Addr::LOCALHOST)
  };
  SocketAddr::new(loopback, target.port())
}

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
fn requires_obj_backend(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  roles.kv || roles.s3 || roles.compact || (roles.mail && cfg.has_mail_nt())
}

/// Opens per-core local `DiskObjStore` / `PoolCluster` using explicit [`RawDevCache`]
/// (`P02` + `IF126` + `IF131` + `IF184` + `IF187`).
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub async fn boot_node_obj_with_cache(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  stop: &Shutdown,
  raw_cache: Option<&RawDevCache>,
) -> Result<(Option<NodeObjStore>, Vec<ListenerHandle>)> {
  #[cfg(feature = "role-obj")]
  {
    boot_node_obj_inner(cfg, roles, core_idx, stop, raw_cache, None).await
  }
  #[cfg(not(feature = "role-obj"))]
  {
    boot_node_obj_inner(cfg, roles, core_idx, stop, raw_cache).await
  }
}

/// Boots per-core object storage with a deterministic EC initialization barrier hook (`FD1_10`).
#[cfg(feature = "role-obj")]
pub async fn boot_node_obj_with_init_hook(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  stop: &Shutdown,
  hook: Option<EcInitHook>,
) -> Result<(Option<NodeObjStore>, Vec<ListenerHandle>)> {
  boot_node_obj_inner(cfg, roles, core_idx, stop, None, hook).await
}

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
async fn boot_node_obj_inner(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  stop: &Shutdown,
  raw_cache: Option<&RawDevCache>,
  #[cfg(feature = "role-obj")] hook: Option<EcInitHook>,
) -> Result<(Option<NodeObjStore>, Vec<ListenerHandle>)> {
  if let Some(init) = &cfg.node.raw_init {
    init.validate_boot(cfg, roles)?;
  }
  if roles.obj {
    #[cfg(feature = "role-obj")]
    {
      return boot::boot_local_obj_role(cfg, roles, core_idx, stop, raw_cache, hook).await;
    }
    #[cfg(not(feature = "role-obj"))]
    {
      let _ = (cfg, core_idx, stop);
      return Err(Error::Invalid(String::from(
        "role-obj enabled without role-obj compiled",
      )));
    }
  }

  let mut handles = Vec::new();
  if !cfg.node.obj_peer_li.is_empty() {
    let (store, peer_conn) = cold_pin(|| {
      rpc::connect_remote_obj_pool(
        &cfg.node.obj_peer_li,
        core_idx,
        rpc::peer_security(cfg),
        stop,
      )
    })
    .await?;
    let _ = &peer_conn;
    #[cfg(any(
      feature = "role-consensus",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    ))]
    hot_refresh::maybe_spawn_obj_hot_refresh(
      cfg,
      roles,
      core_idx,
      vec![(cfg.node.obj_peer_li.clone(), peer_conn)],
      stop,
      &mut handles,
    )?;
    return Ok((Some(store), handles));
  }

  if requires_obj_backend(cfg, roles) {
    return Err(Error::Invalid(String::from(
      "role requires local role-obj or remote obj_peer_li endpoints",
    )));
  }

  let _ = (cfg, core_idx, stop, raw_cache);
  Ok((None, handles))
}

/// Opens per-core local `DiskObjStore` / `PoolCluster` (or connects remote `PeerObjClient`) (`P02` + `IF126` + `IF131` + `IF184` + `IF187`).
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub async fn boot_node_obj(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  stop: &Shutdown,
) -> Result<(Option<NodeObjStore>, Vec<ListenerHandle>)> {
  boot_node_obj_with_cache(cfg, roles, core_idx, stop, None).await
}
