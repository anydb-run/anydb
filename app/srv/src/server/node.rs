//! Unified per-core storage, consensus, routing, S3, and compaction assembly (`P02` + `P03`).

#[cfg(any(feature = "quic-mtls", feature = "role-obj"))]
use core::cmp::Reverse;
#[cfg(any(
  feature = "quic-mtls",
  feature = "role-obj",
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
use core::time::Duration;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
#[cfg(any(feature = "role-compact", feature = "role-s3"))]
use std::process;
#[cfg(feature = "role-s3")]
use std::rc::Rc;

#[cfg(feature = "role-s3")]
use anydb_base::OrgId;
#[cfg(feature = "role-compact")]
use anydb_kv_compact_worker::{GcLoopCfg, LoopCfg, WorkerLoopEvent, run_worker_and_gc_loop};
#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "role-cron"))]
use anydb_net::Shutdown;
#[cfg(feature = "role-compact")]
use anydb_runtime_meta::compact_staging_dir;
#[cfg(any(feature = "quic-mtls", feature = "role-obj"))]
use anydb_runtime_meta::infer_net_class;
#[cfg(feature = "role-s3")]
use anydb_s3_gateway::{S3Gateway, S3GatewayCfg};
#[cfg(feature = "role-cron")]
use anydb_spi_kv::KvStore;
#[cfg(any(feature = "quic-mtls", feature = "role-obj"))]
use anydb_spi_type::offset_peer_addr;
#[cfg(feature = "role-s3")]
use anydb_tenant::TenantPlane;
#[cfg(feature = "role-s3")]
use anydb_usage::TenantQuotaPolicy;
#[cfg(any(feature = "role-compact", feature = "role-s3"))]
use hio_exec::cold_pin;
#[cfg(any(feature = "role-compact", feature = "role-s3"))]
use hio_exec::try_spawn_local_in;
#[cfg(any(
  all(feature = "role-obj", not(feature = "quic-mtls")),
  all(feature = "role-consensus", not(feature = "quic-mtls")),
  all(feature = "role-obj", feature = "role-consensus"),
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use hio_quic_plain::{DEFAULT_MAX_UDP, DcidRoute, PlainCfg};
#[cfg(any(
  feature = "quic-mtls",
  feature = "role-obj",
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
use {
  anydb_spi_type::{NetClass, NodeEndpointSet},
  hio_rpc::NetClass as RpcNetClass,
};

#[cfg(any(feature = "role-compact", feature = "role-cron", feature = "role-s3"))]
use super::bootstrap::ListenerHandle;
#[cfg(feature = "role-s3")]
use super::generic::s3_accept::SharedListener;
#[cfg(feature = "role-s3")]
use super::kv_adapter::NodeKvBackend;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub use super::node_kv::boot_node_kv_with_mesh;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub use super::node_obj::boot_node_obj;
pub use super::node_obj::core_io_ctx_cfg_for_core;
#[cfg(feature = "role-consensus")]
pub use super::node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity};
#[cfg(any(feature = "role-s3", feature = "role-compact"))]
use super::obj_adapter::NodeObjStore;
#[cfg(any(
  feature = "quic-mtls",
  feature = "role-obj",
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
/// Default idle timeout for long-lived inter-node RPC links.
pub const PEER_LINK_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
#[cfg(feature = "role-s3")]
use super::s3_usage::{S3FoldCfg, server_s3_hooks_with_collector_and_plane};
#[cfg(any(feature = "role-compact", feature = "role-s3"))]
use super::sched::BACKGROUND_GROUP;
#[cfg(feature = "role-cron")]
use crate::config::CronModuleCfg;
#[cfg(any(
  feature = "quic-mtls",
  feature = "role-obj",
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
use crate::config::resolve_endpoint_net_class;
#[cfg(all(
  not(any(feature = "role-s3", feature = "role-compact")),
  feature = "role-cron"
))]
use crate::error::Result;
#[cfg(feature = "role-compact")]
use crate::role::{
  DEFAULT_COMPACT_BOTTOMMOST_LEVEL, DEFAULT_COMPACT_GC_GRACE_MS, DEFAULT_COMPACT_HEARTBEAT_MS,
  DEFAULT_COMPACT_LEASE_TIMEOUT_MS, DEFAULT_COMPACT_MAX_JOB_CNT,
};
#[cfg(any(feature = "role-s3", feature = "role-compact"))]
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::{ResolvedRoles, validate_dir_services},
};

#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send",
  feature = "role-consensus"
))]
pub(super) fn now_ms() -> u64 {
  anydb_base::now_ms()
}

/// Returns an unspecified ephemeral bind address matching `target`'s IP family.
#[must_use]
pub fn ephemeral_bind_for(target: SocketAddr) -> SocketAddr {
  match target {
    SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
    SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
  }
}

#[cfg(feature = "role-consensus")]
pub(super) use anydb_spi_type::offset_peer_addr as service_peer_addr;

/// Resolves the network class of `addr` from explicit `endpoints` metadata (checking exact
/// matches first and `base + port_offset` second), falling back to IP block inference.
#[cfg(any(
  feature = "quic-mtls",
  feature = "role-obj",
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
#[must_use]
pub(super) fn resolve_net_class(
  addr: SocketAddr,
  endpoints: Option<&NodeEndpointSet>,
  port_offset: u16,
) -> NetClass {
  resolve_endpoint_net_class(addr, endpoints, port_offset)
}

/// Resolves network classes for a listener list, applying 1:1 NAT/EIP/proxy positional
/// fallback when neither address matches any entry exactly or by `port_offset`.
#[cfg(any(feature = "quic-mtls", feature = "role-obj"))]
#[must_use]
pub(super) fn resolve_listen_net_classes(
  listen_addrs: &[SocketAddr],
  endpoints: Option<&NodeEndpointSet>,
  port_offset: u16,
) -> Vec<NetClass> {
  let matches_addr = |ep_addr: SocketAddr, target: SocketAddr| {
    ep_addr == target || (port_offset > 0 && offset_peer_addr(ep_addr, port_offset) == target)
  };
  let eps = endpoints.map(NodeEndpointSet::as_slice);
  // Sort fallback endpoints by logical NIC/class order rather than `NodeEndpointSet`'s
  // `addr`-sorted order so ephemeral proxy port ordering cannot invert Private/Public.
  let ordered = eps
    .filter(|list| list.len() == listen_addrs.len())
    .map(|list| {
      let mut copy = list.to_vec();
      copy.sort_unstable_by_key(|ep| (ep.nic_group, ep.net_class, Reverse(ep.weight), ep.addr));
      copy
    });
  listen_addrs
    .iter()
    .enumerate()
    .map(|(idx, &addr)| {
      if let Some(list) = eps {
        if let Some(ep) = list.iter().find(|ep| ep.addr == addr) {
          return ep.net_class;
        }
        if port_offset > 0
          && let Some(ep) = list
            .iter()
            .find(|ep| offset_peer_addr(ep.addr, port_offset) == addr)
        {
          return ep.net_class;
        }
        if let Some(ref sorted) = ordered {
          let ep = sorted[idx];
          if !listen_addrs
            .iter()
            .any(|&listen| matches_addr(ep.addr, listen))
          {
            return ep.net_class;
          }
        }
      }
      infer_net_class(addr.ip())
    })
    .collect()
}

/// Maps an endpoint network class to the RPC client path class.
#[cfg(any(
  feature = "quic-mtls",
  feature = "role-obj",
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
#[must_use]
pub(super) fn spi_to_rpc_net_class(nc: NetClass) -> RpcNetClass {
  match nc {
    NetClass::Private => RpcNetClass::Private,
    NetClass::Public => RpcNetClass::Public,
  }
}

/// Maps an RPC client path class back to the SPI endpoint network class.
#[cfg(feature = "quic-mtls")]
#[must_use]
pub(super) fn rpc_to_spi_net_class(nc: RpcNetClass) -> NetClass {
  match nc {
    RpcNetClass::Private => NetClass::Private,
    RpcNetClass::Public => NetClass::Public,
  }
}

/// Builds a per-core plaintext QUIC endpoint configuration capped at
/// [`DEFAULT_MAX_UDP`] (1200 B) so cross-node UDP/GSO packets stay below
/// overlay (e.g. 1352 B) and IPv6 minimum (1280 B) path MTUs.
#[cfg(any(
  all(feature = "role-obj", not(feature = "quic-mtls")),
  all(feature = "role-consensus", not(feature = "quic-mtls")),
  all(feature = "role-obj", feature = "role-consensus"),
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(super) fn plain_cfg(core_idx: usize) -> PlainCfg {
  PlainCfg::new(DcidRoute {
    gen_id: 0,
    core_id: u8::try_from(core_idx).unwrap_or(0),
  })
  .with_max_udp(DEFAULT_MAX_UDP)
  .with_idle_timeout(PEER_LINK_IDLE_TIMEOUT)
}

/// Spawns shared multi-scope compaction worker and safe-GC loop when `roles.compact` is enabled (`P02` + `IF132` + `SY1_42`).
#[cfg(feature = "role-compact")]
pub fn spawn_compact_worker(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  obj: Option<NodeObjStore>,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>> {
  if !roles.compact || core_idx != 0 {
    return Ok(None);
  }
  validate_dir_services(cfg)?;
  let obj_store = obj.ok_or_else(|| {
    Error::Invalid(String::from(
      "role-compact requires local role-obj or remote obj_peer_li",
    ))
  })?;
  let node_tag = cfg.engine.shared.node_id.unwrap_or_else(process::id);
  let compact_opt = cfg.dir_services.compact.as_ref();
  let (poll_ms, heartbeat_ms, lease_timeout_ms, gc_grace_ms, max_job_cnt, bottommost_level) =
    match compact_opt {
      Some(compact) => (
        compact.poll_ms,
        compact.heartbeat_ms,
        compact.lease_timeout_ms,
        compact.gc_grace_ms,
        compact.max_job_cnt,
        compact.bottommost_level,
      ),
      None => (
        cfg.node.compact_poll_ms,
        DEFAULT_COMPACT_HEARTBEAT_MS,
        DEFAULT_COMPACT_LEASE_TIMEOUT_MS,
        DEFAULT_COMPACT_GC_GRACE_MS,
        DEFAULT_COMPACT_MAX_JOB_CNT,
        DEFAULT_COMPACT_BOTTOMMOST_LEVEL,
      ),
    };
  let staging_dir = compact_staging_dir(
    compact_opt.and_then(|compact| compact.work_dir.as_deref()),
    cfg.engine.shared.data_dir.as_deref(),
  );
  if staging_dir.is_none() {
    log::warn!(
      "anydbd: compaction has neither compact.nt work_dir nor node.nt data_dir; large SST parts cannot spill"
    );
  }
  let loop_cfg = LoopCfg {
    worker_id: Box::from(format!("compact-node-{node_tag}-core-{core_idx}")),
    poll_ms,
    heartbeat_ms,
    lease_timeout_ms,
    shutdown_grace_ms: cfg.shutdown_grace_ms.max(500),
    max_job_cnt,
    bottommost_level,
    staging_dir,
  };
  let gc_cfg = GcLoopCfg {
    grace_ms: gc_grace_ms,
    sweep_interval_ms: 0,
    max_entries: 65_536,
    scope_quota: 4_096,
  };
  log::info!(
    "anydbd: compact worker configured worker_id={} poll_ms={} heartbeat_ms={} lease_timeout_ms={} gc_grace_ms={} max_job_cnt={} bottommost_level={}",
    loop_cfg.worker_id,
    loop_cfg.poll_ms,
    loop_cfg.heartbeat_ms,
    loop_cfg.lease_timeout_ms,
    gc_cfg.grace_ms,
    loop_cfg.max_job_cnt,
    loop_cfg.bottommost_level,
  );
  let task_stop = stop.clone();
  // Isolate the core-0 compaction and GC worker future on the heap off-stack.
  let handle = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      run_worker_and_gc_loop(
        obj_store,
        &loop_cfg,
        gc_cfg,
        task_stop.wait(),
        |event| match event {
          WorkerLoopEvent::JobFailed { scope, job_id, err } => {
            log::warn!("anydbd: compaction job failed scope={scope} job_id={job_id}: {err}");
          }
          WorkerLoopEvent::DiscoveryFailed { err } => {
            log::warn!("anydbd: compaction scope discovery failed: {err}");
          }
          WorkerLoopEvent::ClaimFailed { scope, err } => {
            log::warn!("anydbd: compaction claim/reclaim failed scope={scope}: {err}");
          }
          WorkerLoopEvent::GcScopeFailed { scope, err } => {
            log::warn!("anydbd: compaction safe-gc failed scope={scope}: {err}");
          }
          WorkerLoopEvent::GcBatchFailed { err } => {
            log::warn!("anydbd: compaction safe-gc batch discovery failed: {err}");
          }
        },
      )
      .await
      .map_err(|err| Error::Server(format!("compact worker loop failed: {err}")))
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn compact worker: {err}")))?;
  Ok(Some(handle))
}

#[cfg(feature = "role-s3")]
pub(super) fn s3_listen_addr(cfg: &DaemonCfg) -> Result<SocketAddr> {
  validate_dir_services(cfg)?;
  cfg
    .dir_services
    .s3
    .as_ref()
    .and_then(|s3| s3.listen)
    .or(cfg.node.s3_listen)
    .ok_or_else(|| Error::Invalid(String::from("role-s3 requires s3_listen address")))
}

/// Backends passed to the S3 gateway spawner.
#[cfg(feature = "role-s3")]
pub(super) struct S3GatewayBackends<'a> {
  pub(super) kv: Option<&'a NodeKvBackend>,
  pub(super) obj: Option<NodeObjStore>,
  pub(super) listener: Option<SharedListener>,
}

/// Spawns an S3 gateway with a dedicated listener when the role is enabled.
#[cfg(feature = "role-s3")]
pub fn spawn_s3_gateway(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  kv: Option<&NodeKvBackend>,
  obj: Option<NodeObjStore>,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  spawn_s3_gateway_on(
    cfg,
    roles,
    core_idx,
    S3GatewayBackends {
      kv,
      obj,
      listener: None,
    },
    stop,
  )
}

#[cfg(feature = "role-s3")]
pub(super) fn spawn_s3_gateway_on(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  backends: S3GatewayBackends<'_>,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  let S3GatewayBackends { kv, obj, listener } = backends;
  if !roles.s3 {
    return Ok(Vec::new());
  }
  let listen_addr = s3_listen_addr(cfg)?;
  let kv_backend = kv.cloned().ok_or_else(|| {
    Error::Invalid(String::from(
      "role-s3 gateway requires local role-kv or remote kv_peer_li",
    ))
  })?;
  let obj_store = obj.ok_or_else(|| {
    Error::Invalid(String::from(
      "role-s3 gateway requires local role-obj or remote obj_peer_li",
    ))
  })?;
  let default_cfg = S3GatewayCfg::default();
  let core_id = u16::try_from(core_idx)
    .map_err(|_| Error::Invalid(format!("core_idx {core_idx} exceeds u16::MAX")))?;
  let mut gw_cfg = S3GatewayCfg {
    core_id,
    drain_timeout: Duration::from_millis(cfg.shutdown_grace_ms.max(500)),
    cleanup_sweep_interval: if core_idx == 0 {
      default_cfg.cleanup_sweep_interval
    } else {
      None
    },
    ..default_cfg
  };
  if let Some(ref s3_mod) = cfg.dir_services.s3
    && let Some(domain) = s3_mod.virtual_host_domain_li.first()
  {
    gw_cfg.base_domain = Some(domain.clone());
  }
  let drain_grace_ms = cfg.shutdown_grace_ms.max(500);
  let node_id = u64::from(cfg.engine.shared.node_id.unwrap_or_else(process::id).max(1));
  let boot_epoch = now_ms().max(1);
  let collector_stop = Shutdown::new();
  let fold_cfg = if core_idx == 0 {
    let policy_li: Vec<TenantQuotaPolicy> = if roles.sql {
      Vec::new()
    } else {
      cfg
        .tenant_quota_li()?
        .into_iter()
        .map(|quota| TenantQuotaPolicy {
          tenant_id: OrgId::new(quota.tenant_id),
          hard_byte_limit: quota.hard_byte_limit,
        })
        .collect()
    };
    Some(S3FoldCfg {
      interval: Duration::from_millis(cfg.engine.shared.usage_flush_interval_ms.max(1_000)),
      fold_sealed_hours: !roles.sql,
      policy_li,
    })
  } else {
    None
  };
  let tenant_plane = if fold_cfg.as_ref().is_some_and(|fold| fold.fold_sealed_hours) {
    match TenantPlane::new(kv_backend.clone()) {
      Ok(plane) => Some(Rc::new(plane)),
      Err(err) => {
        log::warn!("s3 usage collector failed to init TenantPlane: {err}");
        None
      }
    }
  } else {
    None
  };
  let (hooks, collector_handle) = server_s3_hooks_with_collector_and_plane(
    kv_backend.clone(),
    node_id,
    boot_epoch,
    collector_stop.clone(),
    fold_cfg,
    tenant_plane,
  );
  let usage_acc = Rc::clone(&hooks.usage);
  let (listener, route) = listener.unzip();
  let bound = S3Gateway::new_with_hooks(kv_backend, obj_store, gw_cfg, hooks)
    .and_then(|gateway| match listener {
      Some(sock) => gateway.on_listener(sock, stop.clone()),
      None => gateway.bind(listen_addr, stop.clone()),
    })
    .map_err(|err| {
      collector_stop.trigger();
      Error::Server(format!("failed to bind S3 gateway on {listen_addr}: {err}"))
    })?;
  let spawn_collector_stop = collector_stop.clone();
  let handle = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let serve_res = match route {
        Some(mut route) => {
          bound
            .serve_with_accept(async move |listener, draining| {
              route.accept(listener, draining).await
            })
            .await
        }
        None => bound.serve().await,
      };
      usage_acc.flush();
      collector_stop.trigger();
      if let Some(collector) = collector_handle {
        let _ = hio_exec::timeout(Duration::from_millis(drain_grace_ms), collector).await;
      }
      serve_res.map_err(|err| Error::Server(format!("S3 gateway failed: {err}")))
    }),
  )
  .map_err(|err| {
    spawn_collector_stop.trigger();
    Error::Server(format!("failed to spawn S3 gateway: {err}"))
  })?;
  Ok(vec![handle])
}

/// Spawns standalone cron scheduling loop routed through [`super::cron_router::spawn_cron_loop`].
#[cfg(feature = "role-cron")]
pub(super) fn spawn_generic_cron_loop<B: KvStore + Clone + 'static>(
  backend: &B,
  node_id: u32,
  cron: Option<&CronModuleCfg>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  super::cron_router::spawn_cron_loop(backend, node_id, cron, stop)
}
