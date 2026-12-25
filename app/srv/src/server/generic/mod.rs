//! Non-PostgreSQL engine listener and role assembly driven by [`ServerModuleSet`] and [`NodeRole`].

use core::num::NonZeroU16;
use std::env;

use anydb_net::PID_NODE_MASK;
use anydb_runtime::runtime::unique_node_id;
use anydb_spi_type::{EngineId, NodeId};
use hio::{
  net::NetBufPoolCfg,
  rt::{PlatTopo, run_each_resolved, run_each_unpinned_with},
  topo::{Placement, Topology},
};
use hio_chan::{MAsyncRx, mpmc};
use hio_trait::PollMode;

pub(crate) mod coord;
mod core_loop;
mod kv_gate;
#[cfg(feature = "worker_workerd")]
mod worker;

use self::{
  coord::CoreCoordBus,
  core_loop::{GenericCoreArgs, drive_generic_core},
  kv_gate::{MeshHandle, ServicePreload, validate_missing_kv_services},
};
#[cfg(feature = "role-sql")]
pub(crate) use super::module::CoreModuleListener;
pub use super::module::{ModuleCoreCtx, ModuleListener, ModuleServiceMask, RealModuleListener};
#[cfg(not(feature = "role-sql"))]
use crate::role::CompiledRoleMask;
#[cfg(not(feature = "role-sql"))]
use crate::role::validate_node_roles;
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::{RawDevCache, ResolvedRoles},
  server::node_obj::core_io_ctx_cfg_for_core_with_cache,
};

/// Per-core stride accommodating the full 16-bit [`EngineId`] space without overlap.
const ENGINE_SLOT_STRIDE: u32 = 1 << 16;

/// Cluster node identifier stamped into durable quota slices.
pub fn cluster_node_id(cfg: &DaemonCfg) -> Result<u32> {
  match cfg.engine.node_id {
    Some(node_id) if node_id & PID_NODE_MASK != 0 => Ok(node_id),
    Some(node_id) => Err(Error::Invalid(format!(
      "node-id {node_id} must leave a non-zero {PID_NODE_MASK} pid projection"
    ))),
    None => Ok(unique_node_id()?),
  }
}

/// Encodes one worker core and engine into a process-unique lease slot.
pub fn lease_core_id(core_id: u32, engine: EngineId) -> Result<u32> {
  core_id
    .checked_mul(ENGINE_SLOT_STRIDE)
    .and_then(|base| base.checked_add(u32::from(engine.get())))
    .ok_or_else(|| {
      Error::Invalid(String::from(
        "worker core id overflows the connection lease slot space",
      ))
    })
}

/// Derives a unique non-zero [`NodeId`] for `(cluster_node_id, core_id)`.
#[must_use]
pub const fn worker_node_id(cluster_node_id: u32, core_id: u32) -> Option<NodeId> {
  let packed = ((cluster_node_id as u64) << 32) | (core_id as u64);
  match packed.checked_add(1) {
    Some(raw) => Some(NodeId::new(raw)),
    None => None,
  }
}

/// Managed receive buffer count per worker core.
const WORKER_NET_BUF_CAP: NonZeroU16 = match NonZeroU16::new(256) {
  Some(cap) => cap,
  None => NonZeroU16::MIN,
};

/// Resolves the optional worker busy-poll window from `ANYDB_BUSY_POLL_US`.
fn worker_poll_mode_from_env() -> PollMode {
  env::var("ANYDB_BUSY_POLL_US")
    .ok()
    .and_then(|raw| raw.trim().parse::<u32>().ok())
    .filter(|&us| us > 0)
    .map_or(PollMode::Interrupt, |us| PollMode::BusyPoll { us })
}

/// Builds the enlarged per-core receive buffer pool for worker cores.
#[inline]
const fn worker_net_buf_pool_cfg() -> NetBufPoolCfg {
  NetBufPoolCfg::new().with_driver_buf_cap(WORKER_NET_BUF_CAP)
}

pub(crate) fn topology_until_with_roles(
  cfg: DaemonCfg,
  mask: ModuleServiceMask,
  roles: ResolvedRoles,
  stop_rx: MAsyncRx<mpmc::Null>,
  pinned_os: bool,
) -> Result<()> {
  let raw_dev_cache = RawDevCache::preload(&cfg.node.nvme_li);
  let effective_mask = ModuleServiceMask {
    dns: mask.dns && roles.dns,
    mail: mask.mail && roles.mail,
  };
  let has_kv_backend = roles.kv || !cfg.node.kv_peer_li.is_empty();
  if !has_kv_backend {
    validate_missing_kv_services(&cfg, effective_mask)?;
  }
  let preloaded = ServicePreload::load(&cfg, effective_mask)?;

  let worker_cnt = cfg.engine.worker_core_cnt.max(1);
  let node_id = cluster_node_id(&cfg)?;
  let place = if cfg.engine.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.engine.pin_cpu_li.clone())
  };
  let topo = PlatTopo::probe().map_err(Error::Hio)?;
  let cpu_li = topo
    .resolve_core_li(worker_cnt, &place)
    .map_err(|err| Error::Invalid(format!("topology CPU plan rejected: {err}")))?;
  let actual_cnt = cpu_li.len();
  let mesh = MeshHandle::new(
    actual_cnt,
    cfg.node.shard_count.unwrap_or(actual_cnt as u32),
  );
  // Declare `_reexec_guard` before `coord_bus` so `coord_bus` drops its
  // `reexec_client` sender before `UnpinnedReexecGuard::drop` joins `anydb-reexec`.
  let _reexec_guard;
  let coord_bus;
  {
    let (bus, guard) = CoreCoordBus::new(actual_cnt, actual_cnt, actual_cnt)?;
    _reexec_guard = guard;
    coord_bus = bus;
  }
  let (worker_poll_mode, worker_buf_cfg) = (worker_poll_mode_from_env(), worker_net_buf_pool_cfg());
  let io_cfg_li: Vec<_> = (0..actual_cnt)
    .map(|c| core_io_ctx_cfg_for_core_with_cache(&cfg, c, actual_cnt, roles, Some(&raw_dev_cache)))
    .collect();

  let make_args = |core_idx: usize| -> Result<GenericCoreArgs> {
    let coord = coord_bus.take_route(core_idx, Some(core_idx))?;
    Ok(GenericCoreArgs {
      worker_cfg: cfg.clone(),
      roles,
      mask: effective_mask,
      actual_cnt,
      node_id,
      coord,
      external_rx: stop_rx.clone(),
      raw_dev_cache: raw_dev_cache.clone(),
      mesh: mesh.clone(),
      preloaded: preloaded.clone(),
    })
  };

  let io_pinned = io_cfg_li.clone();
  let io_unpinned = io_cfg_li;
  let outcome_li = if pinned_os {
    run_each_resolved(
      &topo,
      &cpu_li,
      move |core_idx, _cpu, builder| {
        let b = builder.io_ctx_cfg(io_pinned.get(core_idx).cloned().unwrap_or_default());
        if core_idx == 0 {
          b.poll_mode(PollMode::Interrupt)
        } else {
          b.numa_local(true)
            .net_buf_pool_cfg(worker_buf_cfg)
            .poll_mode(worker_poll_mode)
        }
      },
      move |ctx| {
        let core_idx = ctx.core_idx;
        let args = make_args(core_idx);
        async move {
          let args = args.map_err(|err| err.to_string())?;
          drive_generic_core(ctx, args).await
        }
      },
    )
    .map_err(|err| Error::Server(format!("topology boot failed: {err}")))?
  } else {
    run_each_unpinned_with(
      actual_cnt,
      move |core_idx, _cpu, builder| {
        let b = builder.io_ctx_cfg(io_unpinned.get(core_idx).cloned().unwrap_or_default());
        if core_idx == 0 {
          b.poll_mode(PollMode::Interrupt)
        } else {
          b.numa_local(true)
            .net_buf_pool_cfg(worker_buf_cfg)
            .poll_mode(worker_poll_mode)
        }
      },
      move |ctx| {
        let core_idx = ctx.core_idx;
        let args = make_args(core_idx);
        async move {
          let args = args.map_err(|err| err.to_string())?;
          drive_generic_core(ctx, args).await
        }
      },
    )
    .map_err(|err| Error::Server(format!("unpinned topology boot failed: {err}")))?
  };

  for outcome in outcome_li {
    outcome.map_err(Error::Server)?;
  }
  Ok(())
}

#[cfg(not(feature = "role-sql"))]
pub(crate) fn topology_until_with_mask(
  cfg: DaemonCfg,
  mask: ModuleServiceMask,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  topology_until_with_roles(cfg, mask, roles, stop_rx, true)
}
