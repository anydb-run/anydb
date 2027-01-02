//! Non-PostgreSQL engine listener and role assembly driven by [`ServerModuleSet`] and [`NodeRole`].

#[cfg(feature = "role-s3")]
use core::mem;
use core::num::NonZeroU16;
#[cfg(feature = "role-s3")]
use std::net::TcpListener;
use std::{
  env,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_net::PID_NODE_MASK;
use anydb_runtime_meta::unique_node_id;
use anydb_spi_type::{EngineId, NodeId};
use hio::rt::{PlatTopo, run_each_resolved, run_each_unpinned_with};
#[cfg(feature = "role-s3")]
use hio_chan::MAsyncTx;
use hio_chan::{MAsyncRx, mpmc};
use hio_exec::cold_pin;
use hio_net::NetBufPoolCfg;
use hio_trait::{Placement, PollMode, Topology};

pub(crate) mod coord;
mod core_loop;
mod kv_gate;
#[cfg(feature = "role-s3")]
pub(super) mod s3_accept;
#[cfg(feature = "worker_workerd")]
mod worker;

use self::{
  coord::CoreCoordBus,
  core_loop::{GenericCoreArgs, drive_generic_core},
  kv_gate::MeshHandle,
};
#[cfg(feature = "role-sql")]
pub(crate) use super::module::CoreModuleListener;
pub use super::module::{ModuleCoreCtx, ModuleListener, ModuleServiceMask, RealModuleListener};
#[cfg(feature = "role-s3")]
use super::node::s3_listen_addr;
#[cfg(any(feature = "role-kv", feature = "role-consensus", feature = "role-sql"))]
use super::node_topo::DEFAULT_VIRTUAL_SHARD_CNT;
#[cfg(not(feature = "role-sql"))]
use crate::role::{CompiledRoleMask, validate_node_roles};
#[cfg(feature = "mail_send")]
use crate::server::admin_uds::AdminMailInitCfg;
#[cfg(not(feature = "role-sql"))]
use crate::server::platform_pinned_os;
#[cfg(feature = "mail_send")]
use crate::service::admin_mail_init_from_preloaded;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service::{PreloadedServices, validate_startup_for_cfg};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::{RawDevCache, ResolvedRoles},
  server::node_obj::core_io_ctx_cfg_for_core_with_cache,
};

/// Validates standalone non-SQL protocol configuration when no KV backend is active.
pub(super) fn validate_missing_kv_services(cfg: &DaemonCfg, mask: ModuleServiceMask) -> Result<()> {
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  {
    let dns_active = mask.dns && cfg.has_dns_nt();
    let mail_active = mask.mail && cfg.has_mail_nt();
    if dns_active || mail_active {
      validate_startup_for_cfg(cfg, dns_active, mail_active)?;
      return Err(Error::Invalid(String::from(
        "standalone non-pg protocol listeners require a configured storage backend",
      )));
    }
  }
  #[cfg(not(any(feature = "dns", feature = "mail_send")))]
  // reason: standalone protocol validation is a no-op without dns/mail features
  let _ = (cfg, mask);
  Ok(())
}

/// Optional preloaded DNS/Mail service configs carried into each generic core.
#[derive(Clone)]
pub(super) struct ServicePreload {
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  pub(super) inner: PreloadedServices,
}

impl ServicePreload {
  pub(super) fn load(cfg: &DaemonCfg, mask: ModuleServiceMask) -> Result<Self> {
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    {
      Ok(Self {
        inner: PreloadedServices::from_cfg(cfg, mask.dns, mask.mail)?,
      })
    }
    #[cfg(not(any(feature = "dns", feature = "mail_send")))]
    {
      // reason: preloading only applies when dns or mail features are enabled
      let _ = (cfg, mask);
      Ok(Self {})
    }
  }

  #[cfg(feature = "mail_send")]
  pub(super) fn admin_mail_init_cfg<O>(&self, obj: Option<O>) -> AdminMailInitCfg<O> {
    admin_mail_init_from_preloaded(Some(&self.inner), obj)
  }
}

/// Default virtual shard count fallback when topology roles are not compiled.
#[cfg(not(any(feature = "role-kv", feature = "role-consensus", feature = "role-sql")))]
const DEFAULT_VIRTUAL_SHARD_CNT: u32 = 64;

/// Monotonic wall-clock boot incarnation for non-KV nodes.
pub(super) fn boot_incarnation_now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .ok()
    .and_then(|d| u64::try_from(d.as_millis()).ok())
    .unwrap_or(1)
    .max(1)
}

/// Per-core stride accommodating the full 16-bit [`EngineId`] space without overlap.
const ENGINE_SLOT_STRIDE: u32 = 1 << 16;

/// Cluster node identifier stamped into durable quota slices.
pub fn cluster_node_id(cfg: &DaemonCfg) -> Result<u32> {
  match cfg.engine.shared.node_id {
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

// Darwin accepts duplicate binds but sends new connections to only one queue.
// Prepare empty handoffs here. Only the coordinator may bind after bootstrap.
#[cfg(feature = "role-s3")]
struct S3Handoff {
  tx_li: Vec<MAsyncTx<mpmc::One<TcpListener>>>,
  rx: coord::SlotRx<TcpListener>,
  route: s3_accept::Route,
}

#[cfg(feature = "role-s3")]
impl S3Handoff {
  fn plan(core_cnt: usize) -> Result<Vec<coord::SlotRx<Self>>> {
    let (mut tx_li, rx_li): (Vec<_>, Vec<_>) = (0..core_cnt)
      .map(|_| mpmc::one_async::<TcpListener>())
      .unzip();
    rx_li
      .into_iter()
      .zip(s3_accept::Route::plan(core_cnt))
      .map(|(rx, route)| {
        coord::slot_one(Self {
          // Core zero owns all senders. No topology-wide socket remains at drain.
          tx_li: mem::take(&mut tx_li),
          rx,
          route,
        })
      })
      .collect()
  }

  fn publish(&self, cfg: &DaemonCfg) -> Result<()> {
    let (owner, sibling_li) = self
      .tx_li
      .split_first()
      .ok_or_else(|| Error::Server(String::from("missing S3 coordinator handoff")))?;
    let listener = TcpListener::bind(s3_listen_addr(cfg)?)?;
    let closed = || Error::Server(String::from("S3 listener handoff closed"));
    for tx in sibling_li {
      tx.try_send(listener.try_clone()?).map_err(|_| closed())?;
    }
    owner.try_send(listener).map_err(|_| closed())
  }

  fn take(self) -> Result<s3_accept::SharedListener> {
    Ok((coord::take_single(&self.rx, "S3 listener")?, self.route))
  }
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

  let worker_cnt = cfg.engine.shared.worker_core_cnt.max(1);
  let node_id = cluster_node_id(&cfg)?;
  let place = if cfg.engine.shared.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.engine.shared.pin_cpu_li.clone())
  };
  let topo = PlatTopo::probe().map_err(Error::Hio)?;
  let cpu_li = topo
    .resolve_core_li(worker_cnt, &place)
    .map_err(|err| Error::Invalid(format!("topology CPU plan rejected: {err}")))?;
  let actual_cnt = cpu_li.len();
  #[cfg(feature = "role-s3")]
  let s3_slot_li = if cfg!(target_vendor = "apple") && roles.s3 && actual_cnt > 1 {
    S3Handoff::plan(actual_cnt)?
  } else {
    Vec::new()
  };
  let mesh = MeshHandle::new(
    actual_cnt,
    cfg.node.shard_count.unwrap_or(DEFAULT_VIRTUAL_SHARD_CNT),
  );
  mesh.plan_cache_budget(&cfg, roles)?;
  let boot_inc = boot_incarnation_now_ms();
  let (svc_done_tx, svc_done_rx) = mpmc::bounded_async::<()>(actual_cnt.max(1));
  let mut backend_rel_tx_li = Vec::with_capacity(actual_cnt.saturating_sub(1));
  let mut backend_rel_rx_li: Vec<Option<MAsyncRx<mpmc::One<()>>>> = vec![None; actual_cnt];
  for slot in backend_rel_rx_li.iter_mut().skip(1) {
    let (tx, rx) = mpmc::one_async::<()>();
    backend_rel_tx_li.push(tx);
    *slot = Some(rx);
  }
  let core0_svc_done_rx = Some(svc_done_rx);
  // Core zero owns every sibling release sender, so park them in a one-shot
  // slot that is consumed once instead of cloning extra senders per core.
  let core0_backend_rel_tx_slot = coord::slot_one(backend_rel_tx_li)?;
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
    let is_core0 = core_idx == 0;
    Ok(GenericCoreArgs {
      worker_cfg: cfg.clone(),
      roles,
      mask: effective_mask,
      actual_cnt,
      node_id,
      boot_inc,
      coord,
      external_rx: stop_rx.clone(),
      raw_dev_cache: raw_dev_cache.clone(),
      mesh: mesh.clone(),
      preloaded: preloaded.clone(),
      service_done_tx: (!is_core0).then(|| svc_done_tx.clone()),
      service_done_rx: is_core0.then(|| core0_svc_done_rx.clone()).flatten(),
      backend_release_tx_li: if is_core0 {
        coord::take_single(&core0_backend_rel_tx_slot, "backend_release_tx_li")?
      } else {
        Vec::new()
      },
      backend_release_rx: backend_rel_rx_li.get(core_idx).cloned().flatten(),
      #[cfg(feature = "role-s3")]
      s3_handoff: if s3_slot_li.is_empty() {
        None
      } else {
        Some(coord::take_slot(&s3_slot_li, core_idx, "S3 handoff")?)
      },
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
        cold_pin(move || async move {
          let args = args.map_err(|err| err.to_string())?;
          drive_generic_core(ctx, args).await
        })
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
        cold_pin(move || async move {
          let args = args.map_err(|err| err.to_string())?;
          drive_generic_core(ctx, args).await
        })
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
  let pinned_os = platform_pinned_os(&cfg);
  topology_until_with_roles(cfg, mask, roles, stop_rx, pinned_os)
}
