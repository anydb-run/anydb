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

mod core_loop;
#[cfg(feature = "worker_workerd")]
mod worker;

#[cfg(feature = "role-sql")]
pub(crate) use super::module::CoreModuleListener;
pub use super::module::{ModuleCoreCtx, ModuleListener, ModuleServiceMask, RealModuleListener};
#[cfg(not(feature = "role-sql"))]
use crate::role::CompiledRoleMask;
#[cfg(not(feature = "role-sql"))]
use crate::role::validate_node_roles;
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
use crate::server::node_kv::KvNodeMesh;
#[cfg(all(
  feature = "role-consensus",
  not(any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  ))
))]
use crate::server::node_witness::WitnessRelayMesh;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service::{PreloadedServices, validate_startup_for};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  reload::{DrainRx, UnpinnedReexecGuard, drain_bus},
  role::{ResolvedRoles, snapshot_raw_dev_cache},
  server::{
    bootstrap::{StopRx, stat_bus, stop_bus},
    node,
  },
};

use self::core_loop::{GenericCoreArgs, drive_generic_core};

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

/// Validates standalone generic-topology configuration when no storage backend is active.
fn validate_missing_kv_services(cfg: &DaemonCfg, mask: ModuleServiceMask) -> Result<()> {
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  {
    let dns_active = mask.dns && cfg.conf_dir.join("dns.nt").exists();
    let mail_active = mask.mail && cfg.conf_dir.join("mail.nt").exists();
    if dns_active || mail_active {
      validate_startup_for(&cfg.conf_dir, dns_active, mail_active)?;
      return Err(Error::Invalid(String::from(
        "standalone non-pg protocol listeners require a configured storage backend",
      )));
    }
  }
  #[cfg(not(any(feature = "dns", feature = "mail_send")))]
  let _ = (cfg, mask);
  Ok(())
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

fn slot_one<T: Send>(val: T) -> MAsyncRx<mpmc::One<T>> {
  let (tx, rx) = mpmc::one_async::<T>();
  let _ = tx.try_send(val);
  rx
}

fn take_slot<T: Send>(slot_li: &[MAsyncRx<mpmc::One<T>>], idx: usize) -> Option<T> {
  slot_li.get(idx).and_then(|rx| rx.try_recv().ok())
}

pub(crate) fn topology_until_with_roles(
  cfg: DaemonCfg,
  mask: ModuleServiceMask,
  roles: ResolvedRoles,
  stop_rx: MAsyncRx<mpmc::Null>,
  pinned_os: bool,
) -> Result<()> {
  let raw_dev_cache = snapshot_raw_dev_cache();
  let effective_mask = ModuleServiceMask {
    dns: mask.dns && roles.dns,
    mail: mask.mail && roles.mail,
  };
  let has_kv_backend = roles.kv || !cfg.node.kv_peer_li.is_empty();
  if !has_kv_backend {
    validate_missing_kv_services(&cfg, effective_mask)?;
  }
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  let preloaded_services =
    PreloadedServices::load(&cfg.conf_dir, effective_mask.dns, effective_mask.mail)?;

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
  let kv_mesh = KvNodeMesh::new(
    actual_cnt,
    cfg.node.shard_count.unwrap_or(actual_cnt as u32),
  );
  #[cfg(all(
    feature = "role-consensus",
    not(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    ))
  ))]
  let witness_relay = WitnessRelayMesh::new(actual_cnt);
  let _reexec_guard = UnpinnedReexecGuard::spawn()?;
  let reexec_client = _reexec_guard.client()?;

  let (stop_tx_li, stop_rx_raw) = stop_bus(actual_cnt);
  let stop_rx_li: Vec<MAsyncRx<mpmc::One<StopRx>>> =
    stop_rx_raw.into_iter().map(slot_one).collect();
  let stop_tx_share = stop_tx_li.clone();
  let (stat_tx, stat_rx) = stat_bus(actual_cnt);
  let sibling_cnt = actual_cnt.saturating_sub(1);
  let (drain_tx_li, drain_rx_raw) = drain_bus(sibling_cnt);
  let drain_rx_slots: Vec<MAsyncRx<mpmc::One<DrainRx>>> =
    drain_rx_raw.into_iter().map(slot_one).collect();
  let drain_tx_share = slot_one(drain_tx_li);
  let (mut boot_tx_li, mut boot_rx_slots, mut ready_tx_slots, mut ready_rx_li) = (
    Vec::with_capacity(sibling_cnt),
    Vec::with_capacity(sibling_cnt),
    Vec::with_capacity(sibling_cnt),
    Vec::with_capacity(sibling_cnt),
  );
  for _ in 0..sibling_cnt {
    let ((b_tx, b_rx), (r_tx, r_rx)) = (mpmc::one_async::<bool>(), mpmc::one_async::<bool>());
    boot_tx_li.push(b_tx);
    boot_rx_slots.push(slot_one(b_rx));
    ready_tx_slots.push(slot_one(r_tx));
    ready_rx_li.push(r_rx);
  }
  let (boot_tx_share, ready_rx_share) = (slot_one(boot_tx_li), slot_one(ready_rx_li));
  let (worker_poll_mode, worker_buf_cfg) = (worker_poll_mode_from_env(), worker_net_buf_pool_cfg());
  let io_cfg_li: Vec<_> = (0..actual_cnt)
    .map(|c| node::core_io_ctx_cfg_for_core(&cfg, c, actual_cnt, roles))
    .collect();

  let make_args = |core_idx: usize| -> GenericCoreArgs {
    let my_rx = take_slot(&stop_rx_li, core_idx);
    let (
      core_boot_tx_li,
      core_boot_rx,
      core_ready_tx,
      core_ready_rx_li,
      core_drain_tx_li,
      core_drain_rx,
      core_reexec,
    ) = if core_idx == 0 {
      (
        boot_tx_share.try_recv().unwrap_or_default(),
        None,
        None,
        ready_rx_share.try_recv().unwrap_or_default(),
        drain_tx_share.try_recv().unwrap_or_default(),
        None,
        Some(reexec_client.clone()),
      )
    } else {
      (
        Vec::new(),
        take_slot(&boot_rx_slots, core_idx - 1),
        take_slot(&ready_tx_slots, core_idx - 1),
        Vec::new(),
        Vec::new(),
        take_slot(&drain_rx_slots, core_idx - 1),
        None,
      )
    };
    GenericCoreArgs {
      worker_cfg: cfg.clone(),
      roles,
      mask: effective_mask,
      actual_cnt,
      node_id,
      my_rx,
      external_rx: stop_rx.clone(),
      signal_tx_li: stop_tx_share.clone(),
      stat_tx: stat_tx.clone(),
      stat_rx: stat_rx.clone(),
      boot_tx_li: core_boot_tx_li,
      boot_rx: core_boot_rx,
      ready_tx: core_ready_tx,
      ready_rx_li: core_ready_rx_li,
      drain_tx_li: core_drain_tx_li,
      drain_rx: core_drain_rx,
      reexec: core_reexec,
      raw_dev_cache: raw_dev_cache.clone(),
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
      kv_mesh: kv_mesh.clone(),
      #[cfg(all(
        feature = "role-consensus",
        not(any(
          feature = "role-kv",
          feature = "role-sql",
          feature = "role-s3",
          feature = "role-compact",
          feature = "role-cron",
          feature = "role-worker",
          feature = "dns",
          feature = "mail_send"
        ))
      ))]
      witness_relay: witness_relay.clone(),
      #[cfg(any(feature = "dns", feature = "mail_send"))]
      preloaded_services: preloaded_services.clone(),
    }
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
        let args = make_args(ctx.core_idx);
        drive_generic_core(ctx, args)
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
        let args = make_args(ctx.core_idx);
        drive_generic_core(ctx, args)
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
