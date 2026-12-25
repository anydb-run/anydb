//! Non-PostgreSQL engine listener and role assembly driven by [`ServerModuleSet`] and [`NodeRole`].

use core::{num::NonZeroU16, result::Result as CoreResult, time::Duration};
use std::{env, path::PathBuf, rc::Rc};

use anydb_net::{PID_NODE_MASK, Shutdown};
#[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
use anydb_tenant::TenantPlane;
use anydb_runtime::{RuntimeMetric, runtime::unique_node_id};
use anydb_spi_type::{EngineId, NodeId};
use hio::{
  Either,
  net::NetBufPoolCfg,
  rt::{CoreCtx, PlatTopo, run_each_resolved, run_each_unpinned_with},
  select,
  topo::{Placement, Topology},
};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_trait::PollMode;

#[cfg(not(feature = "role-sql"))]
use crate::role::{CompiledRoleMask, validate_node_roles};
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service::{PreloadedServices, validate_startup_for};
#[cfg(all(feature = "role-consensus", not(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))))]
use crate::server::node_witness::WitnessRelayMesh;
#[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
use crate::server::{
  admin_uds::{ensure_startup_bootstrap_wait, spawn_admin_uds_task, spawn_bootstrap_poll_watcher},
  node_kv::{KvNodeMesh, NodeKvBootOpts},
};
#[cfg(feature = "worker_workerd")]
use crate::admin::http::{DeployRx, deploy_channel};
#[cfg(feature = "worker_workerd")]
use crate::server::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP};
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  reload::{ReloadHandle, UnpinnedReexecClient, UnpinnedReexecGuard, arm_reload_watcher},
  role::{ResolvedRoles, install_raw_dev_cache, snapshot_raw_dev_cache},
  server::{
    admin_uds::BootGate,
    bootstrap::{
      ServerBootstrap, StatRx, StatTx, StopRx, StopTx, await_listener_li, finalize_core_outcome,
      spawn_signal_fanout, spawn_stop_bridge, stat_bus, stop_bus,
    },
    node,
    pinned,
    scope::ModuleScope,
    stat::spawn_stat_reporter,
  },
};

#[cfg(feature = "role-sql")]
pub(crate) use super::module::CoreModuleListener;
pub use super::module::{ModuleCoreCtx, ModuleListener, ModuleServiceMask, RealModuleListener};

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

pub(crate) type ReloadFactory = Box<dyn FnOnce() -> ReloadHandle + Send>;

struct GenericCoreArgs {
  worker_cfg: DaemonCfg, roles: ResolvedRoles, mask: ModuleServiceMask, actual_cnt: usize, node_id: u32,
  my_rx: Option<StopRx>, external_rx: MAsyncRx<mpmc::Null>, signal_tx_li: Vec<StopTx>,
  stat_tx: StatTx, stat_rx: StatRx,
  boot_tx_li: Vec<MAsyncTx<mpmc::One<bool>>>, boot_rx: Option<MAsyncRx<mpmc::One<bool>>>,
  ready_tx: Option<MAsyncTx<mpmc::One<bool>>>, ready_rx_li: Vec<MAsyncRx<mpmc::One<bool>>>,
  reexec: Option<UnpinnedReexecClient>, custom_reload: Option<ReloadFactory>, raw_dev_cache: Vec<(PathBuf, bool)>,
  #[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
  kv_mesh: KvNodeMesh,
  #[cfg(all(feature = "role-consensus", not(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))))]
  witness_relay: WitnessRelayMesh,
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  preloaded_services: PreloadedServices,
}

async fn drive_generic_core(ctx: CoreCtx, args: GenericCoreArgs) -> CoreResult<(), String> {
  let GenericCoreArgs {
    worker_cfg, roles, mask, actual_cnt, node_id, my_rx, external_rx, signal_tx_li,
    stat_tx, stat_rx, boot_tx_li, boot_rx, ready_tx, ready_rx_li, reexec, custom_reload, raw_dev_cache,
    #[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
    kv_mesh,
    #[cfg(all(feature = "role-consensus", not(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))))]
    witness_relay,
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    preloaded_services,
  } = args;
  #[cfg(not(feature = "worker_workerd"))]
  if roles.worker {
    return Err(String::from("worker role requested without a compiled worker runtime"));
  }
  #[cfg(not(feature = "role-cron"))]
  if roles.cron {
    return Err(String::from("cron role requested without role-cron compiled"));
  }
  install_raw_dev_cache(&raw_dev_cache);
  let boot = ServerBootstrap::new(&worker_cfg, Shutdown::new(), Rc::new(RuntimeMetric::new()))
    .with_worker_cnt(actual_cnt);
  let scope = Rc::new(ModuleScope::new());
  let stop = boot.stop().clone();
  let boot_gate = BootGate::new(false);
  spawn_stop_bridge(stop.clone(), my_rx, external_rx);
  #[cfg(feature = "worker_workerd")]
  let mut worker_deploy_rx: Option<DeployRx> = None;
  let mut reload_handle: Option<ReloadHandle> = if ctx.core_idx == 0 {
    spawn_signal_fanout(stop.clone(), signal_tx_li.clone());
    let handle = match custom_reload {
      Some(make) => make(),
      None => arm_reload_watcher(
        stop.clone(), signal_tx_li.clone(),
        Duration::from_millis(worker_cfg.shutdown_grace_ms),
        reexec, Some(Rc::clone(boot.stat_li())),
      ),
    };
    let admin_state = AdminState::new(boot.snapshot(node_id, 0), None, None, Some(stat_rx))
      .with_boot_ready(boot_gate.ready_flag());
    #[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
    let admin_state = if roles.consensus || roles.kv {
      admin_state.with_witness(kv_mesh.witness_ctrl_tx())
    } else {
      admin_state
    };
    #[cfg(all(feature = "role-consensus", not(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))))]
    let admin_state = if roles.consensus {
      admin_state.with_witness(witness_relay.ctrl_tx())
    } else {
      admin_state
    };
    #[cfg(feature = "worker_workerd")]
    let admin_state = if roles.worker {
      let (tx, rx) = deploy_channel();
      worker_deploy_rx = Some(rx);
      admin_state.with_deploy(tx)
    } else {
      admin_state
    };
    boot.spawn_admin(worker_cfg.admin_listen, admin_state);
    Some(handle)
  } else {
    drop(stat_rx);
    None
  };
  let drain_gate = reload_handle.as_ref().map(|rh| rh.gate().clone());
  spawn_stat_reporter(ctx.core_idx + 1, boot.metric(), boot.stat_li(), stat_tx, boot.stop());
  let result = pinned(|| async {
    #[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-consensus", feature = "role-worker", feature = "role-cron", feature = "role-compact", feature = "dns", feature = "mail_send"))]
    let mut handle_li = Vec::new();
    #[cfg(not(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-consensus", feature = "role-worker", feature = "role-cron", feature = "role-compact", feature = "dns", feature = "mail_send")))]
    let handle_li = Vec::new();

    #[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
    let node_obj = {
      let (obj, obj_handles) = node::boot_node_obj(&worker_cfg, roles, ctx.core_idx, &stop).await?;
      handle_li.extend(obj_handles);
      obj
    };

    #[cfg(feature = "role-consensus")]
    {
      #[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
      let relay = Some(kv_mesh.witness.clone());
      #[cfg(not(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send")))]
      let relay = Some(witness_relay.clone());
      if let Some(witness_handle) =
        node::boot_node_witness_with_relay(&worker_cfg, roles, node_id, ctx.core_idx, relay, &stop).await?
      {
        handle_li.push(witness_handle);
      }
    }

    #[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
    let node_kv = {
      let (kv, kv_handles) = node::boot_node_kv_with_mesh(
        &worker_cfg,
        roles,
        NodeKvBootOpts {
          node_id,
          core_idx: ctx.core_idx,
          #[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
          obj: node_obj.clone(),
          mesh: Some(kv_mesh.clone()),
        },
        &stop,
      )
      .await?;
      handle_li.extend(kv_handles);
      kv
    };

    // Wait for committed startup bootstrap before opening any business entrypoint.
    #[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
    let has_kv = node_kv.is_some();
    #[cfg(not(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send")))]
    let has_kv = false;

    let initialized = if stop.hit() {
      for tx in &boot_tx_li { let _ = tx.try_send(false); }
      false
    } else if ctx.core_idx == 0 {
      #[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
      if let Some(kv_backend) = node_kv.as_ref() {
        let plane = Rc::new(
          TenantPlane::new(kv_backend.clone())
            .map_err(|err| Error::Server(format!("tenant plane init failed: {err}")))?,
        );
        if let Some(admin_uds_path) = worker_cfg.admin_uds.clone() {
          spawn_admin_uds_task(Rc::clone(&plane), admin_uds_path, worker_cfg.node_key.clone(), boot_gate.clone(), &stop).await?;
        }
        spawn_bootstrap_poll_watcher(&plane, &boot_gate, &stop)?;
        match ensure_startup_bootstrap_wait(&plane, worker_cfg.node.consensus_peer_li.len() > 1, &stop).await {
          Ok(true) => boot_gate.mark_ready(),
          Ok(false) => {}
          Err(_) if stop.hit() => {}
          Err(err) => return Err(err),
        }
        if worker_cfg.admin_uds.is_some()
          && !boot_gate.is_ready()
          && !stop.hit()
          && let Some(rh) = reload_handle.take()
        {
          let _ = rh.mark_ready("ready");
        }
        let ok = boot_gate.wait_ready(&stop).await;
        for tx in &boot_tx_li { let _ = tx.try_send(ok); }
        ok
      } else {
        boot_gate.mark_ready();
        for tx in &boot_tx_li { let _ = tx.try_send(true); }
        true
      }
      #[cfg(not(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send")))]
      {
        boot_gate.mark_ready();
        for tx in &boot_tx_li { let _ = tx.try_send(true); }
        true
      }
    } else if let Some(rx) = boot_rx {
      let ok = matches!(select(stop.wait(), rx.recv()).await, Either::Right(Ok(true)));
      if ok { boot_gate.mark_ready(); }
      ok
    } else if !has_kv {
      boot_gate.mark_ready();
      true
    } else {
      false
    };

    if !initialized {
      return await_listener_li(&stop, handle_li).await;
    }

    #[cfg(feature = "role-compact")]
    if let Some(compact_handle) =
      node::spawn_compact_worker(&worker_cfg, roles, ctx.core_idx, node_obj.clone(), &stop)?
    {
      handle_li.push(compact_handle);
    }

    #[cfg(feature = "role-s3")]
    if roles.s3 && ctx.core_idx == 0 {
      handle_li.extend(node::spawn_s3_gateway(
        &worker_cfg,
        roles,
        ctx.core_idx,
        node_kv.as_ref(),
        node_obj.clone(),
        &stop,
      )?);
    }

    #[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
    if let Some(kv_backend) = node_kv {
      #[cfg(feature = "worker_workerd")]
      if roles.worker {
        let worker_obj = node_obj.clone().ok_or_else(|| {
          Error::Invalid(String::from("worker runtime requires a configured local or remote ObjStore"))
        })?;
        handle_li.push(spawn_generic_worker_loop(
          kv_backend.clone(), worker_obj, roles.cron && ctx.core_idx == 0, node_id, stop.clone(), worker_deploy_rx.take(),
        )?);
      } else {
        let _ = worker_deploy_rx.take();
        #[cfg(feature = "role-cron")]
        if roles.cron && ctx.core_idx == 0 {
          handle_li.push(node::spawn_generic_cron_loop(&kv_backend, node_id, &stop)?);
        }
      }
      #[cfg(not(feature = "worker_workerd"))]
      {
        #[cfg(feature = "role-cron")]
        if roles.cron && ctx.core_idx == 0 {
          handle_li.push(node::spawn_generic_cron_loop(&kv_backend, node_id, &stop)?);
        }
      }
      let module = RealModuleListener::with_mask(mask);
      #[cfg(any(feature = "dns", feature = "mail_send"))]
      let module = module.with_preloaded(preloaded_services);
      let mctx = ModuleCoreCtx {
        cfg: &worker_cfg, backend: &kv_backend, scope: &scope, node_id,
        core_id: u32::try_from(ctx.core_idx).unwrap_or(0), stop: &stop, stat_li: boot.stat_li(),
      };
      #[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
      let extra = module.spawn_li_with_obj_gated(mctx, node_obj, drain_gate.as_ref()).await?;
      #[cfg(not(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send")))]
      let extra = module.spawn_li_gated(mctx, drain_gate.as_ref()).await?;
      handle_li.extend(extra);
    }

    #[cfg(not(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send")))]
    {
      #[cfg(feature = "role-obj")]
      let _ = &node_obj;
      let _ = (&scope, roles, mask);
    }

    if let Some(tx) = ready_tx { let _ = tx.try_send(true); }
    if let Some(rh) = reload_handle.take() {
      let mut all_ready = !stop.hit();
      for rx in ready_rx_li {
        if !matches!(select(stop.wait(), rx.recv()).await, Either::Right(Ok(true))) {
          all_ready = false;
          break;
        }
      }
      if all_ready && !stop.hit() { let _ = rh.mark_ready("ready"); }
    }

    await_listener_li(&stop, handle_li).await
  })
  .await;
  if result.is_err() {
    stop.trigger();
    for tx in &signal_tx_li { let _ = tx.try_send(()); }
  }
  if ctx.core_idx == 0 { boot.drain_under_grace(Vec::new()).await; }
  finalize_core_outcome(&boot, result, &signal_tx_li).map_err(|err| err.to_string())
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
  cfg: DaemonCfg, mask: ModuleServiceMask, roles: ResolvedRoles, stop_rx: MAsyncRx<mpmc::Null>, pinned_os: bool,
) -> Result<()> {
  topology_until_with_roles_and_reload(cfg, mask, roles, stop_rx, pinned_os, None)
}

pub(crate) fn topology_until_with_roles_and_reload(
  cfg: DaemonCfg, mask: ModuleServiceMask, roles: ResolvedRoles, stop_rx: MAsyncRx<mpmc::Null>, pinned_os: bool,
  custom_reload: Option<ReloadFactory>,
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
  #[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
  let kv_mesh = KvNodeMesh::new(actual_cnt, cfg.node.shard_count.unwrap_or(actual_cnt as u32));
  #[cfg(all(feature = "role-consensus", not(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))))]
  let witness_relay = WitnessRelayMesh::new(actual_cnt);
  let _reexec_guard = UnpinnedReexecGuard::spawn()?;
  let reexec_client = _reexec_guard.client()?;

  let (stop_tx_li, stop_rx_raw) = stop_bus(actual_cnt);
  let stop_rx_li: Vec<MAsyncRx<mpmc::One<StopRx>>> = stop_rx_raw.into_iter().map(slot_one).collect();
  let stop_tx_share = stop_tx_li.clone();
  let (stat_tx, stat_rx) = stat_bus(actual_cnt);
  let sibling_cnt = actual_cnt.saturating_sub(1);
  let (mut boot_tx_li, mut boot_rx_slots, mut ready_tx_slots, mut ready_rx_li) = (
    Vec::with_capacity(sibling_cnt), Vec::with_capacity(sibling_cnt),
    Vec::with_capacity(sibling_cnt), Vec::with_capacity(sibling_cnt),
  );
  for _ in 0..sibling_cnt {
    let ((b_tx, b_rx), (r_tx, r_rx)) = (mpmc::one_async::<bool>(), mpmc::one_async::<bool>());
    boot_tx_li.push(b_tx); boot_rx_slots.push(slot_one(b_rx));
    ready_tx_slots.push(slot_one(r_tx)); ready_rx_li.push(r_rx);
  }
  let (boot_tx_share, ready_rx_share, custom_reload_share) =
    (slot_one(boot_tx_li), slot_one(ready_rx_li), slot_one(custom_reload));
  let (worker_poll_mode, worker_buf_cfg) = (worker_poll_mode_from_env(), worker_net_buf_pool_cfg());
  let io_cfg_li: Vec<_> = (0..actual_cnt)
    .map(|c| node::core_io_ctx_cfg_for_core(&cfg, c, actual_cnt, roles))
    .collect();

  let make_args = |core_idx: usize| -> GenericCoreArgs {
    let my_rx = take_slot(&stop_rx_li, core_idx);
    let (core_boot_tx_li, core_boot_rx, core_ready_tx, core_ready_rx_li, core_reexec, core_reload) =
      if core_idx == 0 {
        (
          boot_tx_share.try_recv().unwrap_or_default(), None, None,
          ready_rx_share.try_recv().unwrap_or_default(), Some(reexec_client.clone()),
          custom_reload_share.try_recv().ok().flatten(),
        )
      } else {
        (Vec::new(), take_slot(&boot_rx_slots, core_idx - 1), take_slot(&ready_tx_slots, core_idx - 1), Vec::new(), None, None)
      };
    GenericCoreArgs {
      worker_cfg: cfg.clone(), roles, mask: effective_mask, actual_cnt, node_id,
      my_rx, external_rx: stop_rx.clone(), signal_tx_li: stop_tx_share.clone(),
      stat_tx: stat_tx.clone(), stat_rx: stat_rx.clone(),
      boot_tx_li: core_boot_tx_li, boot_rx: core_boot_rx,
      ready_tx: core_ready_tx, ready_rx_li: core_ready_rx_li, reexec: core_reexec,
      custom_reload: core_reload, raw_dev_cache: raw_dev_cache.clone(),
      #[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
      kv_mesh: kv_mesh.clone(),
      #[cfg(all(feature = "role-consensus", not(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))))]
      witness_relay: witness_relay.clone(),
      #[cfg(any(feature = "dns", feature = "mail_send"))]
      preloaded_services: preloaded_services.clone(),
    }
  };

  let io_pinned = io_cfg_li.clone();
  let io_unpinned = io_cfg_li;
  let outcome_li = if pinned_os {
    run_each_resolved(
      &topo, &cpu_li,
      move |core_idx, _cpu, builder| {
        let b = builder.io_ctx_cfg(io_pinned.get(core_idx).cloned().unwrap_or_default());
        if core_idx == 0 { b.poll_mode(PollMode::Interrupt) }
        else { b.numa_local(true).net_buf_pool_cfg(worker_buf_cfg).poll_mode(worker_poll_mode) }
      },
      move |ctx| { let args = make_args(ctx.core_idx); drive_generic_core(ctx, args) },
    ).map_err(|err| Error::Server(format!("topology boot failed: {err}")))?
  } else {
    run_each_unpinned_with(
      actual_cnt,
      move |core_idx, _cpu, builder| {
        let b = builder.io_ctx_cfg(io_unpinned.get(core_idx).cloned().unwrap_or_default());
        if core_idx == 0 { b.poll_mode(PollMode::Interrupt) }
        else { b.numa_local(true).net_buf_pool_cfg(worker_buf_cfg).poll_mode(worker_poll_mode) }
      },
      move |ctx| { let args = make_args(ctx.core_idx); drive_generic_core(ctx, args) },
    ).map_err(|err| Error::Server(format!("unpinned topology boot failed: {err}")))?
  };

  for outcome in outcome_li {
    outcome.map_err(Error::Server)?;
  }
  Ok(())
}

#[cfg(not(feature = "role-sql"))]
pub(crate) fn topology_until_with_mask(cfg: DaemonCfg, mask: ModuleServiceMask, stop_rx: MAsyncRx<mpmc::Null>) -> Result<()> {
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  topology_until_with_roles(cfg, mask, roles, stop_rx, true)
}

#[cfg(feature = "worker_workerd")]
fn spawn_generic_worker_loop<
  B: anydb_spi_kv::KvStore + Clone + 'static,
  O: anydb_spi_obj::ObjStore + Clone + 'static,
>(
  backend: B,
  obj: O,
  enable_cron: bool,
  node_id: u32,
  stop: Shutdown,
  mut deploy_rx: Option<DeployRx>,
) -> Result<ListenerHandle> {
  use core::{cell::Cell, cell::RefCell as CoreRefCell, slice::from_ref};
  use std::time::{SystemTime, UNIX_EPOCH};
  use anydb_cron_sched::{KvCronStore, ShardCronSched};
  use anydb_spi_cron::{CronAction, CronErr, CronJobMeta, CronResult, CronTarget};
  use anydb_spi_obj::ObjStore;
  use anydb_spi_worker::{
    BundleLoader, FetchHost, FnPath, ScheduledEvent, SocketHost, SqlHost, SqlMeta, SqlRes, SqlRow,
    SqlStmt, SqlTx, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerErr, WorkerHost, WorkerReq,
    WorkerRes, WorkerResult,
  };
  use anydb_worker_host::{EgressPolicy, HioFetchHost, HioSocketHost, HioSocketStream, ObjHostAdapter};
  use anydb_worker_trigger::{KvTriggerOutbox, SysErrorSink, TriggerDispatcher, WorkerInvoker, outcome_pad};
  use hio::try_spawn_local_in;
  use hio_exec::sleep;
  use ihash::{HashMap, HashMapExt};
  use crate::{admin::http::DeployReply, worker::WorkerdEngine, worker_deploy::WorkerDeployService};

  struct NoSqlTx;
  fn no_sql<T>() -> WorkerResult<T> { Err(WorkerErr::Db(Box::from("sql binding requires role-sql"))) }
  impl SqlTx for NoSqlTx {
    async fn query_raw(&mut self, _: &SqlStmt) -> WorkerResult<Vec<SqlRow>> { no_sql() }
    async fn query_all(&mut self, _: &SqlStmt) -> WorkerResult<SqlRes> { no_sql() }
    async fn exec(&mut self, _: &SqlStmt) -> WorkerResult<SqlMeta> { no_sql() }
    async fn commit(self) -> WorkerResult<()> { no_sql() }
    async fn rollback(self) -> WorkerResult<()> { no_sql() }
  }
  struct NoSqlHost;
  impl SqlHost for NoSqlHost {
    type Tx = NoSqlTx;
    async fn query_raw(&self, _: &SqlStmt) -> WorkerResult<Vec<SqlRow>> { no_sql() }
    async fn query_all(&self, _: &SqlStmt) -> WorkerResult<SqlRes> { no_sql() }
    async fn exec(&self, _: &SqlStmt) -> WorkerResult<SqlMeta> { no_sql() }
    async fn batch(&self, _: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> { no_sql() }
    async fn begin_tx(&self) -> WorkerResult<Self::Tx> { no_sql() }
  }
  type ObjAdapterMap<O> = CoreRefCell<HashMap<(u64, Box<str>), ObjHostAdapter<O>>>;
  struct GenericWorkerHost<O: ObjStore + Clone + 'static> {
    obj: O, fetch: HioFetchHost, socket: HioSocketHost,
    obj_map: ObjAdapterMap<O>, active_tenant: Cell<u64>,
  }
  impl<O: ObjStore + Clone + 'static> GenericWorkerHost<O> {
    fn new(obj: O) -> WorkerResult<Self> {
      let egress = EgressPolicy::strict();
      Ok(Self {
        obj, fetch: HioFetchHost::new(egress.clone(), 4)?, socket: HioSocketHost::new(egress),
        obj_map: CoreRefCell::new(HashMap::new()), active_tenant: Cell::new(0),
      })
    }
    fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
      let tid = bundle.path.tenant_id;
      for spec in &bundle.bucket_binding_li {
        let prefix = format!("tenant/{tid}/{}", spec.prefix.trim_matches('/'));
        let adapter = ObjHostAdapter::scoped(self.obj.clone(), &prefix, spec.read_only)?;
        self.obj_map.borrow_mut().insert((tid.get(), spec.binding.clone()), adapter);
      }
      self.active_tenant.set(tid.get());
      Ok(())
    }
  }
  impl<O: ObjStore + Clone + 'static> FetchHost for GenericWorkerHost<O> {
    async fn fetch(&self, req: WorkerReq, timeout: Duration, max_res_byte: usize) -> WorkerResult<WorkerRes> {
      self.fetch.fetch(req, timeout, max_res_byte).await
    }
  }
  impl<O: ObjStore + Clone + 'static> SocketHost for GenericWorkerHost<O> {
    type Stream = HioSocketStream;
    async fn connect_tcp(&self, host: &str, port: u16, timeout: Duration) -> WorkerResult<Self::Stream> {
      self.socket.connect_tcp(host, port, timeout).await
    }
    async fn connect_tls(&self, host: &str, port: u16, timeout: Duration) -> WorkerResult<Self::Stream> {
      self.socket.connect_tls(host, port, timeout).await
    }
  }
  impl<O: ObjStore + Clone + 'static> WorkerHost for GenericWorkerHost<O> {
    type Obj<'a> = ObjHostAdapter<O>;
    type Sql<'a> = NoSqlHost;
    fn obj_binding(&self, binding: &str) -> WorkerResult<Self::Obj<'_>> {
      let key = (self.active_tenant.get(), Box::<str>::from(binding));
      self.obj_map.borrow().get(&key).cloned()
        .ok_or_else(|| WorkerErr::Obj(format!("unknown obj binding `{binding}`").into()))
    }
    fn sql_binding(&self, _: &str) -> WorkerResult<Self::Sql<'_>> { no_sql() }
  }
  struct GenericWorkerdCore<O: ObjStore + Clone + 'static> {
    engine: WorkerdEngine<GenericWorkerHost<O>>, host: Box<GenericWorkerHost<O>>,
  }
  struct GenericInvoker<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
    core: CoreRefCell<Option<GenericWorkerdCore<O>>>, loader: WorkerDeployService<B, O>,
  }
  impl<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static> GenericInvoker<B, O> {
    async fn resolve_bundle(&self, path: &FnPath) -> CoreResult<WorkerBundle, String> {
      let pinned = if path.version.is_some() { path.clone() } else {
        let m = self.loader.load_current(path.tenant_id.get(), &path.module).await?
          .ok_or_else(|| String::from("worker bundle is not deployed"))?;
        let mut next = path.clone(); next.version = Some(m.etag.into_boxed_str()); next
      };
      self.loader.load_bundle(&pinned).await.map_err(|err| err.to_string())
    }
    async fn trigger_batch(&self, path: &FnPath, event_li: &[TriggerEvent]) -> Vec<TriggerOutcome> {
      use anydb_spi_worker::WorkerEngine;
      let bundle = match self.resolve_bundle(path).await {
        Ok(b) => b,
        Err(msg) => return vec![TriggerOutcome::Retry { code: Box::from("BUNDLE_LOAD_FAILED"), msg: msg.into() }; event_li.len()],
      };
      let Some(mut core) = self.core.borrow_mut().take() else {
        return vec![TriggerOutcome::Retry { code: Box::from("ENGINE_BUSY"), msg: Box::from("worker core unavailable") }; event_li.len()];
      };
      let res = match core.host.prepare_bundle(&bundle) {
        Ok(()) => core.engine.call_trigger_batch(&bundle, event_li, core.host.as_ref()).await,
        Err(err) => Err(err),
      };
      *self.core.borrow_mut() = Some(core);
      match res {
        Ok(out_li) => outcome_pad(out_li, event_li.len()),
        Err(err) => vec![TriggerOutcome::Retry { code: Box::from("ENGINE_ERROR"), msg: err.to_string().into() }; event_li.len()],
      }
    }
    async fn scheduled(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
      use anydb_spi_worker::WorkerEngine;
      let CronAction::WorkerFn { target, payload } = &job.action else {
        return Err(CronErr::InvalidExpr(Box::from("db cron action unsupported in worker runtime")));
      };
      let (module_part, version) = match target.rsplit_once('@') {
        Some((m, v)) if !v.is_empty() => (m, Some(v)), _ => (target.as_ref(), None),
      };
      let module_name = module_part.strip_suffix("/__scheduled").unwrap_or(module_part);
      let path = FnPath::parse_single(job.tenant_id, module_name, version)
        .map_err(|err| CronErr::InvalidExpr(err.to_string().into()))?;
      let bundle = self.resolve_bundle(&path).await.map_err(|msg| CronErr::Target(msg.into()))?;
      let Some(mut core) = self.core.borrow_mut().take() else {
        return Err(CronErr::Target(Box::from("worker core unavailable")));
      };
      let event = ScheduledEvent {
        cron: job.expr.clone(), scheduled_time_ms: u64::try_from(fire_sec).unwrap_or(0).saturating_mul(1000), payload: payload.clone(),
      };
      let res = match core.host.prepare_bundle(&bundle) {
        Ok(()) => core.engine.call_scheduled(&bundle, &event, core.host.as_ref()).await,
        Err(err) => Err(err),
      };
      *self.core.borrow_mut() = Some(core);
      res.map_err(|err| CronErr::Target(err.to_string().into()))
    }
  }
  struct InvokerRef<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static>(Rc<GenericInvoker<B, O>>);
  impl<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerInvoker for InvokerRef<B, O> {
    async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
      self.0.trigger_batch(path, from_ref(event)).await.into_iter().next().unwrap_or(TriggerOutcome::Retry {
        code: Box::from("EMPTY_OUTCOME"), msg: Box::from("empty trigger outcome"),
      })
    }
    async fn invoke_trigger_batch(&self, path: &FnPath, event_li: &[TriggerEvent]) -> Vec<TriggerOutcome> {
      self.0.trigger_batch(path, event_li).await
    }
  }
  struct CronRef<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static>(Rc<GenericInvoker<B, O>>);
  impl<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static> CronTarget for CronRef<B, O> {
    async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> { self.0.scheduled(job, fire_sec).await }
  }

  let host = Box::new(GenericWorkerHost::new(obj.clone()).map_err(|err| Error::Server(err.to_string()))?);
  let engine = WorkerdEngine::new(host.as_ref(), 64 * 1024 * 1024, 8).map_err(|err| Error::Server(err.to_string()))?;
  let inv = Rc::new(GenericInvoker {
    core: CoreRefCell::new(Some(GenericWorkerdCore { engine, host })),
    loader: WorkerDeployService::new(backend.clone(), obj.clone()),
  });
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let deploy_svc = WorkerDeployService::new(backend.clone(), obj);
    let dispatcher = TriggerDispatcher::new(
      KvTriggerOutbox::new(backend.clone()), InvokerRef(Rc::clone(&inv)), SysErrorSink::new(backend.clone()),
    );
    let cron = enable_cron.then(|| {
      ShardCronSched::new(
        backend.epoch().get(), NodeId::new(u64::from(node_id.max(1))),
        KvCronStore::new(backend.clone()), CronRef(Rc::clone(&inv)), SysErrorSink::new(backend.clone()),
      )
    });
    let tick = Duration::from_millis(200);
    loop {
      if stop.hit() { break; }
      let now_sec = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX)).unwrap_or(0);
      if let Some(sched) = &cron {
        sched.set_owner_epoch(backend.epoch().get());
        if let Err(err) = sched.tick(now_sec, 16).await { log::debug!("anydbd: generic worker cron tick failed: {err}"); }
      }
      let now_ms = u64::try_from(now_sec).unwrap_or(0).saturating_mul(1000);
      if let Err(err) = dispatcher.dispatch_once(now_ms, 16).await { log::debug!("anydbd: generic worker trigger dispatch failed: {err}"); }
      match deploy_rx.as_mut() {
        Some(rx) => match select(stop.wait(), select(rx.recv(), sleep(tick))).await {
          Either::Left(()) => break,
          Either::Right(Either::Left(Ok(req))) => {
            let reply = match deploy_svc.deploy_json(&req.body, req.now_sec).await {
              Ok(m) => DeployReply::Ok(m.etag), Err(msg) => DeployReply::Err(msg),
            };
            let _ = req.reply.try_send(reply);
          }
          Either::Right(Either::Left(Err(_))) => deploy_rx = None,
          Either::Right(Either::Right(())) => {}
        },
        None => if matches!(select(stop.wait(), sleep(tick)).await, Either::Left(())) { break; },
      }
    }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn generic worker loop: {err}")))
}
