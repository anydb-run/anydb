//! Non-PostgreSQL engine listener and role assembly driven by [`ServerModuleSet`] and [`NodeRole`].

use core::{num::NonZeroU16, result::Result as CoreResult, time::Duration};
use std::{env, path::PathBuf, rc::Rc};

use anydb_net::{PID_NODE_MASK, Shutdown};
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
use crate::server::{
  admin_uds::{ensure_startup_bootstrap_wait, spawn_admin_uds_task, spawn_bootstrap_poll_watcher},
  node_kv::{KvNodeMesh, NodeKvBootOpts},
};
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

struct GenericCoreArgs {
  worker_cfg: DaemonCfg,
  roles: ResolvedRoles,
  mask: ModuleServiceMask,
  actual_cnt: usize,
  node_id: u32,
  my_rx: Option<StopRx>,
  external_rx: MAsyncRx<mpmc::Null>,
  signal_tx_li: Vec<StopTx>,
  stat_tx: StatTx,
  stat_rx: StatRx,
  boot_tx_li: Vec<MAsyncTx<mpmc::One<bool>>>,
  boot_rx: Option<MAsyncRx<mpmc::One<bool>>>,
  ready_tx: Option<MAsyncTx<mpmc::One<bool>>>,
  ready_rx_li: Vec<MAsyncRx<mpmc::One<bool>>>,
  reexec: Option<UnpinnedReexecClient>,
  raw_dev_cache: Vec<(PathBuf, bool)>,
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
  kv_mesh: KvNodeMesh,
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  preloaded_services: PreloadedServices,
}

async fn drive_generic_core(ctx: CoreCtx, args: GenericCoreArgs) -> CoreResult<(), String> {
  let GenericCoreArgs {
    worker_cfg,
    roles,
    mask,
    actual_cnt,
    node_id,
    my_rx,
    external_rx,
    signal_tx_li,
    stat_tx,
    stat_rx,
    boot_tx_li,
    boot_rx,
    ready_tx,
    ready_rx_li,
    reexec,
    raw_dev_cache,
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
    kv_mesh,
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    preloaded_services,
  } = args;
  install_raw_dev_cache(&raw_dev_cache);
  let boot = ServerBootstrap::new(&worker_cfg, Shutdown::new(), Rc::new(RuntimeMetric::new()))
    .with_worker_cnt(actual_cnt);
  let scope = Rc::new(ModuleScope::new());
  let stop = boot.stop().clone();
  let boot_gate = BootGate::new(false);
  spawn_stop_bridge(stop.clone(), my_rx, external_rx);
  let reload_handle: Option<ReloadHandle> = if ctx.core_idx == 0 {
    spawn_signal_fanout(stop.clone(), signal_tx_li.clone());
    let handle = arm_reload_watcher(
      stop.clone(), signal_tx_li.clone(),
      Duration::from_millis(worker_cfg.shutdown_grace_ms),
      reexec, Some(Rc::clone(boot.stat_li())),
    );
    let admin_state = AdminState::new(boot.snapshot(node_id, 0), None, None, Some(stat_rx))
      .with_boot_ready(boot_gate.ready_flag());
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
    let admin_state = if roles.consensus || roles.kv {
      admin_state.with_witness(kv_mesh.witness_ctrl_tx())
    } else {
      admin_state
    };
    boot.spawn_admin(worker_cfg.admin_listen, admin_state);
    Some(handle)
  } else {
    drop(stat_rx);
    None
  };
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
      let relay = Some(kv_mesh.witness.clone());
      #[cfg(not(any(
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-compact",
        feature = "role-cron",
        feature = "role-worker",
        feature = "dns",
        feature = "mail_send"
      )))]
      let relay = None;
      if let Some(witness_handle) =
        node::boot_node_witness_with_relay(&worker_cfg, roles, node_id, ctx.core_idx, relay, &stop).await?
      {
        handle_li.push(witness_handle);
      }
    }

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

    #[cfg(feature = "role-s3")]
    if roles.s3 && ctx.core_idx == 0 {
      handle_li.extend(node::spawn_s3_gateway(&worker_cfg, roles, ctx.core_idx, node_obj.clone(), &stop)?);
    }

    // Wait for committed startup bootstrap before opening any business entrypoint.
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
    let has_kv = node_kv.is_some();
    #[cfg(not(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    )))]
    let has_kv = false;

    let initialized = if stop.hit() {
      for tx in &boot_tx_li { let _ = tx.try_send(false); }
      false
    } else if ctx.core_idx == 0 {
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
      if let Some(kv_backend) = node_kv.as_ref() {
        let plane = Rc::new(
          TenantPlane::new(kv_backend.clone())
            .map_err(|err| Error::Server(format!("tenant plane init failed: {err}")))?,
        );
        match ensure_startup_bootstrap_wait(&plane, worker_cfg.node.consensus_peer_li.len() > 1, &stop).await {
          Ok(true) => boot_gate.mark_ready(),
          Ok(false) => {}
          Err(_) if stop.hit() => {}
          Err(err) => return Err(err),
        }
        if let Some(admin_uds_path) = worker_cfg.admin_uds.clone() {
          spawn_admin_uds_task(Rc::clone(&plane), admin_uds_path, worker_cfg.node_key.clone(), boot_gate.clone(), &stop).await?;
        }
        spawn_bootstrap_poll_watcher(&plane, &boot_gate, &stop)?;
        let ok = boot_gate.wait_ready(&stop).await;
        for tx in &boot_tx_li { let _ = tx.try_send(ok); }
        ok
      } else {
        boot_gate.mark_ready();
        for tx in &boot_tx_li { let _ = tx.try_send(true); }
        true
      }
      #[cfg(not(any(
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-compact",
        feature = "role-cron",
        feature = "role-worker",
        feature = "dns",
        feature = "mail_send"
      )))]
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
    if let Some(kv_backend) = node_kv {
      #[cfg(feature = "role-cron")]
      if roles.cron && ctx.core_idx == 0 {
        handle_li.push(node::spawn_generic_cron_loop(&kv_backend, node_id, &stop)?);
      }
      let module = RealModuleListener::with_mask(mask);
      #[cfg(any(feature = "dns", feature = "mail_send"))]
      let module = module.with_preloaded(preloaded_services);
      let mctx = ModuleCoreCtx {
        cfg: &worker_cfg, backend: &kv_backend, scope: &scope, node_id,
        core_id: u32::try_from(ctx.core_idx).unwrap_or(0), stop: &stop, stat_li: boot.stat_li(),
      };
      #[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
      let extra = module
        .spawn_li_with_obj_gated(mctx, node_obj, reload_handle.as_ref().map(ReloadHandle::gate))
        .await?;
      #[cfg(not(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send")))]
      let extra = module
        .spawn_li_gated(mctx, reload_handle.as_ref().map(ReloadHandle::gate))
        .await?;
      handle_li.extend(extra);
    }

    #[cfg(not(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    )))]
    {
      #[cfg(feature = "role-obj")]
      let _ = &node_obj;
      let _ = (&scope, roles, mask);
    }

    if let Some(tx) = ready_tx { let _ = tx.try_send(true); }
    if let Some(rh) = &reload_handle {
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
    for tx in &signal_tx_li {
      let _ = tx.try_send(());
    }
  }
  if ctx.core_idx == 0 {
    boot.drain_under_grace(Vec::new()).await;
  }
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
  cfg: DaemonCfg,
  mask: ModuleServiceMask,
  roles: ResolvedRoles,
  stop_rx: MAsyncRx<mpmc::Null>,
  pinned_os: bool,
) -> Result<()> {
  #[cfg(feature = "role-s3")]
  if roles.s3 {
    node::spawn_s3_gateway(&cfg, roles, 0, None, &Shutdown::new())?;
  }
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
  let kv_mesh = KvNodeMesh::new(actual_cnt, cfg.node.shard_count.unwrap_or(actual_cnt as u32));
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
    let (core_boot_tx_li, core_boot_rx, core_ready_tx, core_ready_rx_li, core_reexec) =
      if core_idx == 0 {
        (boot_tx_share.try_recv().unwrap_or_default(), None, None, ready_rx_share.try_recv().unwrap_or_default(), Some(reexec_client.clone()))
      } else {
        (Vec::new(), take_slot(&boot_rx_slots, core_idx - 1), take_slot(&ready_tx_slots, core_idx - 1), Vec::new(), None)
      };
    GenericCoreArgs {
      worker_cfg: cfg.clone(), roles, mask: effective_mask, actual_cnt, node_id,
      my_rx, external_rx: stop_rx.clone(), signal_tx_li: stop_tx_share.clone(),
      stat_tx: stat_tx.clone(), stat_rx: stat_rx.clone(),
      boot_tx_li: core_boot_tx_li, boot_rx: core_boot_rx,
      ready_tx: core_ready_tx, ready_rx_li: core_ready_rx_li, reexec: core_reexec,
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
        let io_cfg = io_pinned.get(core_idx).cloned().unwrap_or_default();
        let b = builder.io_ctx_cfg(io_cfg);
        if core_idx == 0 { b.poll_mode(PollMode::Interrupt) }
        else { b.numa_local(true).net_buf_pool_cfg(worker_buf_cfg).poll_mode(worker_poll_mode) }
      },
      move |ctx| { let args = make_args(ctx.core_idx); drive_generic_core(ctx, args) },
    ).map_err(|err| Error::Server(format!("topology boot failed: {err}")))?
  } else {
    run_each_unpinned_with(
      actual_cnt,
      move |core_idx, _cpu, builder| {
        let io_cfg = io_unpinned.get(core_idx).cloned().unwrap_or_default();
        let b = builder.io_ctx_cfg(io_cfg);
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
