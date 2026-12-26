//! Pinned `N + 1` topology: one Infra core plus PostgreSQL SQL workers.

use std::rc::Rc;

use anydb_net::{CancelHub, Shutdown};
use anydb_pg_engine::{
  AnyDbConfig as PgAnyDbConfig, EngineCtx, TopologyRuntime,
  cdc_feed::BackgroundCdcFeed,
  config::RetryCfg as PgRetryCfg,
  instance::topology::{
    run_topology_unpinned_with_boot_io_seeded_with_stop,
    run_topology_with_resolved_io_seeded_with_stop,
  },
  resolve_topology_plan,
};
use anydb_plugin_core::PluginSet;
use anydb_spi_type::EngineId;
use hio_chan::{MAsyncRx, mpmc};
use hio_sync::Notify;

mod bus;
mod cancel;
mod core0_relay;
mod worker_boot;

use bus::{CoreBuses, WorkerExitGuard, send_stop_all};
pub(super) use cancel::{CancelPlan, WorkerCancel};
pub use cancel::{cancel_server_cnt, check_cancel_core_cnt};
use core0_relay::{
  spawn_backend_extra_watcher, spawn_backend_stop_bridges, spawn_core_stop_relay, spawn_core0_coord,
};
use worker_boot::{SqlWorkerInputs, WorkerTopoFlags, drive_sql_worker};

#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service::PreloadedServices;
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::{CompiledRoleMask, RawDevCache, ResolvedRoles, validate_node_roles},
  server::{
    bootstrap::{ListenerHandle, await_listener_li, spawn_stop_bridge},
    generic::{
      ModuleServiceMask, RealModuleListener, cluster_node_id,
      coord::{slot_one, take_single, take_slot},
    },
    kv_adapter::NodeKvBackend,
    node,
    node_kv::{KvNodeMesh, NodeKvBootOpts},
    node_obj::{boot_node_obj_with_cache, core_io_ctx_cfg_for_core_with_cache},
  },
};

/// Converts generic runtime config into `anydb_pg_engine::AnyDbConfig`.
pub(super) fn pg_engine_cfg(src: &anydb_runtime::AnyDbConfig) -> PgAnyDbConfig {
  let pg_defaults = PgAnyDbConfig::default();
  PgAnyDbConfig {
    data_dir: src.data_dir.clone(),
    peer_endpoint_li: src.peer_endpoint_li.clone(),
    keyspace: src.keyspace.clone(),
    auto_create_keyspace: src.auto_create_keyspace,
    node_id: src.node_id,
    worker_core_cnt: src.worker_core_cnt,
    pin_cpu_li: src.pin_cpu_li.clone(),
    work_mem: src.work_mem,
    ime_preferred: src.ime_preferred,
    paging_min: src.paging_min,
    paging_max: src.paging_max,
    enable_rc_check_ts: src.enable_rc_check_ts,
    resource_group_external: src.resource_group_external.clone(),
    resource_group_oltp_high: src.resource_group_oltp_high.clone(),
    resource_group_olap_batch: src.resource_group_olap_batch.clone(),
    resource_group_throttled: src.resource_group_throttled.clone(),
    resource_group_internal: src.resource_group_internal.clone(),
    resource_group_internal_bg: src.resource_group_internal_bg.clone(),
    backoff_cfg: PgRetryCfg {
      base_delay: src.backoff_cfg.base_delay,
      max_delay: src.backoff_cfg.max_delay,
      max_attempt: src.backoff_cfg.max_attempt,
      jitter_pct: src.backoff_cfg.jitter_pct,
    },
    default_org_timeout: src.default_org_timeout,
    autoid: src.autoid,
    on_conflict_defer_autoid: src.on_conflict_defer_autoid,
    tls_mode: src.tls_mode,
    tls_cert: src.tls_cert.clone(),
    tls_key: src.tls_key.clone(),
    plain_listen: src.plain_listen,
    tls_listen: src.tls_listen,
    usage_flush_interval_ms: src.usage_flush_interval_ms,
    usage_hourly_retention_day: src.usage_hourly_retention_day,
    org_cache_max_entry_cnt: pg_defaults.org_cache_max_entry_cnt,
    org_cache_max_byte_cnt: pg_defaults.org_cache_max_byte_cnt,
  }
}

/// Per-core parameters for [`boot_pg_core_backend`].
pub(super) struct PgCoreBootCtx<'a> {
  pub cfg: &'a DaemonCfg,
  pub roles: ResolvedRoles,
  pub node_id: u32,
  pub core_idx: usize,
  pub mesh: &'a KvNodeMesh,
  pub raw_cache: &'a RawDevCache,
  pub stop: &'a Shutdown,
}

/// Boots per-core object, witness, and KV storage for SQL cores (`P02` + `IF43` + `IF87`).
pub(super) async fn boot_pg_core_backend(
  ctx: PgCoreBootCtx<'_>,
) -> Result<(NodeKvBackend, Vec<ListenerHandle>)> {
  let PgCoreBootCtx {
    cfg,
    roles,
    node_id,
    core_idx,
    mesh,
    raw_cache,
    stop,
  } = ctx;
  let (node_obj, mut handle_li) =
    boot_node_obj_with_cache(cfg, roles, core_idx, stop, Some(raw_cache)).await?;
  #[cfg(feature = "role-consensus")]
  if let Some(witness_handle) = node::boot_node_witness_with_relay(
    cfg,
    roles,
    node_id,
    core_idx,
    Some(mesh.witness.clone()),
    stop,
  )
  .await?
  {
    handle_li.push(witness_handle);
  }
  let (kv_opt, kv_handles) = node::boot_node_kv_with_mesh(
    cfg,
    roles,
    NodeKvBootOpts {
      node_id,
      core_idx,
      obj: node_obj.clone(),
      mesh: Some(mesh.clone()),
    },
    stop,
  )
  .await?;
  handle_li.extend(kv_handles);
  let kv_backend = kv_opt.ok_or_else(|| {
    if stop.hit() {
      Error::Server(String::from("kv backend boot aborted on stop"))
    } else {
      Error::Invalid(String::from(
        "SQL engine requires configured local role-kv/data_dir or remote kv_peer_li",
      ))
    }
  })?;
  Ok((
    kv_backend
      .with_obj(node_obj)
      .with_commit_wake(Rc::new(Notify::new())),
    handle_li,
  ))
}

/// Boots the `N + 1` topology applying `plugin_set` and shuts down when `stop_rx` closes or a signal hits.
pub(crate) fn topology_until_with_plugin_set(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  topology_until_with_modules(cfg, plugin_set, RealModuleListener::default(), stop_rx)
}

fn roles_for_module(cfg: &DaemonCfg, module: &RealModuleListener) -> Result<ResolvedRoles> {
  let mask = module.mask();
  let mut engine_li = vec![EngineId::PG];
  if mask.dns {
    engine_li.push(EngineId::DNS);
  }
  if mask.mail {
    engine_li.push(EngineId::MAIL);
  }
  validate_node_roles(cfg, CompiledRoleMask::current(), &engine_li)
}

pub(crate) fn topology_until_with_modules(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  module: RealModuleListener,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  let roles = roles_for_module(&cfg, &module)?;
  topology_until_impl(cfg, plugin_set, module, roles, stop_rx, true)
}

pub(crate) fn topology_until_with_modules_and_roles(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  module: RealModuleListener,
  roles: ResolvedRoles,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  topology_until_impl(cfg, plugin_set, module, roles, stop_rx, true)
}

pub(crate) fn topology_until_with_modules_unpinned(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  module: RealModuleListener,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  let roles = roles_for_module(&cfg, &module)?;
  topology_until_impl(cfg, plugin_set, module, roles, stop_rx, false)
}

fn topology_until_impl(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  module: RealModuleListener,
  roles: ResolvedRoles,
  stop_rx: MAsyncRx<mpmc::Null>,
  pinned_os: bool,
) -> Result<()> {
  let raw_dev_cache = RawDevCache::preload(&cfg.node.nvme_li);
  let node_id = cluster_node_id(&cfg)?;
  let orig_mask = module.mask();
  let effective_mask = ModuleServiceMask {
    dns: orig_mask.dns && roles.dns,
    mail: orig_mask.mail && roles.mail,
  };
  let module = RealModuleListener::with_mask(effective_mask);
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  let module = {
    let preloaded =
      PreloadedServices::load(&cfg.conf_dir, effective_mask.dns, effective_mask.mail)?;
    module.with_preloaded(preloaded)
  };
  let _ = effective_mask;

  let engine_cfg = pg_engine_cfg(&cfg.engine);
  // Resolve the CPU list ONCE before building cancel ports, mailboxes, or worker buses (`IF01`).
  let (topo, cpu_li) = if pinned_os {
    let (topo, cpu_li) =
      resolve_topology_plan(&engine_cfg).map_err(|err| Error::Invalid(err.to_string()))?;
    (Some(topo), Some(cpu_li))
  } else {
    (None, None)
  };
  let total_cores = cpu_li
    .as_ref()
    .map_or_else(|| engine_cfg.core_cnt().max(2), Vec::len);
  let worker_cnt = total_cores.saturating_sub(1);
  let io_cfg =
    core_io_ctx_cfg_for_core_with_cache(&cfg, 0, total_cores, roles, Some(&raw_dev_cache));

  let pg_enabled = cfg.engine_cfg(EngineId::PG).is_some_and(|cfg| cfg.enabled);
  let tls_enabled = pg_enabled
    && cfg
      .engine_cfg(EngineId::PG)
      .and_then(|cfg| cfg.tls_listen)
      .is_some();
  let (uds_enabled, seed_catalog) = (
    pg_enabled && cfg.uds_path().is_some(),
    cfg.admin_uds.is_none(),
  );
  let server_cnt = cancel_server_cnt(worker_cnt, pg_enabled, tls_enabled, uds_enabled);
  check_cancel_core_cnt(server_cnt)?;
  let (hub, port_li) =
    CancelHub::new(server_cnt.max(1)).map_err(|err| Error::Server(err.to_string()))?;
  let kv_mesh = KvNodeMesh::new(
    total_cores,
    cfg.node.shard_count.unwrap_or(total_cores as u32),
  );
  let witness_ctrl_tx = (roles.consensus || roles.kv).then(|| kv_mesh.witness_ctrl_tx());
  let plan = CancelPlan {
    hub,
    port_li: port_li.into_iter().map(Some).collect(),
    worker_cnt,
    pg_enabled,
    tls_enabled,
    uds_enabled,
  };
  // Declare `_reexec_guard` before `buses` so even early `?` returns drop
  // `buses.coord`'s `reexec_client` sender before `UnpinnedReexecGuard::drop` joins.
  let _reexec_guard;
  let buses;
  {
    let (built, guard) = CoreBuses::new(worker_cnt, total_cores, plan)?;
    _reexec_guard = guard;
    buses = built;
  }
  let flags = WorkerTopoFlags {
    worker_cnt,
    pg_enabled,
    tls_enabled,
    uds_enabled,
    roles,
  };

  let boot_cfg = cfg.clone();
  let boot_ext_stop_rx = stop_rx.clone();
  let boot_stop_tx_li = buses.coord.stop_tx_li().to_vec();
  let boot_raw_cache = raw_dev_cache.clone();
  let boot_mesh = kv_mesh.clone();
  let mut core_stop_slots = Vec::with_capacity(total_cores);
  for core_idx in 0..total_cores {
    core_stop_slots.push(slot_one(buses.coord.take_stop_rx(core_idx)?)?);
  }
  let core0_err_tx = buses.core0_err_tx;
  let infra_stop_slot = buses.infra_stop_slot;
  let worker_exit_rx_slot = buses.worker_exit_rx_slot;
  let worker_exit_slots = buses.worker_exit_slots;
  let core_boot_tx_slots = buses.core_boot_tx_slots;
  let backend_boot_slots = buses.backend_boot_slots;
  let backend_booted_tx_li = buses.backend_booted_tx_li;

  let runtime = TopologyRuntime {
    plugin_set,
    boot: move |e_cfg, core_idx: usize| {
      let d_cfg = boot_cfg.clone();
      let c_rx = take_slot(&core_stop_slots, core_idx, "stop_rx");
      let b_pair = take_slot(&backend_boot_slots, core_idx, "backend_boot");
      let booted_tx = backend_booted_tx_li.get(core_idx).cloned();
      let e_rx = boot_ext_stop_rx.clone();
      let stop_tx_all = boot_stop_tx_li.clone();
      let core0_err_sender = core0_err_tx.clone();
      let raw_cache = boot_raw_cache.clone();
      let core_mesh = boot_mesh.clone();
      let i_stop_tx = (core_idx == 0).then(|| take_single(&infra_stop_slot, "infra_stop"));
      let w_exit_rx = (core_idx == 0).then(|| take_single(&worker_exit_rx_slot, "worker_exit_rx"));
      let w_exit_slot = core_idx
        .checked_sub(1)
        .map(|i| take_slot(&worker_exit_slots, i, "worker_exit"));
      let core_boot_tx = core_idx
        .checked_sub(1)
        .and_then(|i| core_boot_tx_slots.get(i).cloned());
      async move {
        let core_stop = Shutdown::new();
        let backend_stop = Shutdown::new();
        let c_rx = match c_rx {
          Ok(rx) => rx,
          Err(err) => {
            core_stop.trigger();
            send_stop_all(&stop_tx_all, false);
            return Err(anydb_pg_engine::Error::Runtime(Box::new(err.to_string())));
          }
        };
        let (b_stop_rx, b_done_tx) = match b_pair {
          Ok(pair) => pair,
          Err(err) => {
            core_stop.trigger();
            send_stop_all(&stop_tx_all, false);
            return Err(anydb_pg_engine::Error::Runtime(Box::new(err.to_string())));
          }
        };
        if let Some(tx) = booted_tx {
          let _ = tx.try_send(());
        }
        let mut b_done_opt = Some(b_done_tx);
        let mut w_exit_guard = WorkerExitGuard(match w_exit_slot {
          Some(Ok(tx)) => Some(tx),
          Some(Err(err)) => {
            core_stop.trigger();
            send_stop_all(&stop_tx_all, false);
            return Err(anydb_pg_engine::Error::Runtime(Box::new(err.to_string())));
          }
          None => None,
        });
        spawn_stop_bridge(core_stop.clone(), Some(c_rx), e_rx);
        let boot_ok_tx = spawn_backend_stop_bridges(&core_stop, &backend_stop, b_stop_rx)?;
        if core_idx == 0
          && let (Some(i_stop_res), Some(w_exit_res)) = (i_stop_tx, w_exit_rx)
        {
          let (i_stop_tx, w_exit_rx) = match (i_stop_res, w_exit_res) {
            (Ok(tx), Ok(rx)) => (tx, rx),
            (Err(err), _) | (_, Err(err)) => {
              core_stop.trigger();
              backend_stop.trigger();
              send_stop_all(&stop_tx_all, false);
              return Err(anydb_pg_engine::Error::Runtime(Box::new(err.to_string())));
            }
          };
          spawn_core0_coord(
            &core_stop,
            d_cfg.shutdown_grace_ms,
            worker_cnt,
            i_stop_tx,
            w_exit_rx,
            &stop_tx_all,
          );
        }
        let (kv_backend, extra_handles) = boot_pg_core_backend(PgCoreBootCtx {
          cfg: &d_cfg,
          roles,
          node_id,
          core_idx,
          mesh: &core_mesh,
          raw_cache: &raw_cache,
          stop: &backend_stop,
        })
        .await
        .map_err(|err| {
          if !core_stop.hit() {
            log::error!("anydbd: core {core_idx} backend boot failed: {err}");
          }
          core_stop.trigger();
          backend_stop.trigger();
          send_stop_all(&stop_tx_all, false);
          anydb_pg_engine::Error::Runtime(Box::new(err.to_string()))
        })?;
        let engine_ctx =
          match EngineCtx::from_backend_for_core(kv_backend, &e_cfg, node_id, core_idx) {
            Ok(ctx) => ctx,
            Err(err) => {
              if !core_stop.hit() {
                log::error!("anydbd: core {core_idx} engine init failed: {err}");
              }
              core_stop.trigger();
              backend_stop.trigger();
              send_stop_all(&stop_tx_all, false);
              let _ = await_listener_li(&backend_stop, extra_handles).await;
              return Err(err);
            }
          };
        let _ = boot_ok_tx.try_send(());
        if let Some(b_done_tx) = b_done_opt.take() {
          spawn_backend_extra_watcher(
            &core_stop,
            &backend_stop,
            extra_handles,
            b_done_tx,
            &stop_tx_all,
            (core_idx == 0).then_some(core0_err_sender),
          )?;
        }
        if core_idx > 0
          && let Some(boot_tx) = core_boot_tx
        {
          let handoff = spawn_core_stop_relay(&core_stop, w_exit_guard.0.take())?;
          if boot_tx.try_send(handoff).is_err() {
            core_stop.trigger();
            backend_stop.trigger();
            send_stop_all(&stop_tx_all, false);
            return Err(anydb_pg_engine::Error::Runtime(Box::new(String::from(
              "SQL worker handoff slot rejected boot state",
            ))));
          }
        }
        Ok(engine_ctx)
      }
    },
  };

  let cancel_recv_li = buses.cancel_recv_li;
  let peer_db_slot_li = buses.peer_db_slot_li;
  let core_boot_rx_slots = buses.core_boot_rx_slots;
  let src_tx = buses.src_tx;
  let stat_tx = buses.coord.stat_tx().clone();
  let stat_rx = buses.coord.stat_rx().clone();
  let stop_tx_share = buses.coord.stop_tx_li().to_vec();
  let coord_worker = buses.coord;

  let worker_fn = move |idx: usize, engine: Rc<EngineCtx<NodeKvBackend>>, inv| {
    let local_opt = idx.checked_sub(1);
    let stop_tx_li = stop_tx_share.clone();
    let inputs_res: Result<SqlWorkerInputs> = (|| {
      let (cancel, peer_db, handoff) = match local_opt {
        Some(local) => (
          Some(take_slot(&cancel_recv_li, local, "cancel")?),
          Some(take_slot(&peer_db_slot_li, local, "peer_db")?),
          Some(take_slot(&core_boot_rx_slots, local, "core_boot_handoff")?),
        ),
        None => (None, None, None),
      };
      Ok(SqlWorkerInputs {
        cfg: cfg.clone(),
        flags,
        module: module.clone(),
        route: coord_worker.take_control(local_opt),
        cancel,
        peer_db,
        handoff,
        src_tx: src_tx.clone(),
        stat_tx: stat_tx.clone(),
        stat_rx: stat_rx.clone(),
        stop_tx_li: stop_tx_li.clone(),
        witness_ctrl_tx: witness_ctrl_tx.clone(),
      })
    })();
    async move {
      let inputs = match inputs_res {
        Ok(inputs) => inputs,
        Err(err) => {
          send_stop_all(&stop_tx_li, false);
          return Err(err.to_string());
        }
      };
      drive_sql_worker(idx, engine, inv, inputs).await
    }
  };

  let post_stop_slots = buses.backend_stop_slots;
  let post_booted_rx_li = buses.backend_booted_rx_li;
  let post_flush_stop = move |core_idx: usize| {
    let stop_slot = post_stop_slots.get(core_idx).cloned();
    let booted_rx = post_booted_rx_li.get(core_idx).cloned();
    async move {
      let Some(slot) = stop_slot else {
        return Ok(());
      };
      let (b_stop_tx, b_done_rx) = match slot.try_recv() {
        Ok(pair) => pair,
        Err(_) => return Ok(()),
      };
      let _ = b_stop_tx.try_send(());
      let booted = booted_rx.is_some_and(|rx| rx.try_recv().is_ok());
      if !booted {
        return Ok(());
      }
      match b_done_rx.recv().await {
        Ok(Ok(())) | Err(_) => Ok(()),
        Ok(Err(err)) => Err(err.to_string()),
      }
    }
  };

  let boot_res = match (topo, cpu_li) {
    (Some(topo), Some(cpu_li)) => run_topology_with_resolved_io_seeded_with_stop::<
      NodeKvBackend,
      BackgroundCdcFeed,
      _,
      _,
      _,
      _,
      _,
      _,
    >(
      engine_cfg,
      (&topo, &cpu_li, io_cfg, seed_catalog),
      runtime,
      &buses.infra_stop_rx,
      &buses.src_rx,
      (worker_fn, post_flush_stop),
    ),
    _ => run_topology_unpinned_with_boot_io_seeded_with_stop::<
      NodeKvBackend,
      BackgroundCdcFeed,
      _,
      _,
      _,
      _,
      _,
      _,
    >(
      engine_cfg,
      (io_cfg, seed_catalog),
      runtime,
      &buses.infra_stop_rx,
      &buses.src_rx,
      (worker_fn, post_flush_stop),
    ),
  };
  if let Ok(err) = buses.core0_err_rx.try_recv() {
    return Err(err);
  }
  let boot_li = boot_res.map_err(|err| Error::Server(err.to_string()))?;
  log::info!("anydbd: topology booted on {} cores", boot_li.len());
  Ok(())
}
