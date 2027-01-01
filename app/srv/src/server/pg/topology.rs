//! Pinned `N + 1` topology: one Infra core plus PostgreSQL SQL workers.

use core::{cell::RefCell, result::Result as CoreResult};
use std::rc::Rc;

use anydb_base::OrgId;
#[cfg(feature = "dns")]
use anydb_dns_server::DnsServerModule;
#[cfg(feature = "mail_send")]
use anydb_mail_server::MailServerModule;
use anydb_net::{CancelHub, Shutdown};
use anydb_pg_engine::{
  AnyDbConfig as PgAnyDbConfig, BootReadySignal, EngineCtx, Error as EngineError, PgModule,
  TopologyHooks, TopologyOpts, TopologyRuntime, cdc_feed::BackgroundCdcFeed, resolve_topology_plan,
  run_topology,
};
use anydb_plugin_core::PluginSet;
use anydb_spi_rel::TableSchema;
use anydb_spi_type::EngineId;
use anydb_tenant::TenantPlane;
use anydb_usage::TenantQuotaPolicy;
use hio_chan::{MAsyncRx, mpmc};
use hio_exec::{Either, cold_pin, select, try_spawn_local_in};
use hio_signal::ShutdownFlag;
#[cfg(feature = "worker_workerd")]
use hio_sync::Notify;

use super::sched::BACKGROUND_GROUP;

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

/// Per-core engine context bound to the concrete tenant control plane.
pub(super) type NodeEngineCtx = EngineCtx<NodeKvBackend, TenantPlane<NodeKvBackend>>;

#[cfg(feature = "mail_send")]
use crate::admin::mail_dkim_ensure_channel;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service::PreloadedServices;
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::{CompiledRoleMask, RawDevCache, ResolvedRoles, validate_node_roles},
  server::{
    bootstrap::{
      ListenerHandle, WorkerHandle, await_listener_li, prefer_primary_error, spawn_stop_bridge,
    },
    drain::DrainTicket,
    generic::{
      ModuleServiceMask, RealModuleListener, cluster_node_id,
      coord::{slot_one, take_single, take_slot},
    },
    hook::AllocReclaimGuard,
    kv_adapter::NodeKvBackend,
    node,
    node_kv::{KvNodeMesh, NodeKvBootOpts},
    node_obj::{boot_node_obj_with_cache, core_io_ctx_cfg_for_core_with_cache},
    node_topo::{ClusterDrainCtx, DEFAULT_VIRTUAL_SHARD_CNT, resolve_cluster_drain_ctx},
    platform_pinned_os,
  },
};

/// Registers the static system table schemas of all enabled server modules.
#[cfg(any(feature = "dns", feature = "mail_send"))]
fn register_module_static_schemas(engine: &NodeEngineCtx) {
  let mut schema_li: Vec<&'static TableSchema> = PgModule.static_schema_li().iter().collect();
  #[cfg(feature = "dns")]
  schema_li.extend(DnsServerModule.static_schema_li());
  #[cfg(feature = "mail_send")]
  schema_li.extend(MailServerModule.static_schema_li());
  engine.register_static_schemas(&schema_li);
}

/// Registers the static system table schemas of the PostgreSQL core module only.
#[cfg(not(any(feature = "dns", feature = "mail_send")))]
fn register_module_static_schemas(engine: &NodeEngineCtx) {
  let schema_li: Vec<&'static TableSchema> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&schema_li);
}

/// Converts generic runtime config into `anydb_pg_engine::AnyDbConfig`.
fn pg_engine_cfg(src: &anydb_runtime_meta::AnyDbConfig) -> PgAnyDbConfig {
  PgAnyDbConfig {
    shared: src.shared.clone(),
    default_org_timeout: src.default_org_timeout,
    autoid: src.autoid,
    tls_mode: src.tls_mode,
    ..PgAnyDbConfig::default()
  }
}

/// Converts daemon configuration into `anydb_pg_engine::AnyDbConfig`, including `ANYDB_TENANT_QUOTAS`.
pub(super) fn pg_engine_cfg_for_daemon(cfg: &DaemonCfg) -> Result<PgAnyDbConfig> {
  let policy_li = cfg
    .tenant_quota_li()?
    .into_iter()
    .map(|quota| TenantQuotaPolicy {
      tenant_id: OrgId::new(quota.tenant_id),
      hard_byte_limit: quota.hard_byte_limit,
    })
    .collect();
  Ok(pg_engine_cfg(&cfg.engine).with_tenant_quota_li(policy_li))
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
  if let Some(witness_handle) = node::boot_node_witness_with_relay_and_cluster_identity(
    cfg,
    roles,
    node::WitnessBootOpts {
      node_id,
      core_idx,
      relay: Some(mesh.witness.clone()),
      cluster_identity: node_obj
        .as_ref()
        .and_then(|store| store.stable_cluster_identity()),
    },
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
      Error::Stopped
    } else {
      Error::Invalid(String::from(
        "SQL engine requires configured local role-kv/data_dir or remote kv_peer_li",
      ))
    }
  })?;
  let kv_backend = kv_backend.with_obj(node_obj);
  #[cfg(feature = "worker_workerd")]
  let kv_backend = if kv_backend.commit_wake().is_some() {
    kv_backend
  } else {
    kv_backend.with_commit_wake(Rc::new(Notify::new()))
  };
  Ok((kv_backend, handle_li))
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
  let pinned_os = platform_pinned_os(&cfg);
  topology_until_impl(cfg, plugin_set, module, roles, stop_rx, pinned_os)
}

pub(crate) fn topology_until_with_modules_and_roles(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  module: RealModuleListener,
  roles: ResolvedRoles,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  let pinned_os = platform_pinned_os(&cfg);
  topology_until_impl(cfg, plugin_set, module, roles, stop_rx, pinned_os)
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
  let preloaded = PreloadedServices::from_cfg(&cfg, effective_mask.dns, effective_mask.mail)?;
  #[cfg(feature = "mail_send")]
  let mail_dkim_enabled = roles.mail && effective_mask.mail && preloaded.mail.is_some();
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  let module = module.with_preloaded(preloaded);
  let _ = effective_mask;
  #[cfg(feature = "mail_send")]
  let (mail_dkim_tx_opt, mail_dkim_rx_slot_opt) = if mail_dkim_enabled {
    let (tx, rx) = mail_dkim_ensure_channel();
    (Some(tx), Some(slot_one(rx)?))
  } else {
    (None, None)
  };

  let engine_cfg = pg_engine_cfg_for_daemon(&cfg)?;
  // Resolve the CPU list ONCE before building cancel ports, mailboxes, or worker buses (`IF01`).
  let plan = if pinned_os {
    Some(resolve_topology_plan(&engine_cfg).map_err(|err| Error::Invalid(err.to_string()))?)
  } else {
    None
  };
  let total_cores = plan
    .as_ref()
    .map_or_else(|| engine_cfg.core_cnt().max(2), |(_, cpu_li)| cpu_li.len());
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
    cfg.node.shard_count.unwrap_or(DEFAULT_VIRTUAL_SHARD_CNT),
  );
  #[cfg(feature = "role-kv")]
  if roles.kv
    && let Some(ref data_dir) = cfg.engine.shared.data_dir
  {
    kv_mesh.plan_cache_budget_for_dir(data_dir)?;
  }
  let witness_ctrl_tx = (roles.consensus || roles.kv).then(|| kv_mesh.witness_ctrl_tx());
  #[cfg(feature = "role-kv")]
  let cache_ctrl = roles.kv.then(|| kv_mesh.cache_ctrl());
  let cancel_plan = CancelPlan {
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
    let (built, guard) = CoreBuses::new(worker_cnt, total_cores, cancel_plan)?;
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
  let boot_ready_slot = buses.boot_ready_slot;
  let boot_inc = node::now_ms().max(1);
  let (drain_ctx_tx, drain_ctx_rx) = mpmc::one_async::<ClusterDrainCtx>();
  let core0_bstop_flag = ShutdownFlag::new();
  let mut worker_drain_tx_li = Vec::with_capacity(total_cores.saturating_sub(1));
  let mut worker_drain_rx_li = vec![None; total_cores];
  for slot in worker_drain_rx_li.iter_mut().skip(1) {
    let (tx, rx) = mpmc::one_async::<()>();
    worker_drain_tx_li.push(tx);
    *slot = Some(rx);
  }
  let boot_drain_ctx_tx = Some(drain_ctx_tx);
  let boot_bstop_flag = core0_bstop_flag.clone();

  let runtime = TopologyRuntime {
    plugin_set,
    boot: move |e_cfg, core_idx: usize| {
      let d_cfg = boot_cfg.clone();
      let c_rx = take_slot(&core_stop_slots, core_idx, "stop_rx");
      let b_pair = take_slot(&backend_boot_slots, core_idx, "backend_boot");
      let booted_tx = backend_booted_tx_li.get(core_idx).cloned();
      let core0_drain_tx = (core_idx == 0).then(|| boot_drain_ctx_tx.clone()).flatten();
      let core0_flag = (core_idx == 0).then(|| boot_bstop_flag.clone());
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
      cold_pin(move || async move {
        let core_stop = Shutdown::new();
        let backend_stop = Shutdown::new();
        let c_rx = match c_rx {
          Ok(rx) => rx,
          Err(err) => {
            core_stop.trigger();
            send_stop_all(&stop_tx_all, false);
            return Err(EngineError::Runtime(Box::new(err.to_string())));
          }
        };
        let (b_stop_rx, b_done_tx) = match b_pair {
          Ok(pair) => pair,
          Err(err) => {
            core_stop.trigger();
            send_stop_all(&stop_tx_all, false);
            return Err(EngineError::Runtime(Box::new(err.to_string())));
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
            return Err(EngineError::Runtime(Box::new(err.to_string())));
          }
          None => None,
        });
        spawn_stop_bridge(core_stop.clone(), Some(c_rx), e_rx);
        let boot_ok_tx = spawn_backend_stop_bridges(&core_stop, &backend_stop, b_stop_rx)?;
        let reclaim_stop = backend_stop.clone();
        let _ = try_spawn_local_in(
          BACKGROUND_GROUP,
          cold_pin(move || async move {
            let _alloc_reclaim = AllocReclaimGuard::register();
            reclaim_stop.wait().await;
          }),
        );
        if core_idx == 0
          && let (Some(i_stop_res), Some(w_exit_res)) = (i_stop_tx, w_exit_rx)
        {
          let (i_stop_tx, w_exit_rx) = match (i_stop_res, w_exit_res) {
            (Ok(tx), Ok(rx)) => (tx, rx),
            (Err(err), _) | (_, Err(err)) => {
              core_stop.trigger();
              backend_stop.trigger();
              send_stop_all(&stop_tx_all, false);
              return Err(EngineError::Runtime(Box::new(err.to_string())));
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
        let (kv_backend, extra_handles) = cold_pin(|| {
          boot_pg_core_backend(PgCoreBootCtx {
            cfg: &d_cfg,
            roles,
            node_id,
            core_idx,
            mesh: &core_mesh,
            raw_cache: &raw_cache,
            stop: &backend_stop,
          })
        })
        .await
        .map_err(|err| {
          if !core_stop.hit() {
            log::error!("anydbd: core {core_idx} backend boot failed: {err}");
          }
          core_stop.trigger();
          backend_stop.trigger();
          send_stop_all(&stop_tx_all, false);
          EngineError::Runtime(Box::new(err.to_string()))
        })?;
        if let Some(drain_tx) = core0_drain_tx {
          let drain_ctx =
            cold_pin(|| resolve_cluster_drain_ctx(&d_cfg, roles, node_id, &core_mesh, boot_inc))
              .await;
          let _ = drain_tx.try_send(drain_ctx);
        }
        if let Some(flag_watch) = core0_flag {
          let b_stop_watch = backend_stop.clone();
          if b_stop_watch.hit() {
            flag_watch.set();
          } else {
            let _ = try_spawn_local_in(
              BACKGROUND_GROUP,
              cold_pin(move || async move {
                b_stop_watch.wait().await;
                flag_watch.set();
              }),
            );
          }
        }
        let plane = match TenantPlane::new(kv_backend.clone()) {
          Ok(plane) => Rc::new(plane),
          Err(err) => {
            core_stop.trigger();
            backend_stop.trigger();
            send_stop_all(&stop_tx_all, false);
            let _ = await_listener_li(&backend_stop, extra_handles).await;
            return Err(EngineError::Runtime(Box::new(err.to_string())));
          }
        };
        let engine_ctx = match EngineCtx::from_backend_for_core_with_plane(
          kv_backend, plane, &e_cfg, node_id, core_idx,
        ) {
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
        register_module_static_schemas(&engine_ctx);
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
            return Err(EngineError::Runtime(Box::new(String::from(
              "SQL worker handoff slot rejected boot state",
            ))));
          }
        }
        Ok(engine_ctx)
      })
    },
  };

  let cancel_recv_li = buses.cancel_recv_li;
  let peer_db_slot_li = buses.peer_db_slot_li;
  let auth_inval_rx_slots = buses.auth_inval_rx_slots;
  let auth_inval_ctrl_slot = buses.auth_inval_ctrl_slot;
  let core_boot_rx_slots = buses.core_boot_rx_slots;
  let src_tx = buses.src_tx;
  let stat_tx = buses.coord.stat_tx().clone();
  let stat_rx = buses.coord.stat_rx().clone();
  let stop_tx_share = buses.coord.stop_tx_li().to_vec();
  let coord_worker = buses.coord;

  let worker_fn = move |idx: usize, engine: Rc<NodeEngineCtx>, inv| {
    let local_opt = idx.checked_sub(1);
    let stop_tx_li = stop_tx_share.clone();
    let inputs_res: Result<SqlWorkerInputs> = (|| {
      let (cancel, peer_db, auth_inval_rx, handoff) = match local_opt {
        Some(local) => (
          Some(take_slot(&cancel_recv_li, local, "cancel")?),
          Some(take_slot(&peer_db_slot_li, local, "peer_db")?),
          Some(take_slot(&auth_inval_rx_slots, local, "auth_inval_rx")?),
          Some(take_slot(&core_boot_rx_slots, local, "core_boot_handoff")?),
        ),
        None => (None, None, None, None),
      };
      let pg_auth_inval = (local_opt == Some(0))
        .then(|| take_single(&auth_inval_ctrl_slot, "pg_auth_inval"))
        .transpose()?;
      let boot_ready = (local_opt == Some(0))
        .then(|| take_single(&boot_ready_slot, "boot_ready"))
        .transpose()?;
      #[cfg(feature = "mail_send")]
      let (mail_dkim_tx, mail_dkim_rx) = {
        let rx = if local_opt == Some(0) {
          match mail_dkim_rx_slot_opt.as_ref() {
            Some(slot) => Some(take_single(slot, "mail_dkim_rx")?),
            None => None,
          }
        } else {
          None
        };
        (mail_dkim_tx_opt.clone(), rx)
      };
      Ok(SqlWorkerInputs {
        cfg: cfg.clone(),
        flags,
        module: module.clone(),
        route: coord_worker.take_control(local_opt),
        cancel,
        peer_db,
        auth_inval_rx,
        pg_auth_inval,
        handoff,
        src_tx: src_tx.clone(),
        stat_tx: stat_tx.clone(),
        stat_rx: stat_rx.clone(),
        stop_tx_li: stop_tx_li.clone(),
        witness_ctrl_tx: witness_ctrl_tx.clone(),
        #[cfg(feature = "role-kv")]
        cache_ctrl: (local_opt == Some(0)).then(|| cache_ctrl.clone()).flatten(),
        boot_ready,
        #[cfg(feature = "mail_send")]
        mail_dkim_tx,
        #[cfg(feature = "mail_send")]
        mail_dkim_rx,
      })
    })();
    cold_pin(move || async move {
      let inputs = match inputs_res {
        Ok(inputs) => inputs,
        Err(err) => {
          send_stop_all(&stop_tx_li, false);
          return Err(err.to_string());
        }
      };
      cold_pin(move || drive_sql_worker(idx, engine, inv, inputs)).await
    })
  };

  let post_stop_slots = buses.backend_stop_slots;
  let post_booted_rx_li = buses.backend_booted_rx_li;
  let post_drain_ctx_rx = drain_ctx_rx;
  let post_bstop_flag = core0_bstop_flag;
  let post_worker_drain_tx_li = worker_drain_tx_li;
  let post_worker_drain_rx_li = worker_drain_rx_li;
  let post_flush_stop = move |core_idx: usize, primary_res: CoreResult<(), String>| {
    let stop_slot = post_stop_slots.get(core_idx).cloned();
    let booted_rx = post_booted_rx_li.get(core_idx).cloned();
    let drain_ctx_rx = (core_idx == 0).then(|| post_drain_ctx_rx.clone());
    let bstop_flag = (core_idx == 0).then(|| post_bstop_flag.clone());
    let worker_tx_li = (core_idx == 0).then(|| post_worker_drain_tx_li.clone());
    let worker_rx = post_worker_drain_rx_li.get(core_idx).cloned().flatten();
    cold_pin(move || async move {
      let Some((b_stop_tx, b_done_rx)) = stop_slot.and_then(|slot| slot.try_recv().ok()) else {
        if let Some(tx_li) = worker_tx_li {
          for tx in tx_li {
            let _ = tx.try_send(());
          }
        }
        return Ok(());
      };
      let booted = booted_rx.is_some_and(|rx| rx.try_recv().is_ok());
      let mut cluster_err: Option<String> = None;
      if core_idx == 0 {
        if booted
          && let Some(ctx_rx) = drain_ctx_rx
          && let Ok(drain_ctx) = ctx_rx.try_recv()
        {
          let local_bstop = Shutdown::new();
          let backend_ok = if let Some(ref flag) = bstop_flag {
            if flag.hit() {
              local_bstop.trigger();
              false
            } else {
              let bf = flag.clone();
              let bs = local_bstop.clone();
              let _ = try_spawn_local_in(
                BACKGROUND_GROUP,
                cold_pin(move || async move {
                  select(bs.wait(), bf.wait()).await;
                  bs.trigger();
                }),
              );
              true
            }
          } else {
            true
          };
          let (flushed_ok, flush_err) = match (&primary_res, backend_ok) {
            (Ok(()), true) => (true, String::new()),
            (Err(err), _) => (false, err.clone()),
            (Ok(()), false) => (false, String::from("backend stopped before cluster drain")),
          };
          if let Err(err) = drain_ctx
            .run_barrier(flushed_ok, &flush_err, &local_bstop)
            .await
          {
            cluster_err = Some(err.to_string());
          }
          local_bstop.trigger();
        }
        if let Some(tx_li) = worker_tx_li {
          for tx in tx_li {
            let _ = tx.try_send(());
          }
        }
      } else if booted && let Some(rx) = worker_rx {
        let _ = rx.recv().await;
      }
      let _ = b_stop_tx.try_send(());
      if !booted {
        return match cluster_err {
          Some(err) => Err(err),
          None => Ok(()),
        };
      }
      match b_done_rx.recv().await {
        Ok(Ok(())) | Err(_) => match cluster_err {
          Some(err) => Err(err),
          None => Ok(()),
        },
        Ok(Err(err)) => Err(err.to_string()),
      }
    })
  };

  let opts = match &plan {
    Some((topo, cpu_li)) => TopologyOpts::resolved(topo, cpu_li.as_slice()),
    None => TopologyOpts::unpinned(),
  };
  let boot_ready = BootReadySignal::new(buses.boot_ready_rx, buses.boot_cancel_rx);
  let boot_res =
    run_topology::<NodeKvBackend, TenantPlane<NodeKvBackend>, BackgroundCdcFeed, _, _, _, _, _, _>(
      engine_cfg,
      opts
        .with_io_cfg(io_cfg)
        .with_seed(seed_catalog)
        .with_boot_ready(boot_ready),
      runtime,
      &buses.infra_stop_rx,
      &buses.src_rx,
      TopologyHooks::with_stop(worker_fn, post_flush_stop),
    );
  if let Ok(err) = buses.core0_err_rx.try_recv() {
    return Err(err);
  }
  let boot_li = boot_res.map_err(|err| Error::Server(err.to_string()))?;
  log::info!("anydbd: topology booted on {} cores", boot_li.len());
  Ok(())
}

/// Completes local group drain and cross-node cluster drain before triggering `backend_stop`.
pub(super) async fn finish_serve_with_cluster_drain(
  serve_res: Result<()>,
  drain: Option<DrainTicket>,
  drain_ctx: &ClusterDrainCtx,
  backend_stop: &Shutdown,
  backend_watch: Option<WorkerHandle>,
  backend_err: &RefCell<Option<Error>>,
) -> Result<()> {
  // A local success does not imply that peers have persisted their final usage.
  let drain_res = match (serve_res.is_ok(), drain) {
    (true, Some(ticket)) => match select(backend_stop.wait(), ticket.drained()).await {
      Either::Left(()) => Err(Error::Stopped),
      Either::Right(result) => result,
    },
    _ => Ok(()),
  };
  let flush_err = serve_res
    .as_ref()
    .err()
    .map_or(String::new(), ToString::to_string);
  let cluster_drain_res = if !backend_stop.hit() {
    cold_pin(|| drain_ctx.run_barrier(serve_res.is_ok(), &flush_err, backend_stop)).await
  } else {
    Ok(())
  };
  backend_stop.trigger();
  let watch_res = match backend_watch {
    Some(watch) => watch.await.map_err(Error::from),
    None => Ok(()),
  };
  // Join before reporting errors, preserving the local or backend cause over
  // the group failure that it may have triggered.
  let backend_failure = backend_err.borrow_mut().take();
  if let Err(err) = serve_res {
    return Err(match backend_failure {
      Some(berr) => prefer_primary_error(err, berr),
      None => err,
    });
  }
  if let Some(err) = backend_failure {
    return Err(err);
  }
  watch_res?;
  drain_res?;
  cluster_drain_res
}
