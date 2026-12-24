//! Pinned `N + 1` topology: one Infra core plus PostgreSQL SQL workers.

use core::{
  cell::{Cell, RefCell},
  pin::pin,
  time::Duration,
};
use std::rc::Rc;

use anydb_catalog::CatalogInvalidation;
use anydb_net::{CancelHub, CancelPort, CancelRegistry, PID_CORE_CNT, Shutdown};
use anydb_pg_engine::{
  AnyDbConfig as PgAnyDbConfig, EngineCtx, KvOpener, TopologyRuntime,
  cdc_feed::BackgroundCdcFeed,
  cluster::{EmbedClusterHook, PeerDbReq},
  config::RetryCfg as PgRetryCfg,
  instance::topology::{run_topology_unpinned_with_boot_io_seeded, run_topology_with_resolved_io_seeded},
  resolve_topology_plan,
};
use anydb_runtime::RuntimeMetric;
use anydb_pg_server::CancelCfg;
use anydb_plugin_core::PluginSet;
use anydb_spi_type::EngineId;
use hio::{Either, select, try_spawn_local_in};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_conn::CoreStat as ServerStat;
use hio_exec::sleep;
use hio_sync::Notify;

use super::{
  sched::{BACKGROUND_GROUP, install_default_share},
  worker::{PeerDbBus, WorkerCtx, auth_of, net_cfg, serve_worker, tls_listener_cfg},
};
#[cfg(feature = "worker_workerd")]
use crate::admin::http::deploy_channel;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service::PreloadedServices;
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  reload::{ReloadHandle, UnpinnedReexecGuard, arm_reload_watcher},
  role::{CompiledRoleMask, ResolvedRoles, install_raw_dev_cache, snapshot_raw_dev_cache, validate_node_roles},
  server::{
    admin_uds::{BootGate, ensure_startup_bootstrap_wait, spawn_admin_uds_task, spawn_bootstrap_poll_watcher},
    bootstrap::{
      ListenerHandle, ServerBootstrap, StopRx, StopTx, await_listener_li, finalize_core_outcome,
      spawn_signal_fanout, spawn_stop_bridge, stat_bus, stop_bus,
    },
    generic::{CoreModuleListener, ModuleServiceMask, RealModuleListener, cluster_node_id},
    hook::WakeTap,
    kv_adapter::NodeKvBackend,
    lease::spawn_lease_renew_task,
    node,
    node_kv::{KvNodeMesh, NodeKvBootOpts},
    pinned,
    scope::ModuleScope,
    stat::spawn_stat_reporter,
  },
};

type SqlCoreBoot = (Shutdown, Vec<ListenerHandle>, Option<MAsyncTx<mpmc::Ring<()>>>);

struct WorkerExitGuard(Option<MAsyncTx<mpmc::Ring<()>>>);
impl Drop for WorkerExitGuard {
  fn drop(&mut self) {
    if let Some(tx) = self.0.take() {
      let _ = tx.try_send(());
    }
  }
}

thread_local! {
  static SQL_CORE_BOOT: RefCell<Option<SqlCoreBoot>> = const { RefCell::new(None) };
}

fn slot_one<T: Send>(val: T) -> Result<MAsyncRx<mpmc::One<T>>> {
  let (tx, rx) = mpmc::one_async::<T>();
  tx.try_send(val)
    .map_err(|_| Error::Server(String::from("core handoff channel rejected item")))?;
  Ok(rx)
}

fn send_stop_all(tx_li: &[StopTx]) {
  for tx in tx_li {
    let _ = tx.try_send(());
  }
}

async fn wait_local_listeners_bound(
  stop: &Shutdown,
  boot_gate: &BootGate,
  module_bound: &Rc<Cell<bool>>,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
  expected_pg_stat_cnt: usize,
) -> bool {
  let mut tap: Option<WakeTap> = None;
  loop {
    if stop.hit() {
      return false;
    }
    if boot_gate.is_ready()
      && module_bound.get()
      && stat_li.borrow().len() >= expected_pg_stat_cnt
    {
      return true;
    }
    let wake_tap = tap.get_or_insert_with(WakeTap::register);
    if matches!(select(stop.wait(), wake_tap.wait()).await, Either::Left(())) {
      return false;
    }
  }
}

/// Cancel port layout of one SQL worker core.
pub(super) struct WorkerCancel {
  /// Plaintext listener inbox.
  pub(super) plain: Option<CancelCfg>,
  /// Dedicated TLS listener inbox.
  pub(super) tls: Option<CancelCfg>,
  /// Local socket inbox.
  pub(super) uds: Option<CancelCfg>,
  /// Shared router installed on every listener of this core.
  pub(super) hub: Option<CancelHub>,
}

/// Computes exact cancel inbox slots needed across the topology (`IF134`, UDS counted once).
#[must_use]
pub fn cancel_server_cnt(
  worker_cnt: usize,
  pg_enabled: bool,
  tls_enabled: bool,
  uds_enabled: bool,
) -> usize {
  if !pg_enabled {
    return 0;
  }
  worker_cnt * (1 + usize::from(tls_enabled)) + usize::from(uds_enabled)
}

/// Rejects a listener count the fixed core field of a wire pid cannot address.
pub fn check_cancel_core_cnt(server_cnt: usize) -> Result<()> {
  if server_cnt > PID_CORE_CNT {
    return Err(Error::Server(format!(
      "{server_cnt} listeners exceed the {PID_CORE_CNT} pid core field"
    )));
  }
  Ok(())
}

/// Cancel-inbox layout of the whole topology.
pub(super) struct CancelPlan {
  /// Shared router installed on every PostgreSQL listener.
  pub(super) hub: CancelHub,
  /// One inbox per listener instance, taken when its worker claims it.
  pub(super) port_li: Vec<Option<CancelPort>>,
  /// Configured worker core count.
  pub(super) worker_cnt: usize,
  /// Whether PostgreSQL listeners are enabled.
  pub(super) pg_enabled: bool,
  /// Whether a dedicated TLS listener exists.
  pub(super) tls_enabled: bool,
  /// Whether the first worker owns a local socket.
  pub(super) uds_enabled: bool,
}

impl CancelPlan {
  /// Assigns non-overlapping cancel inboxes to one worker's listeners.
  pub(super) fn for_worker(&mut self, local: usize) -> WorkerCancel {
    if !self.pg_enabled {
      return WorkerCancel { plain: None, tls: None, uds: None, hub: None };
    }
    let hub = self.hub.clone();
    let mk = |port| CancelCfg { hub: hub.clone(), port: Some(port), core: 0 };
    let plain = self.take_port(local).map(|port| CancelCfg { core: local, ..mk(port) });
    let tls = self.tls_enabled.then(|| {
      let idx = self.worker_cnt + local;
      self.take_port(idx).map(|port| CancelCfg { core: idx, ..mk(port) })
    }).flatten();
    let uds = (self.uds_enabled && local == 0).then(|| {
      let idx = self.worker_cnt * (1 + usize::from(self.tls_enabled));
      self.take_port(idx).map(|port| CancelCfg { core: idx, ..mk(port) })
    }).flatten();
    WorkerCancel { plain, tls, uds, hub: Some(hub) }
  }

  fn take_port(&mut self, idx: usize) -> Option<CancelPort> {
    self.port_li.get_mut(idx).and_then(Option::take)
  }
}

/// Converts generic runtime config into `anydb_pg_engine::AnyDbConfig`.
pub(super) fn pg_engine_cfg(src: &anydb_runtime::AnyDbConfig) -> PgAnyDbConfig {
  PgAnyDbConfig {
    data_dir: src.data_dir.clone(), peer_endpoint_li: src.peer_endpoint_li.clone(),
    keyspace: src.keyspace.clone(), auto_create_keyspace: src.auto_create_keyspace,
    node_id: src.node_id, worker_core_cnt: src.worker_core_cnt, pin_cpu_li: src.pin_cpu_li.clone(),
    work_mem: src.work_mem, ime_preferred: src.ime_preferred, paging_min: src.paging_min, paging_max: src.paging_max,
    enable_rc_check_ts: src.enable_rc_check_ts, resource_group_external: src.resource_group_external.clone(),
    resource_group_oltp_high: src.resource_group_oltp_high.clone(), resource_group_olap_batch: src.resource_group_olap_batch.clone(),
    resource_group_throttled: src.resource_group_throttled.clone(), resource_group_internal: src.resource_group_internal.clone(),
    resource_group_internal_bg: src.resource_group_internal_bg.clone(),
    backoff_cfg: PgRetryCfg { base_delay: src.backoff_cfg.base_delay, max_delay: src.backoff_cfg.max_delay, max_attempt: src.backoff_cfg.max_attempt, jitter_pct: src.backoff_cfg.jitter_pct },
    default_org_timeout: src.default_org_timeout, autoid: src.autoid, on_conflict_defer_autoid: src.on_conflict_defer_autoid,
    tls_mode: src.tls_mode, tls_cert: src.tls_cert.clone(), tls_key: src.tls_key.clone(),
    plain_listen: src.plain_listen, tls_listen: src.tls_listen,
    usage_flush_interval_ms: src.usage_flush_interval_ms, usage_hourly_retention_day: src.usage_hourly_retention_day,
  }
}

/// Boots per-core object, witness, and KV storage for SQL cores (`P02` + `IF43` + `IF87`).
pub(super) async fn boot_pg_core_backend(
  cfg: &DaemonCfg, roles: ResolvedRoles, node_id: u32, core_idx: usize, mesh: &KvNodeMesh, stop: &Shutdown,
) -> Result<(NodeKvBackend, Vec<ListenerHandle>)> {
  let (node_obj, mut handle_li) = node::boot_node_obj(cfg, roles, core_idx, stop).await?;
  #[cfg(feature = "role-consensus")]
  if let Some(witness_handle) =
    node::boot_node_witness_with_relay(cfg, roles, node_id, core_idx, Some(mesh.witness.clone()), stop).await?
  {
    handle_li.push(witness_handle);
  }
  let (kv_opt, kv_handles) = node::boot_node_kv_with_mesh(
    cfg, roles,
    NodeKvBootOpts { node_id, core_idx, obj: node_obj.clone(), mesh: Some(mesh.clone()) },
    stop,
  ).await?;
  handle_li.extend(kv_handles);
  let kv_backend = kv_opt.ok_or_else(|| {
    if stop.hit() { Error::Server(String::from("kv backend boot aborted on stop")) }
    else { Error::Invalid(String::from("SQL engine requires configured local role-kv/data_dir or remote kv_peer_li")) }
  })?;
  Ok((kv_backend.with_obj(node_obj).with_commit_wake(Rc::new(Notify::new())), handle_li))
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
  let raw_dev_cache = snapshot_raw_dev_cache();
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
  let _reexec_guard = UnpinnedReexecGuard::spawn()?;
  let reexec_client = _reexec_guard.client()?;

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
  let io_cfg = node::core_io_ctx_cfg_for_core(&cfg, 0, total_cores, roles);

  let pg_enabled = cfg
    .engine_cfg(EngineId::PG)
    .is_some_and(|cfg| cfg.enabled);
  let tls_enabled = pg_enabled
    && cfg
      .engine_cfg(EngineId::PG)
      .and_then(|cfg| cfg.tls_listen)
      .is_some();
  let (uds_enabled, seed_catalog) = (pg_enabled && cfg.uds_path().is_some(), cfg.admin_uds.is_none());
  let server_cnt = cancel_server_cnt(worker_cnt, pg_enabled, tls_enabled, uds_enabled);
  check_cancel_core_cnt(server_cnt)?;
  let (hub, port_li) = CancelHub::new(server_cnt.max(1)).map_err(|err| Error::Server(err.to_string()))?;
  let kv_mesh = KvNodeMesh::new(total_cores, cfg.node.shard_count.unwrap_or(total_cores as u32));
  let witness_ctrl_tx = (roles.consensus || roles.kv).then(|| kv_mesh.witness_ctrl_tx());
  let mut plan = CancelPlan {
    hub,
    port_li: port_li.into_iter().map(Some).collect(),
    worker_cnt,
    pg_enabled,
    tls_enabled,
    uds_enabled,
  };
  let mut cancel_recv_li = Vec::with_capacity(worker_cnt);
  for local in 0..worker_cnt {
    let (tx, rx) = mpmc::one_async::<WorkerCancel>();
    tx.try_send(plan.for_worker(local))
      .map_err(|_| Error::Server(String::from("cancel inbox routing failed")))?;
    cancel_recv_li.push(rx);
  }
  let mut peer_db_mailboxes = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    peer_db_mailboxes.push(mpmc::bounded_async::<PeerDbReq>(64));
  }
  let mut peer_db_slot_li = Vec::with_capacity(worker_cnt);
  for local in 0..worker_cnt {
    let peer_tx_li = peer_db_mailboxes
      .iter()
      .enumerate()
      .filter(|(idx, _)| *idx != local)
      .map(|(_, (tx, _))| tx.clone())
      .collect();
    let my_rx = peer_db_mailboxes[local].1.clone();
    let (slot_tx, slot_rx) = mpmc::one_async::<PeerDbBus>();
    slot_tx
      .try_send(PeerDbBus { peer_tx_li, my_rx })
      .map_err(|_| Error::Server(String::from("peer database bus routing failed")))?;
    peer_db_slot_li.push(slot_rx);
  }
  // Allocate one StopRx per physical core (core 0 Infra + SQL workers 1..=worker_cnt)
  // so each core consumes its stop bridge at most once.
  let (stop_tx_li, stop_rx_raw) = stop_bus(total_cores);
  let mut stop_rx_slots: Vec<MAsyncRx<mpmc::One<StopRx>>> = Vec::with_capacity(total_cores);
  for rx in stop_rx_raw {
    stop_rx_slots.push(slot_one(rx)?);
  }
  let stop_tx_share = stop_tx_li.clone();
  let (core0_err_tx, core0_err_rx) = mpmc::one_async::<Error>();
  let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(64);
  let (stat_tx, stat_rx) = stat_bus(worker_cnt);

  let sibling_cnt = worker_cnt.saturating_sub(1);
  let mut boot_tx_li = Vec::with_capacity(sibling_cnt);
  let mut boot_rx_slots = Vec::with_capacity(sibling_cnt);
  let mut ready_tx_slots = Vec::with_capacity(sibling_cnt);
  let mut ready_rx_li = Vec::with_capacity(sibling_cnt);
  for _ in 0..sibling_cnt {
    let (tx, rx) = mpmc::one_async::<bool>();
    boot_tx_li.push(tx);
    boot_rx_slots.push(slot_one(rx)?);
    let (r_tx, r_rx) = mpmc::one_async::<bool>();
    ready_tx_slots.push(slot_one(r_tx)?);
    ready_rx_li.push(r_rx);
  }
  let boot_tx_slot = slot_one(boot_tx_li)?;
  let ready_rx_slot = slot_one(ready_rx_li)?;

  let (infra_stop_tx, infra_stop_rx) = mpmc::null_async();
  let (worker_exit_tx, worker_exit_rx) = mpmc::bounded_async::<()>(worker_cnt.max(1));
  let mut worker_exit_slots = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    worker_exit_slots.push(slot_one(worker_exit_tx.clone())?);
  }
  drop(worker_exit_tx);
  let infra_stop_slot = slot_one(infra_stop_tx)?;
  let worker_exit_rx_slot = slot_one(worker_exit_rx)?;

  let boot_cfg = cfg.clone();
  let boot_ext_stop_rx = stop_rx.clone();
  let boot_stop_tx_li = stop_tx_share.clone();
  let boot_raw_cache = raw_dev_cache.clone();
  let boot_mesh = kv_mesh.clone();
  let runtime = TopologyRuntime {
    plugin_set,
    boot: move |e_cfg, core_idx: usize| {
      let d_cfg = boot_cfg.clone();
      let c_rx = stop_rx_slots.get(core_idx).and_then(|s| s.try_recv().ok());
      let e_rx = boot_ext_stop_rx.clone();
      let stop_tx_all = boot_stop_tx_li.clone();
      let core0_err_sender = core0_err_tx.clone();
      let raw_cache = boot_raw_cache.clone();
      let core_mesh = boot_mesh.clone();
      let i_stop_tx = (core_idx == 0).then(|| infra_stop_slot.try_recv().ok()).flatten();
      let w_exit_rx = (core_idx == 0).then(|| worker_exit_rx_slot.try_recv().ok()).flatten();
      let mut w_exit_guard = WorkerExitGuard(
        core_idx.checked_sub(1).and_then(|i| worker_exit_slots.get(i)?.try_recv().ok()),
      );
      async move {
        install_raw_dev_cache(&raw_cache);
        if core_idx != 0 {
          SQL_CORE_BOOT.with(|slot| *slot.borrow_mut() = None);
        }
        let core_stop = Shutdown::new();
        spawn_stop_bridge(core_stop.clone(), c_rx, e_rx);
        if core_idx == 0
          && let (Some(i_stop_tx), Some(w_exit_rx)) = (i_stop_tx, w_exit_rx)
        {
          let coord_stop = core_stop.clone();
          let coord_grace = Duration::from_millis(d_cfg.shutdown_grace_ms).saturating_add(Duration::from_secs(5));
          if try_spawn_local_in(BACKGROUND_GROUP, async move {
            coord_stop.wait().await;
            let mut deadline = pin!(sleep(coord_grace));
            let mut done = 0_usize;
            while done < worker_cnt {
              match select(&mut deadline, w_exit_rx.recv()).await {
                Either::Left(()) | Either::Right(Err(_)) => break,
                Either::Right(Ok(())) => done = done.saturating_add(1),
              }
            }
            if done >= worker_cnt {
              sleep(Duration::from_millis(20)).await;
            }
            drop(i_stop_tx);
          }).is_err() {
            core_stop.trigger();
            send_stop_all(&stop_tx_all);
          }
        }
        let (kv_backend, extra_handles) =
          boot_pg_core_backend(&d_cfg, roles, node_id, core_idx, &core_mesh, &core_stop)
            .await
            .map_err(|err| {
              if !core_stop.hit() { log::error!("anydbd: core {core_idx} backend boot failed: {err}"); }
              core_stop.trigger();
              send_stop_all(&stop_tx_all);
              anydb_pg_engine::Error::Runtime(Box::new(err.to_string()))
            })?;
        let engine_ctx = EngineCtx::from_backend(kv_backend, &e_cfg).inspect_err(|err| {
          if !core_stop.hit() { log::error!("anydbd: core {core_idx} engine init failed: {err}"); }
          core_stop.trigger();
          send_stop_all(&stop_tx_all);
        })?;
        if core_idx == 0 {
          if !extra_handles.is_empty() {
            let (handle_stop, stop_tx_err) = (core_stop.clone(), stop_tx_all.clone());
            if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
              if let Err(err) = await_listener_li(&handle_stop, extra_handles).await {
                handle_stop.trigger();
                let _ = core0_err_sender.try_send(err);
                send_stop_all(&stop_tx_err);
              }
            }) {
              core_stop.trigger();
              send_stop_all(&stop_tx_all);
              return Err(anydb_pg_engine::Error::Runtime(Box::new(format!(
                "failed to spawn infra backend listener watcher: {err}"
              ))));
            }
          }
        } else {
          let w_exit_tx = w_exit_guard.0.take();
          SQL_CORE_BOOT.with(|slot| *slot.borrow_mut() = Some((core_stop, extra_handles, w_exit_tx)));
        }
        Ok(engine_ctx)
      }
    },
  };

  let worker_fn = move |idx: usize, engine: Rc<EngineCtx<NodeKvBackend>>, inv| {
    let worker_cfg = cfg.clone();
    let cancel_recv_li = cancel_recv_li.clone();
    let peer_db_slot_li = peer_db_slot_li.clone();
    let src_tx = src_tx.clone();
    let stat_tx = stat_tx.clone();
    let stat_rx = stat_rx.clone();
    let local_opt = idx.checked_sub(1);
    let (core_boot_tx_li, core_boot_rx, core_ready_tx, core_ready_rx_li, core_reexec) = match local_opt {
      Some(0) => (
        boot_tx_slot.try_recv().unwrap_or_default(), None, None,
        ready_rx_slot.try_recv().unwrap_or_default(), Some(reexec_client.clone()),
      ),
      Some(local) => (
        Vec::new(),
        boot_rx_slots.get(local - 1).and_then(|s| s.try_recv().ok()),
        ready_tx_slots.get(local - 1).and_then(|s| s.try_recv().ok()),
        Vec::new(), None,
      ),
      None => (Vec::new(), None, None, Vec::new(), None),
    };
    let (stop_tx_li, module, witness_ctrl_tx) = (stop_tx_share.clone(), module.clone(), witness_ctrl_tx.clone());
    async move {
      let _ = install_default_share();
      let Some((core_stop, core_extra_handles, w_exit_tx)) = SQL_CORE_BOOT.with(|slot| slot.borrow_mut().take()) else {
        send_stop_all(&stop_tx_li);
        return Err(String::from("SQL worker lifecycle state was not initialized by boot"));
      };
      let _worker_exit_guard = WorkerExitGuard(w_exit_tx);
      let boot = ServerBootstrap::new(&worker_cfg, core_stop, Rc::new(RuntimeMetric::new()))
        .with_worker_cnt(worker_cnt);
      let stop = boot.stop().clone();
      let reload_handle: Option<ReloadHandle> = (idx == 1).then(|| {
        spawn_signal_fanout(stop.clone(), stop_tx_li.clone());
        arm_reload_watcher(
          stop.clone(), stop_tx_li.clone(),
          Duration::from_millis(worker_cfg.shutdown_grace_ms),
          core_reexec, Some(Rc::clone(boot.stat_li())),
        )
      });
      let core_stop_tx_li = stop_tx_li.clone();
      let result = match local_opt {
        Some(local) => {
          pinned(|| async move {
            engine.set_invalidation_tx(src_tx);
            let cancel = cancel_recv_li.get(local).and_then(|rx| rx.try_recv().ok()).ok_or_else(|| {
              Error::Server(String::from("cancel inbox was not routed to this worker core"))
            })?;
            let registry = CancelRegistry::new().map_err(|err| Error::Server(err.to_string()))?;
            engine
              .set_core_id(local)
              .map_err(|err| Error::Server(err.to_string()))?;
            let (net, tls) = if pg_enabled {
              let net = net_cfg(&worker_cfg, engine.node_id_wire())?;
              let tls = tls_listener_cfg(&worker_cfg, &net, engine.node_id_wire())?;
              (Some(net), tls)
            } else {
              (None, None)
            };
            let worker_core_id = u32::try_from(local).unwrap_or(0);
            let auth = auth_of(&engine);
            spawn_lease_renew_task(Rc::new(auth.clone()), "pg", &stop);

            let module_bound = Rc::new(Cell::new(false));
            let mut module = CoreModuleListener::new(module).with_bound_flag(Rc::clone(&module_bound));
            if let Some(rh) = &reload_handle {
              module = module.with_drain_gate(rh.gate().clone());
            }
            let expected_pg_stat_cnt = usize::from(pg_enabled)
              * (1 + usize::from(tls_enabled) + usize::from(uds_enabled && local == 0));

            let boot_gate = if local == 0 {
              let ready = ensure_startup_bootstrap_wait(engine.tenant_plane(), worker_cfg.node.consensus_peer_li.len() > 1, &stop).await?;
              let gate = BootGate::new(ready);
              if let Some(admin_uds_path) = worker_cfg.admin_uds.clone() {
                spawn_admin_uds_task(Rc::clone(engine.tenant_plane()), admin_uds_path, worker_cfg.node_key.clone(), gate.clone(), &stop).await?;
              }
              spawn_bootstrap_poll_watcher(engine.tenant_plane(), &gate, &stop)?;
              gate
            } else {
              let gate = BootGate::new(false);
              let rx = core_boot_rx.ok_or_else(|| {
                Error::Server(String::from("boot gate channel missing for sibling core"))
              })?;
              let gate_share = gate.clone();
              let gate_stop = stop.clone();
              if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
                if matches!(select(gate_stop.wait(), rx.recv()).await, Either::Right(Ok(true))) {
                  gate_share.mark_ready();
                }
              }) {
                stop.trigger();
                return Err(Error::Server(format!(
                  "failed to spawn boot-gate waiter task: {err}"
                )));
              }
              gate
            };

            let scope = Rc::new(ModuleScope::new());
            #[cfg(feature = "worker_workerd")]
            let (deploy_tx, worker_deploy_rx) = if local == 0 && roles.worker {
              let (tx, rx) = deploy_channel();
              (Some(tx), Some(rx))
            } else {
              (None, None)
            };
            #[cfg(not(feature = "worker_workerd"))]
            let (deploy_tx, worker_deploy_rx) = (None, None);

            if local == 0 {
              let mut admin_state = AdminState::new(
                boot.snapshot(engine.node_id_wire(), 1),
                None,
                None,
                Some(stat_rx),
              )
              .with_boot_ready(boot_gate.ready_flag());
              if let Some(tx) = deploy_tx {
                admin_state = admin_state.with_deploy(tx);
              }
              if let Some(wtx) = witness_ctrl_tx {
                admin_state = admin_state.with_witness(wtx);
              }
              boot.spawn_admin(worker_cfg.admin_listen, admin_state);

              let gate_share = boot_gate.clone();
              let gate_stop = stop.clone();
              let gate_failure = boot.failure_handle();
              let gate_stat_li = Rc::clone(boot.stat_li());
              let gate_bound = Rc::clone(&module_bound);
              let gate_cfg = worker_cfg.clone();
              #[cfg(any(feature = "role-compact", feature = "role-s3"))]
              let gate_obj = engine.backend.obj();
              #[cfg(feature = "role-s3")]
              let gate_kv = engine.backend.clone();
              let boot_relay_fut = async move {
                let initialized = gate_share.wait_ready(&gate_stop).await;
                for tx in core_boot_tx_li {
                  let _ = tx.try_send(initialized);
                }
                if !initialized {
                  return;
                }
                #[cfg(any(feature = "role-compact", feature = "role-s3"))]
                let mut bg_handles = Vec::new();
                #[cfg(not(any(feature = "role-compact", feature = "role-s3")))]
                let bg_handles: Vec<ListenerHandle> = Vec::new();
                #[cfg(feature = "role-compact")]
                match node::spawn_compact_worker(&gate_cfg, roles, 0, gate_obj.clone(), &gate_stop)
                {
                  Ok(Some(compact_handle)) => bg_handles.push(compact_handle),
                  Ok(None) => {}
                  Err(err) => {
                    let mut slot = gate_failure.borrow_mut();
                    if slot.is_none() {
                      *slot = Some(err);
                    }
                    gate_stop.trigger();
                    return;
                  }
                }
                #[cfg(feature = "role-s3")]
                match node::spawn_s3_gateway(&gate_cfg, roles, 0, Some(&gate_kv), gate_obj, &gate_stop) {
                  Ok(s3_li) => bg_handles.extend(s3_li),
                  Err(err) => {
                    let mut slot = gate_failure.borrow_mut();
                    if slot.is_none() {
                      *slot = Some(err);
                    }
                    gate_stop.trigger();
                    return;
                  }
                }
                #[cfg(not(any(feature = "role-compact", feature = "role-s3")))]
                let _ = &gate_cfg;

                let local_bound = wait_local_listeners_bound(
                  &gate_stop, &gate_share, &gate_bound, &gate_stat_li, expected_pg_stat_cnt,
                ).await;
                let mut all_ready = local_bound && !gate_stop.hit();
                for rx in core_ready_rx_li {
                  if !matches!(select(gate_stop.wait(), rx.recv()).await, Either::Right(Ok(true))) {
                    all_ready = false;
                    break;
                  }
                }
                if all_ready && !gate_stop.hit() && let Some(rh) = reload_handle {
                  let _ = rh.mark_ready("ready");
                }
                if !bg_handles.is_empty() && let Err(err) = await_listener_li(&gate_stop, bg_handles).await {
                  let mut slot = gate_failure.borrow_mut();
                  if slot.is_none() {
                    *slot = Some(err);
                  }
                  gate_stop.trigger();
                }
              };
              if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, boot_relay_fut) {
                stop.trigger();
                return Err(Error::Server(format!("failed to spawn boot-gate relay task: {err}")));
              }
            } else {
              drop(stat_rx);
              let (r_stop, r_gate, r_bound, r_stat, r_tx) = (
                stop.clone(), boot_gate.clone(), Rc::clone(&module_bound),
                Rc::clone(boot.stat_li()), core_ready_tx,
              );
              if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
                if wait_local_listeners_bound(&r_stop, &r_gate, &r_bound, &r_stat, expected_pg_stat_cnt).await
                  && let Some(tx) = r_tx
                {
                  let _ = tx.try_send(true);
                }
              }) {
                stop.trigger();
                return Err(Error::Server(format!("failed to spawn listener readiness notifier: {err}")));
              }
            }
            spawn_stat_reporter(local + 1, boot.metric(), boot.stat_li(), stat_tx, &stop);
            let stop_engine = Rc::clone(&engine);
            #[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
            let node_obj = engine.backend.obj();
            #[cfg(not(any(feature = "role-obj", feature = "role-kv", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send")))]
            let _ = &engine.backend;
            #[cfg(feature = "worker_workerd")]
            let commit_wake = engine.backend.commit_wake();
            let extra_handle_watch = if core_extra_handles.is_empty() {
              None
            } else {
              let e_stop = stop.clone();
              Some(try_spawn_local_in(BACKGROUND_GROUP, async move {
                await_listener_li(&e_stop, core_extra_handles).await
              }).map_err(|err| {
                stop.trigger();
                Error::Server(format!("failed to spawn backend listener watcher: {err}"))
              })?)
            };
            let worker_res = pinned(|| {
              serve_worker(WorkerCtx {
                cfg: worker_cfg, engine, auth, worker_core_id, net_cfg: net, tls_cfg: tls,
                cancel, registry, scope: Rc::clone(&scope), notify: true, stop: stop.clone(),
                stat_li: Rc::clone(boot.stat_li()), inv: Some(inv),
                peer_db: peer_db_slot_li.get(local).and_then(|rx| rx.try_recv().ok()),
                is_first: local == 0, stop_auth_on_exit: true,
                opener: |engine| Ok(KvOpener::<_>::new(engine)),
                hook: |engine| EmbedClusterHook::new(engine),
                module, deploy_rx: worker_deploy_rx,
                #[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
                obj: node_obj,
                #[cfg(feature = "worker_workerd")]
                commit_wake,
                roles, boot_gate,
              })
            }).await;
            let result = match (worker_res, extra_handle_watch) {
              (Err(err), Some(watch)) => { stop.trigger(); let _ = watch.await; Err(err) }
              (Err(err), None) => Err(err),
              (Ok(()), Some(watch)) => watch.await.unwrap_or_else(|err| Err(Error::Server(err.to_string()))),
              (Ok(()), None) => Ok(()),
            };
            stop_engine.stop_all_subscription();
            if local == 0 {
              boot.drain_under_grace(Vec::new()).await;
            }
            finalize_core_outcome(&boot, result, &core_stop_tx_li)
          })
          .await
        }
        None => Err(Error::Server(String::from("invalid SQL worker core index"))),
      };
      if result.is_err() {
        for tx in &stop_tx_li {
          if tx.try_send(()).is_err() {
            log::warn!("anydbd: a worker stop bus rejected the shutdown notice");
          }
        }
      }
      result.map_err(|err| err.to_string())
    }
  };

  let boot_li = match (topo, cpu_li) {
    (Some(topo), Some(cpu_li)) => run_topology_with_resolved_io_seeded::<
      NodeKvBackend, BackgroundCdcFeed, _, _, _, _,
    >(engine_cfg, (&topo, &cpu_li, io_cfg, seed_catalog), runtime, &infra_stop_rx, &src_rx, worker_fn),
    _ => run_topology_unpinned_with_boot_io_seeded::<NodeKvBackend, BackgroundCdcFeed, _, _, _, _>(
      engine_cfg, (io_cfg, seed_catalog), runtime, &infra_stop_rx, &src_rx, worker_fn,
    ),
  }
  .map_err(|err| Error::Server(err.to_string()))?;
  if let Ok(err) = core0_err_rx.try_recv() {
    return Err(err);
  }
  log::info!("anydbd: topology booted on {} cores", boot_li.len());
  Ok(())
}
