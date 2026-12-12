//! Non-PostgreSQL engine listener assembly.
//!
//! Every engine enabled by Cargo features binds its own [`NetListener`] on its
//! [`EngineModuleDesc::default_port`], and all enabled protocols share one `hio`
//! event loop. MariaDB and Valkey run their own server crates over a shared
//! [`ModuleScope`]; Oracle keeps a placeholder listener until its wire server
//! lands, and an engine whose listener is missing fails the boot explicitly.

#[cfg(feature = "oracle")]
use core::net::SocketAddr;
use core::{cell::RefCell, future::Future};
use std::rc::Rc;

use anydb::{RuntimeMetric, module_li, runtime::unique_node_id};
use anydb_base::EngineKind;
use anydb_net::{CoreStat as ServerStat, PID_NODE_MASK, Shutdown};
#[cfg(feature = "oracle")]
use anydb_net::{ListenerCfg, NetListener};
#[cfg(any(feature = "mariadb", feature = "valkey", feature = "oracle"))]
use anydb_net::{TlsAcceptorSlot, TlsSource};
#[cfg(feature = "valkey")]
use anydb_usage::UsageReceiver;
#[cfg(feature = "valkey")]
use anydb_valkey_server::{ValkeyWakeMesh, ValkeyWakePeer};
#[cfg(feature = "oracle")]
use hio::{Either, current_net_core, select};
#[cfg(feature = "valkey")]
use hio::{chan::MAsyncTx, topo::allowed_cpu_li};
use hio::{
  chan::{MAsyncRx, mpmc},
  spawn_local,
  topo::Placement,
};

/// One wake-handle rendezvous ring: sender half and receiver half.
#[cfg(feature = "valkey")]
type WakePeerPair = (
  MAsyncTx<mpmc::Ring<ValkeyWakePeer>>,
  MAsyncRx<mpmc::Ring<ValkeyWakePeer>>,
);

#[cfg(any(feature = "mariadb", feature = "valkey"))]
use crate::config::EngineCfg;
#[cfg(feature = "oracle")]
use crate::net_tune::listener_cfg;
#[cfg(feature = "valkey")]
use crate::server::usage::{module_usage_ring, open_module_usage_ring, spawn_usage_rollup_task};
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    bootstrap::{
      ListenerHandle, ServerBootstrap, await_listener_li, finalize_core_outcome, finish_serve,
      spawn_signal_fanout, spawn_stop_bridge, stat_bus, stop_bus,
    },
    scope::ModuleScope,
    stat::spawn_stat_reporter,
  },
};

#[cfg(feature = "mariadb")]
#[path = "mariadb.rs"]
mod mariadb;

#[cfg(feature = "valkey")]
#[path = "valkey.rs"]
mod valkey;
#[cfg(feature = "valkey")]
pub use valkey::valkey_server;

/// Borrowed listener assembly inputs of one engine module.
#[cfg(any(feature = "mariadb", feature = "valkey"))]
pub(crate) struct ModuleCtx<'a> {
  /// Daemon configuration.
  pub(crate) cfg: &'a DaemonCfg,
  /// Listener configuration of this engine.
  pub(crate) engine_cfg: &'a EngineCfg,
  /// Module scope of the event loop.
  pub(crate) scope: &'a ModuleScope,
  /// Cluster node identifier.
  pub(crate) cluster_node_id: u32,
  /// Worker core identifier.
  pub(crate) core_id: u32,
  /// Shutdown latch of this worker core.
  pub(crate) stop: &'a Shutdown,
  /// Per-listener connection counters.
  pub(crate) stat_li: &'a Rc<RefCell<Vec<ServerStat>>>,
  /// Cross-core Valkey wake mesh resolved by the topology launcher.
  #[cfg(feature = "valkey")]
  pub(crate) wake_mesh: Option<ValkeyWakeMesh>,
}

/// Per-core wake input passed from the topology launcher to the listeners.
#[cfg(feature = "valkey")]
type WakeMeshSlot = Option<ValkeyWakeMesh>;
/// Single-core assembly has no sibling cores to fan out to.
#[cfg(not(feature = "valkey"))]
type WakeMeshSlot = ();

/// Borrowed core state shared by every module listener of one worker.
pub struct ModuleCoreCtx<'a> {
  /// Daemon configuration.
  pub cfg: &'a DaemonCfg,
  /// Module scope of this event loop.
  pub scope: &'a ModuleScope,
  /// Cluster node identifier.
  pub node_id: u32,
  /// Zero-based worker core index.
  pub core_id: u32,
  /// Shutdown latch of this worker core.
  pub stop: &'a Shutdown,
  /// Per-listener connection counters.
  pub stat_li: &'a Rc<RefCell<Vec<ServerStat>>>,
}

/// Spawns the listeners of every non-PostgreSQL engine enabled in a build.
///
/// The daemon implements this with its real cluster adapters, while a
/// development binary replaces the storage plane without touching the shared
/// lifecycle. The future completes with the listeners bound by one worker
/// core, so the caller can drain them with the rest of that core.
pub trait ModuleListener {
  /// Binds the module listeners of one worker core.
  fn spawn_li<'a>(
    &'a self,
    ctx: ModuleCoreCtx<'a>,
  ) -> impl Future<Output = Result<Vec<ListenerHandle>>> + 'a;
}

/// Production module listener assembly over the configured PD/TiKV cluster.
#[derive(Debug, Clone, Copy, Default)]
pub struct RealModuleListener;

impl ModuleListener for RealModuleListener {
  fn spawn_li<'a>(
    &'a self,
    ctx: ModuleCoreCtx<'a>,
  ) -> impl Future<Output = Result<Vec<ListenerHandle>>> + 'a {
    spawn_module_listener_li(ServeCoreCtx {
      cfg: ctx.cfg,
      scope: ctx.scope,
      node_id: ctx.node_id,
      core_id: ctx.core_id,
      stop: ctx.stop,
      stat_li: ctx.stat_li,
      wake_mesh: WakeMeshSlot::default(),
    })
  }
}

/// Number of per-engine lease slots reserved for one worker core.
const LEASE_SLOT_CNT: u32 = 4;

/// Cluster node identifier stamped into durable quota slices.
///
/// An explicit `node_id` wins but must stay inside the twelve-bit pid node
/// field, so a misconfigured daemon fails at boot instead of colliding on a
/// truncated identity. Without an explicit value one CSPRNG id is sampled,
/// which keeps independent containers from all resolving to the same pid.
///
/// # Errors
///
/// Returns [`Error::Invalid`] when the configured id falls outside
/// `1..=PID_NODE_MASK`, or the runtime failure of the random sampler.
pub fn cluster_node_id(cfg: &DaemonCfg) -> Result<u32> {
  match cfg.engine.node_id {
    Some(node_id) if (1..=PID_NODE_MASK).contains(&node_id) => Ok(node_id),
    Some(node_id) => Err(Error::Invalid(format!(
      "node-id {node_id} must be inside 1..={PID_NODE_MASK}"
    ))),
    None => Ok(unique_node_id()?),
  }
}

/// Encodes one worker core and engine into a process-unique lease slot.
///
/// Each engine of a core owns a fixed slot, so the encoded value feeds
/// `worker_node_id` with a distinct low half per engine. A multi-engine or
/// multi-core daemon therefore never shares one `SYS_CONN_LEASE` slice key
/// between two listeners.
///
/// # Errors
///
/// Returns [`Error::Invalid`] when `core_id * LEASE_SLOT_CNT` overflows.
pub fn lease_core_id(core_id: u32, engine: EngineKind) -> Result<u32> {
  core_id
    .checked_mul(LEASE_SLOT_CNT)
    .and_then(|base| base.checked_add(engine as u32))
    .ok_or_else(|| {
      Error::Invalid(String::from(
        "worker core id overflows the connection lease slot space",
      ))
    })
}

/// Reports an engine whose listener is missing from this build.
#[cfg(not(all(feature = "mariadb", feature = "valkey", feature = "oracle")))]
fn unwired(kind: EngineKind) -> Error {
  Error::Invalid(format!(
    "{} listener is not wired in this build",
    kind.as_str()
  ))
}

/// Binds one placeholder listener on its protocol port.
///
/// An engine without a wire server keeps its port reserved so clients fail
/// with a connection reset instead of a refused connection.
#[cfg(feature = "oracle")]
pub fn spawn_placeholder_listener(addr: SocketAddr, stop: &Shutdown) -> Result<ListenerHandle> {
  spawn_plain_listener(addr, listener_cfg(), stop)
}

/// Binds one plaintext placeholder listener with explicit socket tuning.
#[cfg(feature = "oracle")]
fn spawn_plain_listener(
  addr: SocketAddr,
  cfg: ListenerCfg,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, cfg).map_err(Error::Net)?;
  let worker_stop = stop.clone();
  Ok(spawn_local(async move {
    let result = loop {
      match select(listener.accept_plain(), worker_stop.wait()).await {
        Either::Left(Ok(conn)) => drop(conn),
        Either::Left(Err(err)) => break Err(Error::Net(err)),
        Either::Right(()) => break Ok(()),
      }
    };
    if result.is_err() {
      worker_stop.trigger();
    }
    result
  }))
}

/// Binds one dedicated TLS placeholder listener.
#[cfg(feature = "oracle")]
pub fn spawn_placeholder_tls_listener(
  addr: SocketAddr,
  slot: TlsAcceptorSlot,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let worker_stop = stop.clone();
  Ok(spawn_local(async move {
    let result = loop {
      match select(listener.accept_tls(&slot), worker_stop.wait()).await {
        Either::Left(Ok(conn)) => drop(conn),
        Either::Left(Err(err)) => break Err(Error::Net(err)),
        Either::Right(()) => break Ok(()),
      }
    };
    if result.is_err() {
      worker_stop.trigger();
    }
    result
  }))
}

/// Builds the certificate source shared by every enabled engine.
#[cfg(any(feature = "mariadb", feature = "valkey", feature = "oracle"))]
fn tls_source(cfg: &DaemonCfg) -> Result<TlsSource> {
  match (&cfg.engine.tls_cert, &cfg.engine.tls_key) {
    (Some(cert), Some(key)) => Ok(TlsSource::pem(
      cert.to_string_lossy().into_owned(),
      key.to_string_lossy().into_owned(),
    )),
    _ => Err(Error::Invalid(String::from(
      "a TLS listener requires tls_cert and tls_key",
    ))),
  }
}

/// Returns the acceptor slot shared by every TLS listener of this scope.
///
/// The certificate material is identical across engines, so the SIGHUP reload
/// watch is armed exactly once per scope and released with it.
#[cfg(any(feature = "mariadb", feature = "valkey", feature = "oracle"))]
pub fn tls_acceptor(cfg: &DaemonCfg, scope: &ModuleScope) -> Result<TlsAcceptorSlot> {
  let mut slot = scope.tls_slot.borrow_mut();
  if let Some(slot) = slot.as_ref() {
    return Ok(slot.clone());
  }
  let acceptor = TlsAcceptorSlot::new(tls_source(cfg)?).map_err(Error::Net)?;
  if let Err(err) = acceptor.arm_reload() {
    log::warn!("anydbd: TLS hot reload is unavailable: {err}");
  }
  *slot = Some(acceptor.clone());
  Ok(acceptor)
}

/// Binds one listener per enabled engine module, skipping the PostgreSQL module
/// because its wire server owns that port.
pub(crate) async fn spawn_module_listener_li(ctx: ServeCoreCtx<'_>) -> Result<Vec<ListenerHandle>> {
  let ServeCoreCtx {
    cfg,
    scope,
    node_id: cluster_node_id,
    core_id,
    stop,
    stat_li,
    wake_mesh: _wake_mesh,
  } = ctx;
  #[cfg(not(any(feature = "mariadb", feature = "valkey")))]
  {
    let _ = cluster_node_id;
    let _ = core_id;
    let _ = stat_li;
  }
  #[cfg(not(any(feature = "mariadb", feature = "valkey", feature = "oracle")))]
  {
    let _ = scope;
    let _ = stop;
  }
  #[cfg(any(feature = "mariadb", feature = "valkey", feature = "oracle"))]
  let mut handle_li = Vec::new();
  #[cfg(not(any(feature = "mariadb", feature = "valkey", feature = "oracle")))]
  let handle_li = Vec::new();
  #[cfg(feature = "valkey")]
  let mut wake_mesh = _wake_mesh;
  for desc in module_li() {
    if desc.kind == EngineKind::Pg {
      continue;
    }
    let Some(engine_cfg) = cfg.engine_cfg(desc.kind) else {
      continue;
    };
    if !engine_cfg.enabled {
      continue;
    }
    match desc.kind {
      EngineKind::Pg => {}
      EngineKind::MariaDb => {
        #[cfg(feature = "mariadb")]
        {
          let ctx = ModuleCtx {
            cfg,
            engine_cfg,
            scope,
            cluster_node_id,
            core_id,
            stop,
            stat_li,
            #[cfg(feature = "valkey")]
            wake_mesh: None,
          };
          handle_li.extend(mariadb::spawn_listener_li(ctx).await?);
          continue;
        }
        #[cfg(not(feature = "mariadb"))]
        return Err(unwired(desc.kind));
      }
      EngineKind::Valkey => {
        #[cfg(feature = "valkey")]
        {
          let ctx = ModuleCtx {
            cfg,
            engine_cfg,
            scope,
            cluster_node_id,
            core_id,
            stop,
            stat_li,
            wake_mesh: wake_mesh.take(),
          };
          handle_li.extend(valkey::spawn_listener_li(ctx).await?);
          continue;
        }
        #[cfg(not(feature = "valkey"))]
        return Err(unwired(desc.kind));
      }
      EngineKind::Oracle => {
        #[cfg(feature = "oracle")]
        {
          handle_li.push(spawn_placeholder_listener(engine_cfg.plain_listen, stop)?);
          if let Some(addr) = engine_cfg.tls_listen {
            let slot = tls_acceptor(cfg, scope)?;
            handle_li.push(spawn_placeholder_tls_listener(addr, slot, stop)?);
          }
          continue;
        }
        #[cfg(not(feature = "oracle"))]
        return Err(unwired(desc.kind));
      }
    }
  }
  Ok(handle_li)
}

/// Inputs of one worker core's listener assembly.
pub(crate) struct ServeCoreCtx<'a> {
  /// Daemon configuration.
  cfg: &'a DaemonCfg,
  /// Module scope of this event loop.
  scope: &'a ModuleScope,
  /// Cluster node identifier.
  node_id: u32,
  /// Zero-based worker core index.
  core_id: u32,
  /// Shutdown latch of this worker.
  stop: &'a Shutdown,
  /// Per-listener connection counters.
  stat_li: &'a Rc<RefCell<Vec<ServerStat>>>,
  /// Cross-core Valkey wake mesh, when the topology resolved one.
  wake_mesh: WakeMeshSlot,
}

/// Binds one `SO_REUSEPORT` listener per enabled engine and serves them until
/// `stop` becomes hit.
async fn serve_core(ctx: ServeCoreCtx<'_>) -> Result<()> {
  let stop = ctx.stop;
  let handle_li = match spawn_module_listener_li(ctx).await {
    Ok(handle_li) => handle_li,
    Err(err) => {
      stop.trigger();
      return Err(err);
    }
  };
  await_listener_li(stop, handle_li).await
}

/// Serves every enabled engine listener until `stop` becomes hit.
///
/// Each configured worker core gets its own `SO_REUSEPORT` listener per
/// protocol, mirroring the PostgreSQL worker layout. One [`ModuleScope`] is
/// shared by the workers of this single event loop, so the certificate and the
/// Valkey runtime are initialized once and released when the call returns.
pub(crate) async fn serve(cfg: DaemonCfg, stop: Shutdown) -> Result<()> {
  let boot = ServerBootstrap::new(&cfg, stop.clone(), Rc::new(RuntimeMetric::new()));
  // Resolve the node identity once so the admin snapshot and every worker core
  // publish and stamp the same id instead of sampling one per core.
  let node_id = cluster_node_id(&cfg)?;
  // The standalone topology owns its billing plane: the producer is installed
  // on the shared scope before any worker starts, and the admin endpoint mounts
  // the rollup draining it.
  let scope = Rc::new(ModuleScope::new());
  #[cfg(feature = "valkey")]
  let (_, usage_rollup) = open_module_usage_ring(&cfg, &scope, &stop);
  #[cfg(feature = "valkey")]
  let usage_rollup = Some(usage_rollup);
  #[cfg(not(feature = "valkey"))]
  let usage_rollup = None;
  boot.spawn_admin(
    cfg.admin_listen,
    AdminState::new(
      boot.snapshot(node_id, 0),
      Some(Rc::clone(boot.metric())),
      Some(Rc::clone(boot.stat_li())),
      None,
      usage_rollup,
    ),
  );
  let failure = boot.failure_handle();
  let stat_li = Rc::clone(boot.stat_li());
  let mut handle_li = Vec::with_capacity(boot.worker_cnt());
  for core_idx in 0..boot.worker_cnt() {
    let worker_cfg = cfg.clone();
    let worker_stop = stop.clone();
    let worker_failure = Rc::clone(&failure);
    let worker_scope = Rc::clone(&scope);
    let worker_stat = Rc::clone(&stat_li);
    handle_li.push(spawn_local(async move {
      if let Err(err) = serve_core(ServeCoreCtx {
        cfg: &worker_cfg,
        scope: &worker_scope,
        node_id,
        core_id: u32::try_from(core_idx).unwrap_or(0),
        stop: &worker_stop,
        stat_li: &worker_stat,
        wake_mesh: WakeMeshSlot::default(),
      })
      .await
      {
        worker_stop.trigger();
        let mut slot = worker_failure.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
    }));
  }
  boot.drain_under_grace(handle_li).await;
  finish_serve(&boot)
}

/// Boots one pinned worker core per `worker_core_cnt` and serves the enabled
/// engine listeners until `stop_rx` closes or a signal hits.
pub(crate) fn topology_until(cfg: DaemonCfg, stop_rx: MAsyncRx<mpmc::Null>) -> Result<()> {
  let worker_cnt = cfg.engine.worker_core_cnt.max(1);
  // Resolve the node identity once so the admin snapshot and every worker core
  // stamp the same id instead of sampling one per core.
  let node_id = cluster_node_id(&cfg)?;
  let (stop_tx_li, stop_rx_li) = stop_bus(worker_cnt);
  let stop_tx_share = stop_tx_li.clone();
  // Every worker publishes its own runtime metrics to the core that owns the
  // admin endpoint, so `/metrics` aggregates the live topology.
  let (stat_tx, stat_rx) = stat_bus(worker_cnt);
  // Every core of the topology reports into one billing ring whose single
  // consumer travels to the admin core, mirroring the PostgreSQL topology.
  #[cfg(feature = "valkey")]
  let (usage_sender, usage_receiver) = module_usage_ring();
  #[cfg(feature = "valkey")]
  let (usage_recv_tx, usage_recv_rx) = mpmc::bounded_async::<UsageReceiver>(1);
  #[cfg(feature = "valkey")]
  usage_recv_tx.try_send(usage_receiver).map_err(|_| {
    Error::Server(String::from(
      "usage receiver was not routed to the admin core",
    ))
  })?;
  let place = if cfg.engine.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.engine.pin_cpu_li.clone())
  };
  // `run_each` pins the CPU set it selects, which can be smaller than the
  // configured worker count. Resolve the same set here so the wake rendezvous
  // never waits for a worker that will not start.
  #[cfg(feature = "valkey")]
  let core_cnt = {
    let allowed_li =
      allowed_cpu_li().map_err(|err| Error::Server(format!("topology probe failed: {err}")))?;
    if cfg.engine.pin_cpu_li.is_empty() {
      allowed_li.len().min(worker_cnt)
    } else {
      cfg
        .engine
        .pin_cpu_li
        .iter()
        .filter(|cpu| allowed_li.iter().any(|info| info.id == **cpu))
        .count()
        .min(worker_cnt)
    }
  };
  // One bounded rendezvous ring per worker core. Every core publishes its
  // producer handle into the rings of its siblings and then collects one
  // handle per sibling, so the Valkey listeners start with a complete fan-out.
  #[cfg(feature = "valkey")]
  let wake_pair_li: &'static Vec<WakePeerPair> = Box::leak(Box::new(
    (0..core_cnt)
      .map(|_| mpmc::bounded_async::<ValkeyWakePeer>(core_cnt.max(1)))
      .collect(),
  ));
  let outcome_li = hio::run_each(worker_cnt, place, move |ctx| {
    let worker_cfg = cfg.clone();
    let external_rx = stop_rx.clone();
    let my_rx = stop_rx_li.get(ctx.core_idx).cloned();
    let signal_tx_li = stop_tx_share.clone();
    let stat_tx = stat_tx.clone();
    let stat_rx = stat_rx.clone();
    #[cfg(feature = "valkey")]
    let core_usage_sender = usage_sender.clone();
    #[cfg(feature = "valkey")]
    let usage_recv_rx = usage_recv_rx.clone();
    async move {
      let boot = ServerBootstrap::new(&worker_cfg, Shutdown::new(), Rc::new(RuntimeMetric::new()));
      let scope = Rc::new(ModuleScope::new());
      #[cfg(feature = "valkey")]
      scope.set_valkey_usage(core_usage_sender);
      let stop = boot.stop().clone();
      #[cfg(feature = "valkey")]
      let wake_mesh = {
        let mesh = ValkeyWakeMesh::new(ctx.local_wake());
        for (idx, (tx, _)) in wake_pair_li.iter().enumerate() {
          if idx != ctx.core_idx {
            tx.try_send(mesh.peer())
              .map_err(|_| String::from("valkey wake peer ring is full"))?;
          }
        }
        let mut peer_li = Vec::with_capacity(core_cnt.saturating_sub(1));
        for _ in 0..core_cnt.saturating_sub(1) {
          peer_li.push(
            wake_pair_li[ctx.core_idx]
              .1
              .recv()
              .await
              .map_err(|_| String::from("valkey wake peer ring closed"))?,
          );
        }
        Some(mesh.with_peer_li(peer_li))
      };
      #[cfg(not(feature = "valkey"))]
      let wake_mesh = ();
      if ctx.core_idx == 0 {
        spawn_signal_fanout(stop.clone(), signal_tx_li.clone());
        #[cfg(feature = "valkey")]
        let usage_rollup = {
          let receiver = usage_recv_rx
            .try_recv()
            .map_err(|_| String::from("usage receiver was not routed to the admin core"))?;
          Some(spawn_usage_rollup_task(&worker_cfg, receiver, &stop))
        };
        #[cfg(not(feature = "valkey"))]
        let usage_rollup = None;
        boot.spawn_admin(
          worker_cfg.admin_listen,
          AdminState::new(
            // The admin core renders the reports published by every worker,
            // so it needs neither a private metric nor a private stat list.
            boot.snapshot(node_id, 0),
            None,
            None,
            Some(stat_rx),
            usage_rollup,
          ),
        );
      } else {
        drop(stat_rx);
        #[cfg(feature = "valkey")]
        drop(usage_recv_rx);
      }
      spawn_stop_bridge(stop.clone(), my_rx, external_rx);
      spawn_stat_reporter(
        ctx.core_idx + 1,
        boot.metric(),
        boot.stat_li(),
        stat_tx,
        boot.stop(),
      );
      let result = serve_core(ServeCoreCtx {
        cfg: &worker_cfg,
        scope: &scope,
        node_id,
        core_id: u32::try_from(ctx.core_idx).unwrap_or(0),
        stop: &stop,
        stat_li: boot.stat_li(),
        wake_mesh,
      })
      .await;
      finalize_core_outcome(&boot, result, &signal_tx_li).map_err(|err| err.to_string())
    }
  })
  .map_err(|err| Error::Server(format!("topology boot failed: {err}")))?;
  let mut failure = None;
  for outcome in outcome_li {
    if let Err(err) = outcome {
      failure.get_or_insert_with(|| Error::Server(err));
    }
  }
  match failure {
    Some(err) => Err(err),
    None => Ok(()),
  }
}
