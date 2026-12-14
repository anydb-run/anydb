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

#[cfg(not(feature = "pg"))]
use anydb::RuntimeMetric;
use anydb::{module_li, runtime::unique_node_id};
use anydb_base::EngineKind;
use anydb_net::{CoreStat as ServerStat, PID_NODE_MASK, Shutdown};
#[cfg(feature = "oracle")]
use anydb_net::{ListenerCfg, NetConn, NetListener};
#[cfg(any(feature = "mariadb", feature = "valkey", feature = "oracle"))]
use anydb_net::{TlsAcceptorSlot, TlsSource};
#[cfg(all(feature = "valkey", not(feature = "pg")))]
use anydb_usage::UsageReceiver;
#[cfg(feature = "valkey")]
use anydb_valkey_server::ValkeyWakeMesh;
#[cfg(feature = "oracle")]
use hio::buf::{AsyncWriteRent, WriteRentExt};
#[cfg(feature = "oracle")]
use hio::current_net_core;
#[cfg(any(feature = "oracle", not(feature = "pg")))]
use hio::spawn_local;
#[cfg(feature = "oracle")]
use hio::{Either, select};
#[cfg(not(feature = "pg"))]
use hio::{
  chan::{MAsyncRx, mpmc},
  topo::Placement,
};

#[cfg(not(feature = "pg"))]
use crate::admin::http::AdminState;
#[cfg(any(feature = "mariadb", feature = "valkey"))]
use crate::config::EngineCfg;
#[cfg(feature = "oracle")]
use crate::net_tune::listener_cfg;
#[cfg(all(feature = "valkey", not(feature = "pg")))]
use crate::server::mesh::{placed_core_cnt, resolve_wake_mesh, ring_li};
#[cfg(all(feature = "valkey", not(feature = "pg")))]
use crate::server::usage::{
  module_usage_ring, open_module_usage_persist_ring, spawn_usage_persist_task,
};
#[cfg(not(feature = "pg"))]
use crate::server::{
  bootstrap::{
    ServerBootstrap, await_listener_li, finalize_core_outcome, finish_serve, spawn_signal_fanout,
    spawn_stop_bridge, stat_bus, stop_bus,
  },
  stat::spawn_stat_reporter,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::{bootstrap::ListenerHandle, scope::ModuleScope},
};

#[cfg(feature = "mariadb")]
#[path = "mariadb.rs"]
mod mariadb;

#[cfg(any(feature = "valkey", feature = "mariadb"))]
#[path = "credential.rs"]
mod credential;

#[cfg(feature = "valkey")]
#[path = "valkey/mod.rs"]
mod valkey;
#[cfg(feature = "valkey")]
pub use valkey::gc_pace_until;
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
  /// Cross-core Valkey wake mesh resolved by the topology launcher.
  ///
  /// A pinned multi-core topology hands every worker its completed mesh, so
  /// enabling PostgreSQL no longer silences the Valkey fan-out. A single
  /// event-loop assembly has no sibling core and passes `None`.
  #[cfg(feature = "valkey")]
  pub wake_mesh: Option<ValkeyWakeMesh>,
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
      #[cfg(feature = "valkey")]
      wake_mesh: ctx.wake_mesh,
    })
  }
}

/// Number of per-engine lease slots reserved for one worker core.
const LEASE_SLOT_CNT: u32 = 4;

/// Cluster node identifier stamped into durable quota slices.
///
/// The node identity is the full 32-bit value. Only its low
/// [`PID_NODE_BITS`](anydb_net::PID_NODE_BITS) are projected into the cancel
/// pid field, so an explicit `node_id` wins as long as that projection is
/// non-zero. Without an explicit value one CSPRNG id is sampled, which keeps
/// independent containers from all resolving to the same pid.
///
/// # Errors
///
/// Returns [`Error::Invalid`] when the configured id is zero or its pid
/// projection is zero, or the runtime failure of the random sampler.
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

/// Length of one TNS packet header.
#[cfg(feature = "oracle")]
const TNS_HEADER_LEN: usize = 8;
/// TNS packet kind of a handshake refusal.
#[cfg(feature = "oracle")]
const TNS_REFUSE: u8 = 4;
/// Reason carried by every refused Oracle handshake.
#[cfg(feature = "oracle")]
const ORACLE_REFUSE_REASON: &[u8] =
  b"ORA-03001: Oracle wire protocol is not implemented in this build";
/// Total length of the fixed refusal packet.
#[cfg(feature = "oracle")]
const ORACLE_REFUSE_LEN: u16 = (TNS_HEADER_LEN + ORACLE_REFUSE_REASON.len()) as u16;

/// Encodes one checksum-free TNS `REFUSE` packet with the unsupported reason.
///
/// Oracle clients report the reason as a connection error, so the reserved
/// port names the missing wire server instead of dropping the socket.
#[cfg(feature = "oracle")]
const fn oracle_refuse_frame() -> [u8; ORACLE_REFUSE_LEN as usize] {
  let mut frame = [0_u8; ORACLE_REFUSE_LEN as usize];
  let len = ORACLE_REFUSE_LEN.to_be_bytes();
  frame[0] = len[0];
  frame[1] = len[1];
  frame[4] = TNS_REFUSE;
  let mut idx = 0;
  while idx < ORACLE_REFUSE_REASON.len() {
    frame[TNS_HEADER_LEN + idx] = ORACLE_REFUSE_REASON[idx];
    idx += 1;
  }
  frame
}

/// Refusal packet every Oracle placeholder connection receives.
#[cfg(feature = "oracle")]
static ORACLE_REFUSE_FRAME: [u8; ORACLE_REFUSE_LEN as usize] = oracle_refuse_frame();

/// Answers one placeholder connection with an explicit unsupported error.
///
/// Oracle wire support is not available in this build, so the reserved port
/// returns the protocol-level refusal and closes the socket. An explicit
/// `shutdown` makes the rejection observable and releases the descriptor
/// without waiting for the allocator.
#[cfg(feature = "oracle")]
async fn reject_placeholder_conn(mut conn: NetConn) {
  if let Err(err) = conn.io.write_all(&ORACLE_REFUSE_FRAME[..]).await.0 {
    log::debug!("anydbd: oracle placeholder write failed: {err}");
  }
  if let Err(err) = AsyncWriteRent::shutdown(&mut conn.io).await {
    log::debug!("anydbd: oracle placeholder close failed: {err}");
  }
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
        Either::Left(Ok(conn)) => reject_placeholder_conn(conn).await,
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
        Either::Left(Ok(conn)) => reject_placeholder_conn(conn).await,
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
    #[cfg(feature = "valkey")]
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
  #[cfg(feature = "valkey")]
  wake_mesh: Option<ValkeyWakeMesh>,
}

/// Binds one `SO_REUSEPORT` listener per enabled engine and serves them until
/// `stop` becomes hit.
#[cfg(not(feature = "pg"))]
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
#[cfg(not(feature = "pg"))]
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
  let (_, usage_rollup) = open_module_usage_persist_ring(&cfg, &scope, node_id, &stop);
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
        // Every worker of this assembly shares one event loop, so there is no
        // sibling core to fan a wake out to.
        #[cfg(feature = "valkey")]
        wake_mesh: None,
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
#[cfg(not(feature = "pg"))]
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
  let core_cnt = placed_core_cnt(worker_cnt, &cfg.engine.pin_cpu_li)?;
  // One bounded rendezvous ring per worker core. The rings are moved into the
  // `run_each` closure and cloned per invocation; a shared borrow of a leaked
  // vector would keep them alive past shutdown.
  #[cfg(feature = "valkey")]
  let wake_pair_li = ring_li(core_cnt);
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
    #[cfg(feature = "valkey")]
    let wake_pair_li = wake_pair_li.clone();
    async move {
      let boot = ServerBootstrap::new(&worker_cfg, Shutdown::new(), Rc::new(RuntimeMetric::new()));
      let scope = Rc::new(ModuleScope::new());
      #[cfg(feature = "valkey")]
      scope.set_module_usage(core_usage_sender);
      let stop = boot.stop().clone();
      // Bridge the external stop and the internal bus before the rendezvous,
      // so a shutdown during startup interrupts the peer wait.
      spawn_stop_bridge(stop.clone(), my_rx, external_rx);
      #[cfg(feature = "valkey")]
      let wake_mesh = if core_cnt > 1 {
        Some(
          resolve_wake_mesh(
            ctx.local_wake(),
            ctx.core_idx,
            core_cnt,
            &wake_pair_li,
            &stop,
          )
          .await
          .map_err(|err| err.to_string())?,
        )
      } else {
        None
      };
      if ctx.core_idx == 0 {
        spawn_signal_fanout(stop.clone(), signal_tx_li.clone());
        #[cfg(feature = "valkey")]
        let usage_rollup = {
          let receiver = usage_recv_rx
            .try_recv()
            .map_err(|_| String::from("usage receiver was not routed to the admin core"))?;
          Some(spawn_usage_persist_task(
            &worker_cfg,
            Rc::clone(&scope),
            receiver,
            node_id,
            &stop,
          ))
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
        #[cfg(feature = "valkey")]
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
