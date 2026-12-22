//! Non-PostgreSQL engine listener assembly.

use core::{cell::RefCell, future::Future, num::NonZeroU16, time::Duration};
use std::{env, rc::Rc};

use anydb::module_li;
use anydb_base::EngineKind;
use anydb_net::{PID_NODE_MASK, Shutdown};
use anydb_runtime::{RuntimeMetric, runtime::unique_node_id};
use hio::{net::NetBufPoolCfg, topo::Placement};
use hio_chan::{MAsyncRx, mpmc};
use hio_conn::CoreStat as ServerStat;
use hio_trait::PollMode;

use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  reload::spawn_reload_watcher,
  server::{
    bootstrap::{
      ListenerHandle, ServerBootstrap, await_listener_li, finalize_core_outcome,
      spawn_signal_fanout, spawn_stop_bridge, stat_bus, stop_bus,
    },
    pinned,
    scope::ModuleScope,
    stat::spawn_stat_reporter,
  },
};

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
pub trait ModuleListener {
  /// Binds the module listeners of one worker core.
  fn spawn_li<'a>(
    &'a self,
    ctx: ModuleCoreCtx<'a>,
  ) -> impl Future<Output = Result<Vec<ListenerHandle>>> + 'a;
}

/// Production module listener assembly over the configured cluster runtime.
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
    })
  }
}

/// Number of per-engine lease slots reserved for one worker core.
const LEASE_SLOT_CNT: u32 = 4;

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
fn unwired(kind: EngineKind) -> Error {
  Error::Invalid(format!(
    "{} listener is not wired in this build",
    kind.as_str()
  ))
}

/// Binds one listener per enabled engine module, skipping PostgreSQL.
pub(crate) async fn spawn_module_listener_li(ctx: ServeCoreCtx<'_>) -> Result<Vec<ListenerHandle>> {
  let ServeCoreCtx {
    cfg,
    scope: _scope,
    node_id: _node_id,
    core_id: _core_id,
    stop: _stop,
    stat_li: _stat_li,
  } = ctx;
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
    return Err(unwired(desc.kind));
  }
  Ok(Vec::new())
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
}

async fn serve_core(ctx: ServeCoreCtx<'_>) -> Result<()> {
  let stop = ctx.stop;
  let handle_li = match pinned(|| spawn_module_listener_li(ctx)).await {
    Ok(handle_li) => handle_li,
    Err(err) => {
      stop.trigger();
      return Err(err);
    }
  };
  await_listener_li(stop, handle_li).await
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

pub(crate) fn topology_until(cfg: DaemonCfg, stop_rx: MAsyncRx<mpmc::Null>) -> Result<()> {
  let worker_cnt = cfg.engine.worker_core_cnt.max(1);
  let node_id = cluster_node_id(&cfg)?;
  let (stop_tx_li, stop_rx_li) = stop_bus(worker_cnt);
  let stop_tx_share = stop_tx_li.clone();
  let (stat_tx, stat_rx) = stat_bus(worker_cnt);
  let worker_poll_mode = worker_poll_mode_from_env();
  let worker_buf_cfg = worker_net_buf_pool_cfg();
  let place = if cfg.engine.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.engine.pin_cpu_li.clone())
  };
  let outcome_li = hio::run_each_with(
    worker_cnt,
    place,
    |core_idx, _cpu, builder| {
      if core_idx == 0 {
        builder.poll_mode(PollMode::Interrupt)
      } else {
        builder
          .numa_local(true)
          .net_buf_pool_cfg(worker_buf_cfg)
          .poll_mode(worker_poll_mode)
      }
    },
    move |ctx| {
      let worker_cfg = cfg.clone();
      let external_rx = stop_rx.clone();
      let my_rx = stop_rx_li.get(ctx.core_idx).cloned();
      let signal_tx_li = stop_tx_share.clone();
      let stat_tx = stat_tx.clone();
      let stat_rx = stat_rx.clone();
      async move {
        let boot =
          ServerBootstrap::new(&worker_cfg, Shutdown::new(), Rc::new(RuntimeMetric::new()));
        let scope = Rc::new(ModuleScope::new());
        let stop = boot.stop().clone();
        spawn_stop_bridge(stop.clone(), my_rx, external_rx);
        if ctx.core_idx == 0 {
          spawn_signal_fanout(stop.clone(), signal_tx_li.clone());
          spawn_reload_watcher(
            stop.clone(),
            signal_tx_li.clone(),
            Duration::from_millis(worker_cfg.shutdown_grace_ms),
          );
          boot.spawn_admin(
            worker_cfg.admin_listen,
            AdminState::new(boot.snapshot(node_id, 0), None, None, Some(stat_rx)),
          );
        } else {
          drop(stat_rx);
        }
        spawn_stat_reporter(
          ctx.core_idx + 1,
          boot.metric(),
          boot.stat_li(),
          stat_tx,
          boot.stop(),
        );
        let result = pinned(|| {
          serve_core(ServeCoreCtx {
            cfg: &worker_cfg,
            scope: &scope,
            node_id,
            core_id: u32::try_from(ctx.core_idx).unwrap_or(0),
            stop: &stop,
            stat_li: boot.stat_li(),
          })
        })
        .await;
        finalize_core_outcome(&boot, result, &signal_tx_li).map_err(|err| err.to_string())
      }
    },
  )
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
