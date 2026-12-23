//! Non-PostgreSQL engine listener assembly driven by [`ServerModuleSet`].

use core::{cell::RefCell, future::Future, num::NonZeroU16, time::Duration};
use std::{env, rc::Rc};

use anydb_net::{PID_NODE_MASK, Shutdown};
use anydb_pg_engine::RuntimeMetric;
use anydb_runtime::runtime::unique_node_id;
use anydb_spi_kv::KvStore;
use anydb_spi_proto::ServerModuleSet;
use anydb_spi_type::{EngineId, NodeId};
use hio::{net::NetBufPoolCfg, topo::Placement};
use hio_chan::{MAsyncRx, mpmc};
use hio_conn::CoreStat as ServerStat;
use hio_trait::PollMode;

#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service;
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

/// Protocol service flags extracted from a compile-time [`ServerModuleSet`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModuleServiceMask {
  /// Whether DNS module listeners are enabled by the module set.
  pub dns: bool,
  /// Whether mail module listeners are enabled by the module set.
  pub mail: bool,
}

impl ModuleServiceMask {
  /// Projects compiled module availability from `set`.
  #[must_use]
  pub fn from_set<M: ServerModuleSet>(set: &M) -> Self {
    Self {
      dns: cfg!(feature = "dns") && set.contains_engine(EngineId::DNS),
      mail: cfg!(feature = "mail_send") && set.contains_engine(EngineId::MAIL),
    }
  }

  /// Enables every non-PostgreSQL protocol service compiled into this binary.
  #[must_use]
  pub const fn all_compiled() -> Self {
    Self {
      dns: cfg!(feature = "dns"),
      mail: cfg!(feature = "mail_send"),
    }
  }
}

impl Default for ModuleServiceMask {
  #[inline]
  fn default() -> Self {
    Self::all_compiled()
  }
}

/// Borrowed core state shared by every module listener of one worker.
pub struct ModuleCoreCtx<'a, B: KvStore + Clone + 'static> {
  /// Daemon configuration.
  pub cfg: &'a DaemonCfg,
  /// Worker storage backend shared with protocol services.
  pub backend: &'a B,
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
  fn spawn_li<'a, B: KvStore + Clone + 'static>(
    &'a self,
    ctx: ModuleCoreCtx<'a, B>,
  ) -> impl Future<Output = Result<Vec<ListenerHandle>>> + 'a;
}

/// Production module listener assembly driven by [`ServerModuleSet`] registration.
#[derive(Debug, Clone, Copy, Default)]
pub struct RealModuleListener {
  mask: ModuleServiceMask,
}

impl RealModuleListener {
  /// Creates a module listener restricted to engines present in `set`.
  #[must_use]
  pub fn from_set<M: ServerModuleSet>(set: &M) -> Self {
    Self {
      mask: ModuleServiceMask::from_set(set),
    }
  }

  /// Creates a module listener with an explicit service mask.
  #[must_use]
  pub const fn with_mask(mask: ModuleServiceMask) -> Self {
    Self { mask }
  }
}

impl ModuleListener for RealModuleListener {
  async fn spawn_li<'a, B: KvStore + Clone + 'static>(
    &'a self,
    ctx: ModuleCoreCtx<'a, B>,
  ) -> Result<Vec<ListenerHandle>> {
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    {
      service::spawn_core_services_for(
        ctx.backend.clone(),
        ctx.stop,
        &ctx.cfg.conf_dir,
        self.mask.dns,
        self.mask.mail,
      )
    }
    #[cfg(not(any(feature = "dns", feature = "mail_send")))]
    {
      let _ = (&ctx, self.mask);
      Ok(Vec::new())
    }
  }
}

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

/// Validates standalone generic-topology configuration for `mask` without a PG runtime.
fn validate_generic_services(cfg: &DaemonCfg, mask: ModuleServiceMask) -> Result<Vec<ListenerHandle>> {
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  {
    let dns_active = mask.dns && cfg.conf_dir.join("dns.nt").exists();
    let mail_active = mask.mail && cfg.conf_dir.join("mail.nt").exists();
    if dns_active || mail_active {
      let _ = service::validate_startup(&cfg.conf_dir)?;
      return Err(Error::Invalid(String::from(
        "standalone non-pg protocol listeners require a configured storage backend",
      )));
    }
  }
  #[cfg(not(any(feature = "dns", feature = "mail_send")))]
  let _ = (cfg, mask);
  Ok(Vec::new())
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

pub(crate) fn topology_until_with_mask(
  cfg: DaemonCfg,
  mask: ModuleServiceMask,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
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
        let _scope = Rc::new(ModuleScope::new());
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
        let result = pinned(|| async {
          let handle_li = match validate_generic_services(&worker_cfg, mask) {
            Ok(li) => li,
            Err(err) => {
              stop.trigger();
              return Err(err);
            }
          };
          await_listener_li(&stop, handle_li).await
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
