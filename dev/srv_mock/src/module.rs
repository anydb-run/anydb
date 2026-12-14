//! Module listener assembly of the deterministic daemon.
//!
//! Every non-PostgreSQL engine reuses one simulator cluster instead of a
//! PD/TiKV deployment, while the lifecycle, TLS acceptor and connection
//! counters come from the production server crate.

use core::{cell::RefCell, future::Future};
#[cfg(any(feature = "mariadb", feature = "valkey"))]
use std::net::SocketAddr;
use std::rc::Rc;

use anydb_base::{EngineKind, KeyspaceId};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::MockCluster;
use anydb_net::{CoreStat as ServerStat, Shutdown};
#[cfg(any(feature = "mariadb", feature = "valkey"))]
use anydb_net::{ListenerCfg, NetListener};
#[cfg(any(feature = "mariadb", feature = "valkey"))]
use anydb_srv::server::lease_core_id;
#[cfg(feature = "oracle")]
use anydb_srv::server::{spawn_placeholder_listener, spawn_placeholder_tls_listener, tls_acceptor};
use anydb_srv::{
  config::{DaemonCfg, EngineCfg},
  error::{Error, Result},
  server::{ListenerHandle, ModuleCoreCtx, ModuleListener, ModuleScope},
};
#[cfg(any(feature = "mariadb", feature = "valkey"))]
use hio::{current_net_core, spawn_local};

#[cfg(feature = "mariadb")]
use crate::mariadb;
#[cfg(feature = "valkey")]
use crate::valkey;

/// Highest keyspace identifier the simulator ever allocates.
const KEYSPACE_ID_CAP: u32 = 0x00FF_FFFF;

/// Borrowed listener inputs of one deterministic engine module.
#[cfg(any(feature = "mariadb", feature = "valkey"))]
pub(crate) struct MockListenerCtx<'a> {
  /// Daemon configuration.
  pub(crate) cfg: &'a DaemonCfg,
  /// Listener configuration of this engine.
  pub(crate) engine_cfg: &'a EngineCfg,
  /// Module scope of the event loop.
  pub(crate) scope: &'a ModuleScope,
  /// Simulator cluster shared with the daemon instance.
  pub(crate) cluster: &'a MockCluster,
  /// Cluster node identifier.
  pub(crate) cluster_node_id: u32,
  /// Pre-encoded connection lease slot of this engine.
  pub(crate) lease_slot: u32,
  /// Shutdown latch of this worker core.
  pub(crate) stop: &'a Shutdown,
  /// Per-listener connection counters.
  pub(crate) stat_li: &'a Rc<RefCell<Vec<ServerStat>>>,
}

/// Deterministic module listeners of one worker core.
#[derive(Clone)]
pub struct MockModuleListener {
  /// Simulator cluster of the daemon run this assembly belongs to.
  cluster: MockCluster,
  /// Valkey plane shared by every worker core of one daemon run.
  #[cfg(feature = "valkey")]
  valkey: valkey::SharedValkeySlot,
}

impl MockModuleListener {
  /// Creates the listener assembly of one daemon run over `cluster`.
  #[must_use]
  pub fn new(cluster: MockCluster) -> Self {
    Self {
      cluster,
      #[cfg(feature = "valkey")]
      valkey: valkey::SharedValkeySlot::default(),
    }
  }
}

impl ModuleListener for MockModuleListener {
  fn spawn_li<'a>(
    &'a self,
    ctx: ModuleCoreCtx<'a>,
  ) -> impl Future<Output = Result<Vec<ListenerHandle>>> + 'a {
    let ModuleCoreCtx {
      cfg,
      scope,
      node_id,
      core_id,
      stop,
      stat_li,
      ..
    } = ctx;
    async move {
      let core = CoreAssembly {
        cluster: &self.cluster,
        cfg,
        scope,
        node_id,
        core_id,
        stop,
        stat_li,
      };
      let mut handle_li = Vec::new();
      for desc in anydb::module_li() {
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
              handle_li.extend(mariadb::spawn_listener_li(
                core.listener(engine_cfg, desc.kind)?,
              )?);
              continue;
            }
            #[cfg(not(feature = "mariadb"))]
            return Err(unwired(desc.kind));
          }
          EngineKind::Valkey => {
            #[cfg(feature = "valkey")]
            {
              handle_li.extend(
                valkey::spawn_listener_li(&self.valkey, core.listener(engine_cfg, desc.kind)?)
                  .await?,
              );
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
  }
}

/// Borrowed per-core constants of one worker's listener assembly.
#[cfg(any(feature = "mariadb", feature = "valkey"))]
struct CoreAssembly<'a> {
  /// Simulator cluster shared with the daemon instance.
  cluster: &'a MockCluster,
  /// Daemon configuration.
  cfg: &'a DaemonCfg,
  /// Module scope of the event loop.
  scope: &'a ModuleScope,
  /// Cluster node identifier.
  node_id: u32,
  /// Zero-based worker core index.
  core_id: u32,
  /// Shutdown latch of this worker core.
  stop: &'a Shutdown,
  /// Per-listener connection counters.
  stat_li: &'a Rc<RefCell<Vec<ServerStat>>>,
}

#[cfg(any(feature = "mariadb", feature = "valkey"))]
impl<'a> CoreAssembly<'a> {
  /// Assembles the borrowed inputs of one engine listener on this core.
  ///
  /// Every non-PostgreSQL module shares this constructor, so the lease slot
  /// encoding stays uniform across the dispatch arms.
  fn listener(&self, engine_cfg: &'a EngineCfg, kind: EngineKind) -> Result<MockListenerCtx<'a>> {
    let lease_slot = lease_core_id(self.core_id, kind)?;
    Ok(MockListenerCtx {
      cfg: self.cfg,
      engine_cfg,
      scope: self.scope,
      cluster: self.cluster,
      cluster_node_id: self.node_id,
      lease_slot,
      stop: self.stop,
      stat_li: self.stat_li,
    })
  }
}

/// Resolves `prefix` on the shared simulator, auto-creating it when missing.
///
/// Every engine module and the daemon instance resolve their keyspace through
/// this one constructor, so an explicit [`KeyspaceId`] pins the instance and
/// the listeners to one shared id, while a repeated named call returns the
/// same stable identifier instead of reallocating the keyspace.
#[doc(hidden)]
pub fn mock_keyspace_codec(
  cluster: &MockCluster,
  prefix: &str,
  explicit_id: Option<KeyspaceId>,
) -> Result<KeyspaceCodec> {
  if let Some(id) = explicit_id {
    return Ok(KeyspaceCodec::new(id, prefix));
  }
  if let Ok(codec) = cluster.codec(prefix) {
    return Ok(codec);
  }
  let meta = cluster.add_keyspace(prefix);
  let raw = meta.id.unwrap_or(1).max(1);
  let id = KeyspaceId::new(raw.min(KEYSPACE_ID_CAP))
    .map_err(|err| Error::Invalid(format!("invalid keyspace id: {err}")))?;
  Ok(KeyspaceCodec::new(id, &meta.name))
}

/// Binds one TCP listener tuned by `listener_cfg` on the current core.
#[cfg(any(feature = "mariadb", feature = "valkey"))]
pub(crate) fn bind_core_listener(
  addr: SocketAddr,
  listener_cfg: ListenerCfg,
) -> Result<NetListener> {
  let core = current_net_core();
  NetListener::bind_tcp(core, addr, listener_cfg).map_err(Error::Net)
}

/// Records one bound core server's counters and serves it until shutdown.
///
/// A serving failure trips `stop`, so one broken engine listener tears down
/// the whole deterministic daemon instead of half-serving a run.
#[cfg(any(feature = "mariadb", feature = "valkey"))]
pub(crate) fn serve_core_li<F>(
  stat: ServerStat,
  stop: &Shutdown,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
  run: F,
) -> ListenerHandle
where
  F: Future<Output = anydb_net::Result<()>> + 'static,
{
  stat_li.borrow_mut().push(stat);
  let worker_stop = stop.clone();
  spawn_local(async move {
    let result = run.await.map_err(Error::Net);
    if result.is_err() {
      worker_stop.trigger();
    }
    result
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
