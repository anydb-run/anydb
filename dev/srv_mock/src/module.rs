//! Module listener assembly of the deterministic daemon.
//!
//! Every non-PostgreSQL engine reuses the simulator instead of a PD/TiKV
//! cluster, while the lifecycle, TLS acceptor and connection counters come from
//! the production server crate.

use core::{cell::RefCell, future::Future};
use std::rc::Rc;

use anydb_base::EngineKind;
use anydb_net::{CoreStat as ServerStat, Shutdown};
#[cfg(feature = "oracle")]
use anydb_srv::server::{spawn_placeholder_listener, spawn_placeholder_tls_listener, tls_acceptor};
use anydb_srv::{
  config::{DaemonCfg, EngineCfg},
  error::Result,
  server::{ListenerHandle, ModuleCoreCtx, ModuleListener, ModuleScope, lease_core_id},
};

#[cfg(feature = "mariadb")]
use crate::mariadb;
#[cfg(feature = "valkey")]
use crate::valkey;

/// Borrowed listener inputs of one deterministic engine module.
pub(crate) struct MockListenerCtx<'a> {
  /// Daemon configuration.
  pub(crate) cfg: &'a DaemonCfg,
  /// Listener configuration of this engine.
  pub(crate) engine_cfg: &'a EngineCfg,
  /// Module scope of the event loop.
  pub(crate) scope: &'a ModuleScope,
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
#[derive(Debug, Clone, Copy, Default)]
pub struct MockModuleListener;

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
    } = ctx;
    async move {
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
              let lease_slot = lease_core_id(core_id, desc.kind)?;
              handle_li.extend(mariadb::spawn_listener_li(MockListenerCtx {
                cfg,
                engine_cfg,
                scope,
                cluster_node_id: node_id,
                lease_slot,
                stop,
                stat_li,
              })?);
              continue;
            }
            #[cfg(not(feature = "mariadb"))]
            return Err(unwired(desc.kind));
          }
          EngineKind::Valkey => {
            #[cfg(feature = "valkey")]
            {
              let lease_slot = lease_core_id(core_id, desc.kind)?;
              handle_li.extend(
                valkey::spawn_listener_li(MockListenerCtx {
                  cfg,
                  engine_cfg,
                  scope,
                  cluster_node_id: node_id,
                  lease_slot,
                  stop,
                  stat_li,
                })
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

/// Reports an engine whose listener is missing from this build.
#[cfg(not(all(feature = "mariadb", feature = "valkey", feature = "oracle")))]
fn unwired(kind: EngineKind) -> anydb_srv::error::Error {
  anydb_srv::error::Error::Invalid(format!(
    "{} listener is not wired in this build",
    kind.as_str()
  ))
}
