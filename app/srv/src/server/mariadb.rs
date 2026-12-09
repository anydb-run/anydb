//! MariaDB listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`MariaDbServer`]. The TLS listener completes the
//! handshake before the MariaDB handshake, while the plaintext listener
//! accepts an explicit `SslRequest` upgrade whenever certificate material is
//! configured.

#[cfg(feature = "mock")]
use std::net::SocketAddr;
#[cfg(feature = "mock")]
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

#[cfg(feature = "mock")]
use anydb_base::{EngineKind, TimeoutBudget};
#[cfg(feature = "mock")]
use anydb_mariadb_server::{MariaDbAuth, engine::MariaDbEngine};
#[cfg(feature = "mock")]
use anydb_mariadb_server::{MariaDbServer, core_cfg};
#[cfg(feature = "mock")]
use anydb_net::{CoreServer, NetListener, TlsMode};
use anydb_net::{Shutdown, TlsAcceptorSlot};
#[cfg(feature = "mock")]
use anydb_tenant::{LEASE_RENEW_MARGIN_MS, TiKvTenantStore};
use hio::JoinHandle;
#[cfg(feature = "mock")]
use hio::{net::current_net_core, select, spawn_local, sync::AbortSource, time::sleep};

#[cfg(feature = "mock")]
use super::{lease_core_id, tls_acceptor};
#[cfg(feature = "mock")]
use crate::net_tune::listener_cfg;
use crate::{
  config::{DaemonCfg, EngineCfg},
  error::{Error, Result},
};

/// Resident tenants one worker core keeps for MariaDB logins.
#[cfg(feature = "mock")]
const AUTH_TENANT_CAP: usize = 64;
/// Interval between durable connection lease renewals.
#[cfg(feature = "mock")]
const LEASE_RENEW_STEP: Duration = Duration::from_millis(LEASE_RENEW_MARGIN_MS / 2);

/// One spawned MariaDB listener task.
type Handle = JoinHandle<Result<()>>;

/// Binds the plaintext and TLS listeners of the MariaDB engine.
#[cfg(feature = "mock")]
pub(crate) fn spawn_listener_li(
  cfg: &DaemonCfg,
  engine_cfg: &EngineCfg,
  tls_slot: &mut Option<TlsAcceptorSlot>,
  cluster_node_id: u32,
  core_id: u32,
  stop: &Shutdown,
) -> Result<Vec<Handle>> {
  let mut handle_li = Vec::new();
  let node_id = u64::from(cfg.engine.node_id.unwrap_or(0));
  let engine = Rc::new(
    MariaDbEngine::try_new()
      .ok_or_else(|| Error::Invalid(String::from("MariaDB storage engine is unavailable")))?,
  );
  let store = TiKvTenantStore::new(engine.backend().clone());
  let lease_slot = lease_core_id(core_id, EngineKind::MariaDb)?;
  let auth = Rc::new(
    MariaDbAuth::with_tikv_node(AUTH_TENANT_CAP, store, cluster_node_id, lease_slot)
      .map_err(|err| Error::Server(err.to_string()))?,
  );
  spawn_lease_task(Rc::clone(&auth), stop);
  // The plaintext listener upgrades on an explicit `SslRequest` whenever TLS
  // is enabled and certificate material is present, so clients can request TLS
  // on the plain port.
  let plain_server = if cfg.engine.tls_mode != TlsMode::Disabled
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    let slot = tls_acceptor(cfg, tls_slot)?;
    build_server(Some((slot, false)), node_id, &engine, &auth)
  } else {
    build_server(None, node_id, &engine, &auth)
  };
  handle_li.push(spawn_listener(engine_cfg.plain_listen, plain_server, stop)?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, tls_slot)?;
    handle_li.push(spawn_listener(
      addr,
      build_server(Some((slot, true)), node_id, &engine, &auth),
      stop,
    )?);
  }
  Ok(handle_li)
}

/// Rejects a MariaDB listener when the storage engine is not compiled in.
#[cfg(not(feature = "mock"))]
pub(crate) fn spawn_listener_li(
  _cfg: &DaemonCfg,
  _engine_cfg: &EngineCfg,
  _tls_slot: &mut Option<TlsAcceptorSlot>,
  _cluster_node_id: u32,
  _core_id: u32,
  _stop: &Shutdown,
) -> Result<Vec<Handle>> {
  Err(Error::Invalid(String::from(
    "MariaDB requires the mock feature in this build",
  )))
}

/// Renews active quota slices and expires disconnect-grace rows of one core.
#[cfg(feature = "mock")]
fn spawn_lease_task(auth: Rc<MariaDbAuth>, stop: &Shutdown) {
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let renew_stop = stop.clone();
  spawn_local(async move {
    select(
      async {
        loop {
          sleep(LEASE_RENEW_STEP).await;
          let budget = TimeoutBudget::new(Some(Instant::now() + LEASE_RENEW_STEP), None, None);
          if auth.plane().active_lease_cnt() > 0
            && let Err(err) = auth.plane().renew_active_lease_li(budget, &abort_tok).await
          {
            log::debug!("anydbd: MariaDB connection lease renewal failed: {err}");
          }
          // Expire slices kept for the disconnect grace even when no active
          // lease remains, so an idle core returns its quota instead of pinning it.
          if let Err(err) = auth
            .plane()
            .flush_disconnect_grace(budget, &abort_tok)
            .await
          {
            log::debug!("anydbd: MariaDB disconnect grace flush failed: {err}");
          }
        }
      },
      async {
        renew_stop.wait().await;
        abort_src.abort();
      },
    )
    .await;
  });
}

/// Builds one MariaDB server sharing the core-local engine and auth plane.
#[cfg(feature = "mock")]
fn build_server(
  tls: Option<(TlsAcceptorSlot, bool)>,
  node_id: u64,
  engine: &Rc<MariaDbEngine>,
  auth: &Rc<MariaDbAuth>,
) -> MariaDbServer {
  let server = MariaDbServer::from_shared(Rc::clone(auth))
    .with_engine(Rc::clone(engine))
    .with_node_id(node_id);
  match tls {
    Some((slot, immediate)) => server.with_tls(slot, immediate),
    None => server,
  }
}

/// Serves one bound MariaDB listener until shutdown.
#[cfg(feature = "mock")]
fn spawn_listener(addr: SocketAddr, server: MariaDbServer, stop: &Shutdown) -> Result<Handle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let worker_stop = stop.clone();
  let hook = server.hook();
  Ok(spawn_local(async move {
    let mut core = CoreServer::with_hook(listener, server, hook, core_cfg(), worker_stop.clone())
      .map_err(Error::Net)?;
    let result = core.run().await.map_err(Error::Net);
    if result.is_err() {
      worker_stop.trigger();
    }
    result
  }))
}
