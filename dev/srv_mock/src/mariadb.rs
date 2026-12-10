//! MariaDB listener assembly over the deterministic cluster.

use std::{cell::RefCell, net::SocketAddr, rc::Rc};

use anydb_base::KeyspaceId;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_server::{
  MariaDbAuth, MariaDbAuthPlane, MariaDbServer, core_cfg, engine::MariaDbEngine,
};
use anydb_net::{
  CoreServer, CoreStat as ServerStat, NetListener, Shutdown, TlsAcceptorSlot, TlsMode,
};
use anydb_srv::{
  error::{Error, Result},
  net_tune::server_first_listener_cfg,
  server::{ListenerHandle, spawn_lease_renew_task, tls_acceptor},
};
use anydb_tenant::TiKvTenantStore;
use hio::{net::current_net_core, spawn_local};

use crate::module::MockListenerCtx;

/// Resident tenants one worker core keeps for MariaDB logins.
const AUTH_TENANT_CAP: usize = 64;
/// Keyspace seeded for a standalone deterministic listener.
const DEFAULT_KEYSPACE: &str = "anydb";

/// Binds the plaintext and TLS listeners of the MariaDB engine.
pub(crate) fn spawn_listener_li(ctx: MockListenerCtx<'_>) -> Result<Vec<ListenerHandle>> {
  let MockListenerCtx {
    cfg,
    engine_cfg,
    scope,
    cluster_node_id,
    lease_slot,
    stop,
    stat_li,
  } = ctx;
  let prefix = if cfg.engine.keyspace.is_empty() {
    DEFAULT_KEYSPACE
  } else {
    cfg.engine.keyspace.as_str()
  };
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace(prefix).id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  let client = || MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, prefix));
  let engine = Rc::new(
    MariaDbEngine::try_from_backend(client(), client())
      .ok_or_else(|| Error::Invalid(String::from("MariaDB storage engine is unavailable")))?,
  );
  let store = TiKvTenantStore::new(client());
  let auth: Rc<MariaDbAuthPlane<MockTiKvClient>> = Rc::new(
    MariaDbAuth::with_tikv_node(AUTH_TENANT_CAP, store, cluster_node_id, lease_slot)
      .map_err(|err| Error::Server(err.to_string()))?,
  );
  spawn_lease_renew_task(Rc::clone(&auth), "mariadb", stop);
  let node_id = u64::from(cluster_node_id);
  let plain = if cfg.engine.tls_mode != TlsMode::Disabled
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    let slot = tls_acceptor(cfg, scope)?;
    build_server(Some((slot, false)), node_id, &engine, &auth)
  } else {
    build_server(None, node_id, &engine, &auth)
  };
  let mut handle_li = Vec::new();
  handle_li.push(spawn_listener(
    engine_cfg.plain_listen,
    plain,
    stop,
    stat_li,
  )?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, scope)?;
    handle_li.push(spawn_listener(
      addr,
      build_server(Some((slot, true)), node_id, &engine, &auth),
      stop,
      stat_li,
    )?);
  }
  Ok(handle_li)
}

/// Builds one MariaDB server sharing the core-local engine and auth plane.
fn build_server(
  tls: Option<(TlsAcceptorSlot, bool)>,
  node_id: u64,
  engine: &Rc<MariaDbEngine<MockTiKvClient>>,
  auth: &Rc<MariaDbAuthPlane<MockTiKvClient>>,
) -> MariaDbServer<MockTiKvClient> {
  let server = MariaDbServer::from_shared(Rc::clone(auth))
    .with_engine(Rc::clone(engine))
    .with_node_id(node_id);
  match tls {
    Some((slot, immediate)) => server.with_tls(slot, immediate),
    None => server,
  }
}

/// Serves one bound MariaDB listener until shutdown.
fn spawn_listener(
  addr: SocketAddr,
  server: MariaDbServer<MockTiKvClient>,
  stop: &Shutdown,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
) -> Result<ListenerHandle> {
  let core = current_net_core();
  let listener =
    NetListener::bind_tcp(core, addr, server_first_listener_cfg()).map_err(Error::Net)?;
  let worker_stop = stop.clone();
  let hook = server.hook();
  let mut core = CoreServer::with_hook(listener, server, hook, core_cfg(), worker_stop.clone())
    .map_err(Error::Net)?;
  stat_li.borrow_mut().push(core.stat());
  Ok(spawn_local(async move {
    let result = core.run().await.map_err(Error::Net);
    if result.is_err() {
      worker_stop.trigger();
    }
    result
  }))
}
