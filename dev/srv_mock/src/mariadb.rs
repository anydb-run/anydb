//! MariaDB listener assembly over the deterministic cluster.

use std::{cell::RefCell, env::var, net::SocketAddr, rc::Rc};

use anydb_base::{EngineKind, RoleScope, TenantId, TimeoutCeiling};
use anydb_kv_mock::MockTiKvClient;
use anydb_mariadb_server::{
  DEFAULT_MARIADB_ROLE, MariaDbAuth, MariaDbAuthPlane, MariaDbServer, core_cfg,
  engine::MariaDbEngine, mysql_native_credential,
};
use anydb_net::{CoreServer, CoreStat as ServerStat, Shutdown, TlsAcceptorSlot, TlsMode};
use anydb_srv::{
  error::{Error, Result},
  net_tune::server_first_listener_cfg,
  server::{ListenerHandle, spawn_lease_renew_task, tls_acceptor},
};
use anydb_tenant::{DEFAULT_ROLE_OID, DEFAULT_TENANT, EngineBootstrapReq, TiKvTenantStore};

use crate::module::{MockListenerCtx, bind_core_listener, mock_keyspace_codec, serve_core_li};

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
    cluster,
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
  let codec = mock_keyspace_codec(cluster, prefix, cfg.engine.keyspace_id)?;
  let keyspace_id = codec.id();
  let client = || MockTiKvClient::new(cluster.clone(), codec.clone());
  let store = TiKvTenantStore::new(client());
  let engine = Rc::new(
    MariaDbEngine::try_from_backend(client(), client(), store.clone())
      .ok_or_else(|| Error::Invalid(String::from("MariaDB storage engine is unavailable")))?,
  );
  let auth: Rc<MariaDbAuthPlane<MockTiKvClient>> = Rc::new(
    MariaDbAuth::with_tikv_node(AUTH_TENANT_CAP, store, cluster_node_id, lease_slot)
      .map_err(|err| Error::Server(err.to_string()))?,
  );
  let passwd = var("ANYDB_MARIADB_PASSWORD")
    .ok()
    .filter(|pw| !pw.is_empty())
    .unwrap_or_else(|| String::from("secret"));
  let req = EngineBootstrapReq {
    engine: EngineKind::MariaDb,
    tenant_name: DEFAULT_TENANT,
    keyspace_id,
    role_name: DEFAULT_MARIADB_ROLE,
    role_oid: DEFAULT_ROLE_OID,
    role_scope: RoleScope::TenantAdmin,
    credential: mysql_native_credential(&passwd),
    can_create_db: true,
    can_create_role: true,
    timeout_ceiling: TimeoutCeiling::default(),
  };
  auth.install_snapshot(req.into_snapshot(TenantId::new(1)));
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
    .with_default_tenant(DEFAULT_TENANT)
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
  let listener = bind_core_listener(addr, server_first_listener_cfg())?;
  let hook = server.hook();
  let core =
    CoreServer::build(listener, server, hook, core_cfg(), stop.clone()).map_err(Error::Net)?;
  let stat = core.stat();
  Ok(serve_core_li(stat, stop, stat_li, core.run()))
}
