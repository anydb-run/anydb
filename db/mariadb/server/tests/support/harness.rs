//! Loopback listener harness for the MariaDB wire tests.

use std::{
  cell::Cell,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_base::{AuthCredential, RoleScope};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_server::{
  MariaDbAuthPlane, MariaDbServer, MariaDbTenantStore, engine::MariaDbEngine,
};
use anydb_net::{
  CoreCfg, CoreServer, CoreStat, ListenerCfg, NetListener, SessionIdentityTable, Shutdown,
  TlsAcceptorSlot, TlsSource,
};
use anydb_tenant::TiKvTenantStore;
use hio::{current_net_core, spawn_local, time::sleep};
use rcgen::generate_simple_self_signed;

use super::snapshot::{
  Identity, ROLE_ID, TENANT, TENANT_ID, USER, snapshot, snapshot_for, snapshot_with_acl,
  snapshot_with_credentials, snapshot_with_limit, snapshot_with_roles, snapshot_with_statement,
};

/// Grace period that keeps a session active between two test commands.
pub const ACTIVE_GRACE: Duration = Duration::from_secs(5);

/// Handler of one running test listener.
pub struct ServerHandle {
  /// Bound loopback address.
  pub addr: SocketAddr,
  /// Live connection counters of the listener.
  pub stat: CoreStat,
  /// Shutdown latch of the listener.
  pub stop: Shutdown,
  /// Deep dehydrations performed by the listener.
  pub deep_dehydrate_cnt: Rc<Cell<u64>>,
  /// Interned identities of parked sessions.
  pub identities: Rc<SessionIdentityTable>,
}

/// Configuration that keeps a connection active between commands.
#[must_use]
pub fn active_cfg() -> CoreCfg {
  CoreCfg {
    idle_park_delay: ACTIVE_GRACE,
    ..CoreCfg::default()
  }
}

/// Configuration that parks every connection at the next clean boundary.
#[must_use]
pub fn idle_cfg() -> CoreCfg {
  CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(10),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  }
}

/// Tenant control-plane store bound to the simulator client.
pub type MockTenantStore = MariaDbTenantStore<MockTiKvClient>;

/// Login plane bound to the simulator client.
pub type MockAuth = MariaDbAuthPlane<MockTiKvClient>;

/// Storage engine bound to the simulator client.
pub type MockEngine = MariaDbEngine<MockTiKvClient>;

/// Server over the simulator client.
pub type MockServer = MariaDbServer<MockTiKvClient>;

/// Builds one mock-backed tenant control-plane store.
#[must_use]
pub fn tenant_store() -> MockTenantStore {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace");
  TiKvTenantStore::new(MockTiKvClient::new(cluster, codec))
}

/// Builds one storage engine over a fresh simulator cluster.
#[must_use]
pub fn engine() -> Rc<MockEngine> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace");
  let catalog = MockTiKvClient::new(cluster.clone(), codec.clone());
  let auto = MockTiKvClient::new(cluster.clone(), codec.clone());
  let sys = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
  Rc::new(MariaDbEngine::try_from_backend(catalog, auto, sys).expect("storage engine"))
}

/// Builds a bare auth plane over a fresh mock tenant store.
#[must_use]
pub fn auth_plane() -> MockAuth {
  MariaDbAuthPlane::with_tikv_node(8, tenant_store(), 1, 0).expect("auth plane")
}

/// Builds an auth plane serving one account snapshot.
pub fn auth(identity: &Identity) -> MockAuth {
  let auth = auth_plane();
  auth.install_snapshot(snapshot(identity));
  auth
}

/// Builds an auth plane serving one tenant-administrative account snapshot.
pub fn auth_admin(identity: &Identity) -> MockAuth {
  let auth = auth_plane();
  auth.install_snapshot(snapshot_for(
    identity,
    TENANT_ID,
    TENANT,
    USER,
    ROLE_ID,
    RoleScope::TenantAdmin,
  ));
  auth
}

/// Builds an auth plane serving several roles of one tenant.
pub fn auth_with_roles(identity: &Identity, role_li: &[(&str, u64, RoleScope)]) -> MockAuth {
  let auth = auth_plane();
  auth.install_snapshot(snapshot_with_roles(identity, role_li));
  auth
}

/// Builds an auth plane serving one host-restricted account snapshot.
pub fn auth_with_acl(identity: &Identity, pattern_li: &[&str]) -> MockAuth {
  let auth = auth_plane();
  auth.install_snapshot(snapshot_with_acl(identity, pattern_li));
  auth
}

/// Builds an auth plane with explicit role and per-host ACL credentials.
pub fn auth_with_credentials(
  identity: &Identity,
  role_credential: AuthCredential,
  pattern: &str,
  acl_credential: AuthCredential,
) -> MockAuth {
  let auth = auth_plane();
  auth.install_snapshot(snapshot_with_credentials(
    identity,
    role_credential,
    pattern,
    acl_credential,
  ));
  auth
}

/// Builds an auth plane whose tenant caps the statement deadline.
pub fn auth_with_statement(identity: &Identity, statement_ms: u64) -> MockAuth {
  let auth = auth_plane();
  auth.install_snapshot(snapshot_with_statement(identity, &[], statement_ms));
  auth
}

/// Builds an auth plane whose tenant caps the connection count.
pub fn auth_with_limit(identity: &Identity, max_conn: u32) -> MockAuth {
  let auth = auth_plane();
  auth.install_snapshot(snapshot_with_limit(identity, max_conn));
  auth
}

/// Binds and serves one MariaDB listener on the calling core.
pub fn spawn(auth: MockAuth, cfg: CoreCfg) -> io::Result<ServerHandle> {
  spawn_server(server(auth), cfg)
}

/// Builds a listener over `auth` and a fresh simulator storage engine.
#[must_use]
pub fn server(auth: MockAuth) -> MockServer {
  MariaDbServer::from_shared(Rc::new(auth)).with_engine(engine())
}

/// Serves one already configured MariaDB server on a fresh loopback listener.
pub fn spawn_server(server: MockServer, cfg: CoreCfg) -> io::Result<ServerHandle> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let hook = server.hook();
  let deep_dehydrate_cnt = server.deep_dehydrate_counter();
  let identities = server.identity_table();
  let core =
    CoreServer::build(listener, server, hook, cfg, stop.clone()).map_err(io::Error::other)?;
  let stat = core.stat();
  spawn_local(async move {
    let _ = core.run().await;
  });
  Ok(ServerHandle {
    addr,
    stat,
    stop,
    deep_dehydrate_cnt,
    identities,
  })
}

/// Builds a TLS acceptor for one certificate and key in DER form.
pub fn tls_acceptor(host: &str) -> io::Result<(TlsAcceptorSlot, Vec<u8>)> {
  let material = generate_simple_self_signed(vec![host.to_owned()]).map_err(io::Error::other)?;
  let cert = material.cert.der().to_vec();
  let source = TlsSource::der(cert.clone(), material.signing_key.serialize_der());
  let slot = TlsAcceptorSlot::new(source).map_err(io::Error::other)?;
  Ok((slot, cert))
}

/// Waits until the listener reported one parked connection.
pub async fn wait_idle(stat: &CoreStat) {
  for _ in 0..400 {
    if stat.idle() == 1 {
      return;
    }
    sleep(Duration::from_millis(5)).await;
  }
  panic!("connection did not park");
}

/// Waits until the listener reported no active and no parked connection.
pub async fn wait_drained(stat: &CoreStat) {
  for _ in 0..400 {
    if stat.active() == 0 && stat.idle() == 0 {
      return;
    }
    sleep(Duration::from_millis(5)).await;
  }
  panic!("connection did not drain");
}
