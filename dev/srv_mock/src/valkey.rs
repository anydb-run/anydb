//! Valkey listener assembly over the deterministic cluster.

use std::{cell::RefCell, env::var, net::SocketAddr, rc::Rc};

use anydb_base::{AuthCredential, EngineKind, KeyspaceId, RoleScope, TenantId, TimeoutCeiling};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, CoreStat as ServerStat, Shutdown, TlsMode};
use anydb_srv::{
  config::DaemonCfg,
  error::{Error, Result},
  net_tune::listener_cfg,
  server::{ListenerHandle, spawn_lease_renew_task, tls_acceptor},
};
use anydb_tenant::{DEFAULT_ROLE_OID, DEFAULT_TENANT, EngineBootstrapReq, TiKvTenantStore};
use anydb_valkey_server::{
  ActiveSessionTable, ValkeyAuth, ValkeyAuthPlane, ValkeyServer, ValkeyTenantStore, core_cfg,
  sha256,
};
use anydb_valkey_store::ValkeyKeyspace;

use crate::module::{MockListenerCtx, bind_core_listener, mock_keyspace_codec, serve_core_li};

/// Resident tenants one worker core keeps for Valkey logins.
const AUTH_TENANT_CAP: usize = 64;

/// Shared simulator view of one Valkey listener set.
struct MockValkey {
  /// Storage cluster shared with the daemon instance.
  cluster: MockCluster,
  /// Resolved data keyspace.
  codec: KeyspaceCodec,
}

impl MockValkey {
  /// Resolves the Valkey keyspace on the shared cluster.
  fn resolve(cluster: &MockCluster, prefix: &str, explicit_id: Option<KeyspaceId>) -> Result<Self> {
    let codec = mock_keyspace_codec(cluster, prefix, explicit_id)?;
    Ok(Self {
      cluster: cluster.clone(),
      codec,
    })
  }

  /// Builds a client bound to the data keyspace.
  fn client(&self) -> MockTiKvClient {
    MockTiKvClient::new(self.cluster.clone(), self.codec.clone())
  }
}

/// Process-local Valkey plane shared by every worker core of one event loop.
struct SharedValkey {
  /// Storage cluster and data keyspace.
  mock: MockValkey,
  /// Shared login resolver.
  auth: Rc<ValkeyAuthPlane<MockTiKvClient>>,
  /// Shared active-session registry.
  active: Rc<ActiveSessionTable>,
}

/// Process-local Valkey plane owned by one `run_until` invocation.
///
/// Every worker core of the same event loop resolves the same plane, while a
/// later invocation in the same process starts from an empty one. Nothing is
/// stored in a thread-local, so a sequence of daemon runs never observes the
/// data or sessions of an earlier run.
#[derive(Clone, Default)]
pub(crate) struct SharedValkeySlot {
  /// Plane installed by the first worker core of the run.
  shared: Rc<RefCell<Option<Rc<SharedValkey>>>>,
}

impl SharedValkeySlot {
  /// Returns the plane, creating it on the first worker core of the run.
  fn resolve(
    &self,
    cluster: &MockCluster,
    cfg: &DaemonCfg,
    cluster_node_id: u32,
    lease_slot: u32,
    stop: &Shutdown,
  ) -> Result<Rc<SharedValkey>> {
    if let Some(shared) = self.shared.borrow().clone() {
      return Ok(shared);
    }
    let prefix = if cfg.engine.keyspace.is_empty() {
      DEFAULT_TENANT
    } else {
      cfg.engine.keyspace.as_str()
    };
    let mock = MockValkey::resolve(cluster, prefix, cfg.engine.keyspace_id)?;
    let passwd = var("ANYDB_VALKEY_PASSWORD").ok();
    let auth = Rc::new(seeded_auth(
      &mock,
      DEFAULT_TENANT,
      passwd.as_deref(),
      cluster_node_id,
      lease_slot,
    )?);
    spawn_lease_renew_task(Rc::clone(&auth), "valkey", stop);
    let shared = Rc::new(SharedValkey {
      mock,
      auth,
      active: Rc::new(ActiveSessionTable::new()),
    });
    *self.shared.borrow_mut() = Some(Rc::clone(&shared));
    Ok(shared)
  }
}

/// Seeds one in-memory tenant with a `default` Valkey role.
///
/// A deterministic listener has no `<prefix>_sys` control plane, so the mock
/// daemon owns this snapshot instead of the production server crate.
fn seeded_auth(
  mock: &MockValkey,
  tenant: &str,
  password: Option<&str>,
  cluster_node_id: u32,
  lease_slot: u32,
) -> Result<ValkeyAuthPlane<MockTiKvClient>> {
  let store: ValkeyTenantStore<MockTiKvClient> = TiKvTenantStore::new(mock.client());
  let auth = ValkeyAuth::with_tikv_node(AUTH_TENANT_CAP, store, cluster_node_id, lease_slot)
    .map_err(|err| Error::Server(err.to_string()))?
    .with_default_tenant(tenant.to_owned());
  let tenant_id = TenantId::new(1);
  let credential = match password {
    Some(pw) if !pw.is_empty() => AuthCredential::ValkeySha256(sha256(pw.as_bytes())),
    _ => AuthCredential::None,
  };
  let req = EngineBootstrapReq {
    engine: EngineKind::Valkey,
    tenant_name: tenant,
    keyspace_id: mock.codec.id(),
    role_name: "default",
    role_oid: DEFAULT_ROLE_OID,
    role_scope: RoleScope::TenantAdmin,
    credential,
    can_create_db: false,
    can_create_role: false,
    timeout_ceiling: TimeoutCeiling::default(),
  };
  auth
    .install_snapshot(req.into_snapshot(tenant_id))
    .map_err(|err| Error::Server(err.to_string()))?;
  Ok(auth)
}

/// Binds the plaintext and TLS listeners of the Valkey engine.
pub(crate) async fn spawn_listener_li(
  plane: &SharedValkeySlot,
  ctx: MockListenerCtx<'_>,
) -> Result<Vec<ListenerHandle>> {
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
  let shared = plane.resolve(cluster, cfg, cluster_node_id, lease_slot, stop)?;
  let node_id = u64::from(cluster_node_id);
  let plain = build_server(&shared, node_id);
  let plain = if cfg.engine.tls_mode == TlsMode::Require
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    plain.with_tls(tls_acceptor(cfg, scope)?)
  } else {
    plain
  };
  let mut handle_li = Vec::new();
  handle_li.push(spawn_listener(
    engine_cfg.plain_listen,
    plain,
    stop,
    stat_li,
  )?);
  if let Some(addr) = engine_cfg.tls_listen {
    let tls = build_server(&shared, node_id).with_tls(tls_acceptor(cfg, scope)?);
    handle_li.push(spawn_listener(addr, tls, stop, stat_li)?);
  }
  Ok(handle_li)
}

/// Builds one server sharing the auth plane, session table and data backend.
fn build_server(shared: &SharedValkey, node_id: u64) -> ValkeyServer<MockTiKvClient> {
  let prefix = shared.mock.codec.name();
  ValkeyServer::new(
    Rc::clone(&shared.auth),
    shared.mock.client(),
    ValkeyKeyspace::new(shared.mock.codec.id(), prefix),
  )
  .with_shared_active_table(Rc::clone(&shared.active))
  .with_node_id(node_id)
}

/// Serves one bound Valkey listener until shutdown.
fn spawn_listener(
  addr: SocketAddr,
  server: ValkeyServer<MockTiKvClient>,
  stop: &Shutdown,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
) -> Result<ListenerHandle> {
  let listener = bind_core_listener(addr, listener_cfg())?;
  let hook = server.hook();
  let core =
    CoreServer::build(listener, server, hook, core_cfg(), stop.clone()).map_err(Error::Net)?;
  let stat = core.stat();
  Ok(serve_core_li(stat, stop, stat_li, core.run()))
}
