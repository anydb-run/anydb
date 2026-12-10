//! Valkey listener assembly over the deterministic cluster.

use std::{cell::RefCell, env::var, net::SocketAddr, rc::Rc};

use anydb_base::{
  AuthCredential, EngineKind, KeyspaceId, RoleId, RoleScope, TenantId, TimeoutCeiling, Tso,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, CoreStat as ServerStat, NetListener, Shutdown, TlsMode};
use anydb_srv::{
  config::DaemonCfg,
  error::{Error, Result},
  net_tune::listener_cfg,
  server::{ListenerHandle, spawn_lease_renew_task, tls_acceptor},
};
use anydb_tenant::{
  EnabledEngineSet, EngineAllocation, TenantMeta, TenantRole, TenantSnapshot, TiKvTenantStore,
};
use anydb_valkey_server::{
  ActiveSessionTable, ValkeyAuth, ValkeyAuthPlane, ValkeyServer, ValkeyTenantStore, core_cfg,
  sha256,
};
use anydb_valkey_store::ValkeyKeyspace;
use hio::{net::current_net_core, spawn_local};

use crate::module::MockListenerCtx;

/// Resident tenants one worker core keeps for Valkey logins.
const AUTH_TENANT_CAP: usize = 64;
/// Tenant seeded for a standalone deterministic listener.
const DEFAULT_TENANT: &str = "anydb";

/// Shared simulator cluster of one Valkey listener set.
#[derive(Clone)]
struct MockValkey {
  /// Storage cluster shared by the control and data plane.
  cluster: MockCluster,
  /// Keyspace identifier of the data view.
  keyspace_id: KeyspaceId,
}

impl MockValkey {
  /// Allocates a fresh cluster holding one Valkey keyspace.
  fn new(prefix: &str) -> Self {
    let cluster = MockCluster::new();
    let raw = cluster
      .add_keyspace(if prefix.is_empty() {
        DEFAULT_TENANT
      } else {
        prefix
      })
      .id
      .unwrap_or(1)
      .max(1);
    let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
    Self {
      cluster,
      keyspace_id,
    }
  }

  /// Builds a client bound to `prefix`.
  fn client(&self, prefix: &str) -> MockTiKvClient {
    MockTiKvClient::new(
      self.cluster.clone(),
      KeyspaceCodec::new(self.keyspace_id, prefix),
    )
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

thread_local! {
  /// Every worker core of one event loop shares the same in-process store.
  static SHARED: RefCell<Option<Rc<SharedValkey>>> = const { RefCell::new(None) };
}

/// Seeds one in-memory tenant with a `default` Valkey role.
///
/// A deterministic listener has no `<prefix>_sys` control plane, so the mock
/// daemon owns this snapshot instead of the production server crate.
fn seeded_auth(
  cap: usize,
  store: ValkeyTenantStore<MockTiKvClient>,
  tenant: &str,
  password: Option<&str>,
  cluster_node_id: u32,
  lease_slot: u32,
) -> Result<ValkeyAuthPlane<MockTiKvClient>> {
  let auth = ValkeyAuth::with_tikv_node(cap, store, cluster_node_id, lease_slot)
    .map_err(|err| Error::Server(err.to_string()))?
    .with_default_tenant(tenant.to_owned());
  let tenant_id = TenantId::new(1);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  let credential = match password {
    Some(pw) if !pw.is_empty() => AuthCredential::ValkeySha256(sha256(pw.as_bytes())),
    _ => AuthCredential::None,
  };
  auth
    .install_snapshot(TenantSnapshot {
      meta: TenantMeta {
        tenant_id,
        name: tenant.to_owned().into(),
        timeout_ceiling: TimeoutCeiling::default(),
        max_conn: 0,
        require_tls: false,
        enabled_engine_set: enabled,
      },
      commit_ts: Tso::ZERO,
      allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::Valkey, 1, 0)],
      role_li: vec![TenantRole {
        tenant_id,
        engine: EngineKind::Valkey,
        role_id: RoleId::new(1),
        pg_oid: 10,
        name: String::from("default").into(),
        scope: RoleScope::TenantAdmin,
        allowed_db_id: None,
        can_create_db: false,
        can_create_role: false,
        can_replicate: false,
        credential,
        bypass_rls: false,
        can_login: true,
        timeout_ceiling: TimeoutCeiling::default(),
        conn_limit: -1,
        valid_until_us: None,
      }],
      acl_li: Vec::new(),
      binding_li: Vec::new(),
    })
    .map_err(|err| Error::Server(err.to_string()))?;
  Ok(auth)
}

/// Returns the process-local Valkey plane, creating it on the first worker.
fn shared_valkey(
  cfg: &DaemonCfg,
  cluster_node_id: u32,
  lease_slot: u32,
  stop: &Shutdown,
) -> Result<Rc<SharedValkey>> {
  if let Some(existing) = SHARED.with(|slot| slot.borrow().clone()) {
    return Ok(existing);
  }
  let prefix = if cfg.engine.keyspace.is_empty() {
    DEFAULT_TENANT
  } else {
    cfg.engine.keyspace.as_str()
  };
  let mock = MockValkey::new(prefix);
  let store: ValkeyTenantStore<MockTiKvClient> = TiKvTenantStore::new(mock.client(prefix));
  let passwd = var("ANYDB_VALKEY_PASSWORD").ok();
  let auth = Rc::new(seeded_auth(
    AUTH_TENANT_CAP,
    store,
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
  SHARED.with(|slot| *slot.borrow_mut() = Some(Rc::clone(&shared)));
  Ok(shared)
}

/// Binds the plaintext and TLS listeners of the Valkey engine.
pub(crate) async fn spawn_listener_li(ctx: MockListenerCtx<'_>) -> Result<Vec<ListenerHandle>> {
  let MockListenerCtx {
    cfg,
    engine_cfg,
    scope,
    cluster_node_id,
    lease_slot,
    stop,
    stat_li,
  } = ctx;
  let shared = shared_valkey(cfg, cluster_node_id, lease_slot, stop)?;
  let prefix = if cfg.engine.keyspace.is_empty() {
    DEFAULT_TENANT
  } else {
    cfg.engine.keyspace.as_str()
  };
  let node_id = u64::from(cluster_node_id);
  let plain = build_server(&shared, prefix, node_id);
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
    let tls = build_server(&shared, prefix, node_id).with_tls(tls_acceptor(cfg, scope)?);
    handle_li.push(spawn_listener(addr, tls, stop, stat_li)?);
  }
  Ok(handle_li)
}

/// Builds one server sharing the auth plane, session table and data backend.
fn build_server(shared: &SharedValkey, prefix: &str, node_id: u64) -> ValkeyServer<MockTiKvClient> {
  ValkeyServer::new(
    Rc::clone(&shared.auth),
    shared.mock.client(prefix),
    ValkeyKeyspace::new(shared.mock.keyspace_id, prefix),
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
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let hook = server.hook();
  let worker_stop = stop.clone();
  let mut core = CoreServer::build(listener, server, hook, core_cfg(), worker_stop.clone())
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
