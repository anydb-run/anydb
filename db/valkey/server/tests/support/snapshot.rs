//! Tenant snapshots and verifier material shared by the Valkey suites.

use std::rc::Rc;

use anydb_base::{
  AuthCredential, EngineKind, KeyspaceId, RoleId, RoleScope, TenantId, TimeoutCeiling, Tso,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tenant::{
  AclRecord, EnabledEngineSet, EngineAllocation, TenantMeta, TenantRole, TenantSnapshot,
  TiKvTenantStore,
};

/// Builds a plane seeded with `tenant` and a `default` Valkey role.
///
/// This in-memory snapshot exists only for the deterministic daemon and the
/// multi-peer HA suites; a production listener loads `<prefix>_sys` instead.
#[must_use]
pub fn seeded_auth(
  cap: usize,
  store: MockTenantStore,
  tenant: &str,
  password: Option<&str>,
  cluster_node_id: u32,
  core_id: u32,
) -> MockAuthPlane {
  let auth = ValkeyAuth::with_tikv_node(cap, store, cluster_node_id, core_id)
    .expect("auth plane")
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
        name: LocalHipStr::from(tenant.to_owned()),
        timeout_ceiling: TimeoutCeiling::default(),
        max_conn: 0,
        require_tls: false,
        enabled_engine_set: enabled,
      },
      commit_ts: Tso::ZERO,
      allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::Valkey, 1, 0)],
      role_li: vec![TenantRole {
        user_id: None,
        tenant_id,
        engine: EngineKind::Valkey,
        role_id: RoleId::new(1),
        pg_oid: 10,
        name: LocalHipStr::from("default"),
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
    .expect("seeded snapshot");
  auth
}
use anydb_valkey_server::{
  NoopWake, ValkeyAuth, ValkeyAuthPlane, ValkeyBackend, ValkeyServer, ValkeyTenantStore, sha256,
};
use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyKeyspace};
use hipstr::LocalHipStr;

/// Cluster node identifier of the fixture auth plane.
const FIXTURE_NODE_ID: u32 = 1;
/// Worker core identifier of the fixture auth plane.
const FIXTURE_CORE_ID: u32 = 0;

/// Tenant control-plane store bound to the simulator client.
pub type MockTenantStore = ValkeyTenantStore<MockTiKvClient>;

/// Login plane bound to the simulator client.
pub type MockAuthPlane = ValkeyAuthPlane<MockTiKvClient>;

/// Server over the simulator client and mock keyspace PD.
pub type MockServer = ValkeyServer<MockTiKvClient, NoopWake, MockCluster>;

/// Builds one mock-backed tenant control-plane store.
#[must_use]
pub fn tenant_store() -> MockTenantStore {
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  TiKvTenantStore::new(MockTiKvClient::new(
    cluster,
    KeyspaceCodec::new(keyspace_id, "valkey"),
  ))
}

/// Builds one auth plane over a fresh mock tenant store.
#[must_use]
pub fn auth_plane(cap: usize) -> MockAuthPlane {
  ValkeyAuth::with_tikv_node(cap, tenant_store(), FIXTURE_NODE_ID, FIXTURE_CORE_ID)
    .expect("auth plane")
}

/// Builds one fresh mock data client and keyspace under `prefix`.
#[must_use]
pub fn data_backend(prefix: &str) -> (MockTiKvClient, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace(prefix).id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  let client = MockTiKvClient::new(cluster, KeyspaceCodec::new(keyspace_id, prefix));
  (client, ValkeyKeyspace::new(keyspace_id, prefix))
}

/// Builds a server over one auth plane and a fresh mock data keyspace.
#[must_use]
pub fn server_from(auth: MockAuthPlane) -> MockServer {
  server_shared(Rc::new(auth))
}

/// Builds a server over a shared auth plane and a fresh mock data keyspace.
#[must_use]
pub fn server_shared(auth: Rc<MockAuthPlane>) -> MockServer {
  let (client, keyspace) = data_backend("valkey");
  let cluster = client.cluster().clone();
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    client,
    keyspace,
    STRING_CHUNK_BYTES,
    cluster,
  ));
  ValkeyServer::with_backend(auth, backend)
}

/// Builds a server over one auth plane, client and keyspace.
#[must_use]
pub fn server_data(
  auth: MockAuthPlane,
  client: MockTiKvClient,
  keyspace: ValkeyKeyspace,
) -> MockServer {
  let cluster = client.cluster().clone();
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    client,
    keyspace,
    STRING_CHUNK_BYTES,
    cluster,
  ));
  ValkeyServer::with_backend(Rc::new(auth), backend)
}

/// Builds a fully initialized server over a fresh per-core auth plane.
#[must_use]
pub fn server() -> MockServer {
  server_from(auth_plane(8))
}

/// Builds a server whose store commands run against a live mock data keyspace.
#[must_use]
pub fn server_with_store() -> MockServer {
  let cluster = super::cluster::new_cluster();
  let auth = ValkeyAuth::with_tikv_node(
    8,
    super::cluster::tenant_store(&cluster, "valkey"),
    FIXTURE_NODE_ID,
    FIXTURE_CORE_ID,
  )
  .expect("auth plane");
  super::cluster::attach(&cluster, Rc::new(auth), "valkey")
}

/// Routing tenant of the fixture catalog.
pub const TENANT: &str = "acme";
/// Login role of the fixture catalog.
pub const USER: &str = "alice";
/// Default role of the fixture catalog.
pub const DEFAULT_USER: &str = "default";
/// Plain password behind every verifier.
pub const PASSWORD: &str = "secret";
/// Tenant identifier of the fixture catalog.
pub const TENANT_ID: u64 = 7;
/// Role identifier of the named account.
pub const ROLE_ID: u64 = 11;
/// Role identifier of the default account.
pub const DEFAULT_ROLE_ID: u64 = 12;

/// Stored SHA-256 verifier of [`PASSWORD`].
#[must_use]
pub fn credential() -> AuthCredential {
  AuthCredential::ValkeySha256(sha256(PASSWORD.as_bytes()))
}

/// Builds one tenant snapshot with the given ACL clauses on [`USER`].
#[must_use]
pub fn snapshot(acl_li: &[&str]) -> TenantSnapshot {
  let tenant_id = TenantId::new(TENANT_ID);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  let acl_record_li = acl_li
    .iter()
    .map(|pattern| AclRecord {
      tenant_id,
      engine: EngineKind::Valkey,
      role_id: RoleId::new(ROLE_ID),
      pattern: LocalHipStr::from((*pattern).to_owned()),
      flag: 0,
      credential: AuthCredential::None,
    })
    .collect();
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: LocalHipStr::from(TENANT),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: enabled,
    },
    commit_ts: Tso::ZERO,
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::Valkey, 1, 0)],
    role_li: vec![
      role(tenant_id, RoleId::new(ROLE_ID), USER),
      role(tenant_id, RoleId::new(DEFAULT_ROLE_ID), DEFAULT_USER),
    ],
    acl_li: acl_record_li,
    binding_li: Vec::new(),
  }
}

/// Builds one tenant snapshot holding a single named login role.
#[must_use]
pub fn tenant_snapshot(
  tenant: &str,
  tenant_id_raw: u64,
  role_id_raw: u64,
  user: &str,
  acl_li: &[&str],
) -> TenantSnapshot {
  let tenant_id = TenantId::new(tenant_id_raw);
  let role_id = RoleId::new(role_id_raw);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  let acl_record_li = acl_li
    .iter()
    .map(|pattern| AclRecord {
      tenant_id,
      engine: EngineKind::Valkey,
      role_id,
      pattern: LocalHipStr::from((*pattern).to_owned()),
      flag: 0,
      credential: AuthCredential::None,
    })
    .collect();
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: LocalHipStr::from(tenant.to_owned()),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: enabled,
    },
    commit_ts: Tso::ZERO,
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::Valkey, 1, 0)],
    role_li: vec![role(tenant_id, role_id, user)],
    acl_li: acl_record_li,
    binding_li: Vec::new(),
  }
}

/// Builds a local auth plane with two tenants sharing one verifier.
#[must_use]
pub fn auth_two_tenant() -> MockAuthPlane {
  let auth = auth_plane(8).with_default_tenant(TENANT);
  auth
    .install_snapshot(tenant_snapshot(TENANT, TENANT_ID, ROLE_ID, USER, &[]))
    .expect("valid ACL snapshot");
  auth
    .install_snapshot(tenant_snapshot("globex", 8, 21, "bob", &[]))
    .expect("valid ACL snapshot");
  auth
}

/// Builds one login role with the shared verifier.
fn role(tenant_id: TenantId, role_id: RoleId, name: &str) -> TenantRole {
  TenantRole {
    user_id: None,
    tenant_id,
    role_id,
    engine: EngineKind::Valkey,
    pg_oid: 0,
    allowed_db_id: None,
    can_create_db: false,
    can_create_role: false,
    name: LocalHipStr::from(name.to_owned()),
    credential: credential(),
    scope: RoleScope::DatabaseScoped,
    can_login: true,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling::default(),
  }
}

/// Builds a local auth plane serving the fixture snapshot.
#[must_use]
pub fn auth(acl_li: &[&str]) -> MockAuthPlane {
  auth_with_limit(acl_li, 0)
}

/// Builds a local auth plane whose tenant caps its connection count.
#[must_use]
pub fn auth_with_limit(acl_li: &[&str], max_conn: u32) -> MockAuthPlane {
  let auth = auth_plane(8).with_default_tenant(TENANT);
  let mut snapshot = snapshot(acl_li);
  snapshot.meta.max_conn = max_conn;
  auth.install_snapshot(snapshot).expect("valid ACL snapshot");
  auth
}
