//! Static generic instantiation over a concrete simulator client.
//!
//! The suite never names `KvBackend`: it builds the server, the tenant store
//! and the session directly over `MockTiKvClient`, proving the Valkey engine
//! core is monomorphised on `KvClient` alone.

use anydb_base::TenantId;
mod support;

use anydb_base::{
  AuthCredential, EngineKind, KeyspaceId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling, Tso,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::{KeyspaceCodec, MockCluster, MockTiKvClient};
use anydb_net::Shutdown;
use anydb_tenant::{
  EnabledEngineSet, EngineAllocation, TenantLoader, TenantMeta, TenantRole, TenantSnapshot,
  TiKvTenantStore,
};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  SessionControl, ValkeyAuth, ValkeyBootstrapReq, ValkeyServer, ValkeySession, ValkeyTenantStore,
  bootstrap_default_valkey,
};
use anydb_valkey_store::ValkeyKeyspace;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;
use support::block_on;

/// Default tenant seeded by the static generic auth plane.
const TENANT: &str = "anydb";

/// Creates a mock cluster plus its first keyspace identifier.
fn mock_cluster(name: &str) -> (MockCluster, KeyspaceId) {
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace(name).id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  (cluster, keyspace_id)
}

/// Builds the resident `<prefix>_sys` snapshot of the default tenant.
fn tenant_snapshot(tenant: &str) -> TenantSnapshot {
  let tenant_id = TenantId::new(1);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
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
    role_li: vec![TenantRole {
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
      credential: AuthCredential::None,
      bypass_rls: false,
      can_login: true,
      timeout_ceiling: TimeoutCeiling::default(),
      conn_limit: -1,
      valid_until_us: None,
    }],
    acl_li: Vec::new(),
    binding_li: Vec::new(),
  }
}

/// Resolves the seeded default role and authenticates one session.
fn login(server: &ValkeyServer<MockTiKvClient>, tenant: &str) -> ValkeySession {
  let req = EngineLoginReq {
    engine: EngineKind::Valkey,
    role_name: "default",
    database_name: "0",
    tenant_hint: Some(tenant),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(tenant),
  };
  let abort = AbortSource::new();
  let lookup = block_on(EngineAuthSpi::resolve_auth(
    server.auth(),
    &req,
    TimeoutBudget::empty(),
    &abort.token(),
  ))
  .expect("static generic login");
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  session.authenticate(lookup);
  session
}

/// Executes one command and returns its encoded RESP reply.
fn execute(
  server: &ValkeyServer<MockTiKvClient>,
  session: &mut ValkeySession,
  arg_li: &[&[u8]],
) -> Vec<u8> {
  let arg_li: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.to_vec()).collect();
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let control = block_on(server.execute(session, &arg_li, &mut out, &abort.token()))
    .expect("static generic command");
  assert_eq!(
    control,
    SessionControl::Continue,
    "command unexpectedly asked to close the connection"
  );
  out.as_slice().to_vec()
}

/// Builds one server over a snapshot-installed auth plane.
fn snapshot_server(name: &str) -> (ValkeyServer<MockTiKvClient>, MockCluster) {
  let (cluster, keyspace_id) = mock_cluster(name);
  let codec = KeyspaceCodec::new(keyspace_id, name);
  let control_client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let data_client = MockTiKvClient::new(cluster.clone(), codec);
  let store: ValkeyTenantStore<MockTiKvClient> = TiKvTenantStore::new(control_client);
  let auth = ValkeyAuth::with_tikv_node(8, store, 1, 0)
    .expect("static generic auth")
    .with_default_tenant(TENANT);
  auth
    .install_snapshot(tenant_snapshot(TENANT))
    .expect("static generic snapshot");
  let server =
    ValkeyServer::with_auth(auth).with_backend(data_client, ValkeyKeyspace::new(keyspace_id, name));
  (server, cluster)
}

#[test]
fn static_generic_server_runs_real_commands() {
  let (server, _cluster) = snapshot_server("static");
  let mut session = login(&server, TENANT);

  let set = execute(&server, &mut session, &[b"SET", b"greeting", b"hello"]);
  assert_eq!(set, b"+OK\r\n");

  let get = execute(&server, &mut session, &[b"GET", b"greeting"]);
  assert_eq!(get, b"$5\r\nhello\r\n");

  let eval = execute(
    &server,
    &mut session,
    &[
      b"EVAL",
      b"return redis.call('SET', KEYS[1], ARGV[1])",
      b"1",
      b"lua-key",
      b"lua-value",
    ],
  );
  assert_eq!(eval, b"+OK\r\n");

  let lua_get = execute(&server, &mut session, &[b"GET", b"lua-key"]);
  assert_eq!(lua_get, b"$9\r\nlua-value\r\n");
}

#[test]
fn static_generic_bootstrap_seeds_the_durable_default_tenant() {
  let (cluster, keyspace_id) = mock_cluster("bootstrap");
  let codec = KeyspaceCodec::new(keyspace_id, "bootstrap");
  let client = MockTiKvClient::new(cluster, codec);
  let store: ValkeyTenantStore<MockTiKvClient> = TiKvTenantStore::new(client);
  let req = ValkeyBootstrapReq {
    tenant_name: TENANT,
    keyspace_id,
    password: None,
    timeout_ceiling: TimeoutCeiling::default(),
  };
  block_on(bootstrap_default_valkey(&store, &req, &Shutdown::new()))
    .expect("bootstrap default tenant");

  let tenant = block_on(store.load_by_name(TENANT, TimeoutBudget::empty()))
    .expect("tenant load")
    .expect("bootstrap created the default tenant");
  assert_eq!(tenant.meta.name.as_str(), TENANT);

  let auth = ValkeyAuth::with_tikv_node(8, store.clone(), 1, 0).expect("static generic auth");
  let req = EngineLoginReq {
    engine: EngineKind::Valkey,
    role_name: "default",
    database_name: "0",
    tenant_hint: Some(TENANT),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(TENANT),
  };
  let abort = AbortSource::new();
  block_on(EngineAuthSpi::resolve_auth(
    &auth,
    &req,
    TimeoutBudget::empty(),
    &abort.token(),
  ))
  .expect("bootstrap default role logs in");
}

#[test]
fn static_generic_flush_all_drops_every_database() {
  let (server, _cluster) = snapshot_server("flush");
  let mut session = login(&server, TENANT);
  let set = execute(&server, &mut session, &[b"SET", b"flush-key", b"value"]);
  assert_eq!(set, b"+OK\r\n");

  let flushed = execute(&server, &mut session, &[b"FLUSHALL"]);
  assert_eq!(flushed, b"+OK\r\n");

  let get = execute(&server, &mut session, &[b"GET", b"flush-key"]);
  assert_eq!(get, b"$-1\r\n");
}
