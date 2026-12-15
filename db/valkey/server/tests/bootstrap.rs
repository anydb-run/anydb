//! Regression tests for idempotent Valkey default-tenant bootstrapping.

mod support;
use core::time::Duration;
use std::time::Instant;

use anydb_base::{
  AuthCredential, EngineKind, KeyspaceId, RoleId, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_engine_spi::EngineLoginReq;
use anydb_net::Shutdown;
use anydb_tenant::{EnabledEngineSet, TenantLoader, TenantMeta, TenantRole};
use anydb_valkey_server::{ValkeyBootstrapReq, bootstrap_default_valkey, sha256};
use hio_sync::AbortSource;
use hipstr::LocalHipStr;
use support::{
  block_on,
  snapshot::{MockAuthPlane, tenant_store},
};

fn request<'a>(tenant_name: &'a str, keyspace_id: KeyspaceId) -> ValkeyBootstrapReq<'a> {
  ValkeyBootstrapReq {
    tenant_name,
    keyspace_id,
    password: Some("secret"),
    timeout_ceiling: TimeoutCeiling::default(),
  }
}

#[test]
fn bootstrap_default_valkey_seeds_once_and_never_overwrites_existing_role() {
  let store = tenant_store();
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");
  let first = request("anydb", keyspace_id);
  block_on(bootstrap_default_valkey(&store, &first, &Shutdown::new())).expect("initial bootstrap");

  // Re-running with a different password must keep the persisted verifier intact.
  let second = ValkeyBootstrapReq {
    password: Some("override"),
    ..request("anydb", keyspace_id)
  };
  block_on(bootstrap_default_valkey(&store, &second, &Shutdown::new())).expect("idempotent retry");

  let auth = MockAuthPlane::with_tikv_node(8, store, 1, 0)
    .expect("auth plane")
    .with_default_tenant("anydb");
  let abort = AbortSource::new();
  let user = block_on(auth.resolve_with_host(
    &EngineLoginReq {
      engine: EngineKind::Valkey,
      role_name: "default",
      database_name: "0",
      tenant_hint: None,
      sni_host: None,
      is_tls: false,
      default_tenant: None,
    },
    None,
    TimeoutBudget::empty(),
    &abort.token(),
  ))
  .expect("default user must resolve from persisted sys plane");

  assert_eq!(user.auth.identity.tenant_name.as_str(), "anydb");
  assert_eq!(user.auth.identity.role_name.as_str(), "default");
  assert_eq!(
    user.auth.credential,
    AuthCredential::ValkeySha256(sha256(b"secret"))
  );
}

#[test]
fn bootstrap_never_overwrites_the_existing_tenant_policy() {
  let store = tenant_store();
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");
  let strict = TimeoutCeiling::strict_multi_tenant();
  let first = ValkeyBootstrapReq {
    timeout_ceiling: strict,
    ..request("anydb", keyspace_id)
  };
  block_on(bootstrap_default_valkey(&store, &first, &Shutdown::new())).expect("initial bootstrap");

  // A later operator change from another node must not replace the persisted
  // ceiling with the deployment default.
  let second = request("anydb", keyspace_id);
  block_on(bootstrap_default_valkey(&store, &second, &Shutdown::new())).expect("idempotent retry");

  let snapshot = block_on(store.load_by_name("anydb", TimeoutBudget::empty()))
    .expect("load default tenant")
    .expect("default tenant must exist");
  assert_eq!(snapshot.meta.timeout_ceiling, strict);
}

fn admin_role(tenant_id: TenantId, role_id: RoleId) -> TenantRole {
  TenantRole {
    user_id: None,
    tenant_id,
    role_id,
    engine: EngineKind::Valkey,
    pg_oid: 20,
    name: LocalHipStr::from("admin"),
    credential: AuthCredential::None,
    scope: RoleScope::TenantAdmin,
    allowed_db_id: None,
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling::default(),
  }
}

#[test]
fn bootstrap_places_default_when_role_id_one_is_taken() {
  let store = tenant_store();
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");
  let req = request("anydb", keyspace_id);
  block_on(bootstrap_default_valkey(&store, &req, &Shutdown::new())).expect("initial bootstrap");
  let tenant_id = block_on(store.load_by_name("anydb", TimeoutBudget::empty()))
    .expect("load default tenant")
    .expect("default tenant must exist")
    .meta
    .tenant_id;

  // Replace the seeded default with an unrelated role that owns `RoleId(1)`.
  let default_id = RoleId::new(1);
  block_on(store.drop_role(
    tenant_id,
    EngineKind::Valkey,
    default_id,
    TimeoutBudget::empty(),
  ))
  .expect("drop seeded default role");
  block_on(store.create_role(&admin_role(tenant_id, default_id), TimeoutBudget::empty()))
    .expect("claim role id one");

  block_on(bootstrap_default_valkey(&store, &req, &Shutdown::new())).expect("recover default role");
  let seeded = block_on(store.get_role_by_name(
    tenant_id,
    EngineKind::Valkey,
    "default",
    TimeoutBudget::empty(),
  ))
  .expect("resolve default role")
  .expect("default role must exist");
  assert_ne!(seeded.role_id, default_id);

  // A further pass keeps the recovered identifier instead of probing again.
  block_on(bootstrap_default_valkey(&store, &req, &Shutdown::new()))
    .expect("idempotent retry after recovery");
  let again = block_on(store.get_role_by_name(
    tenant_id,
    EngineKind::Valkey,
    "default",
    TimeoutBudget::empty(),
  ))
  .expect("resolve default role")
  .expect("default role must exist");
  assert_eq!(again.role_id, seeded.role_id);
}

#[test]
fn bootstrap_fails_fast_on_a_tenant_name_owned_by_another_tenant() {
  let store = tenant_store();
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");
  let foreign = TenantMeta {
    tenant_id: TenantId::new(9_999),
    name: LocalHipStr::from("anydb"),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    require_tls: false,
    enabled_engine_set: EnabledEngineSet::ALL,
  };
  block_on(store.ensure_tenant(&foreign, TimeoutBudget::empty())).expect("foreign tenant");

  let req = request("anydb", keyspace_id);
  let started = Instant::now();
  let err = block_on(bootstrap_default_valkey(&store, &req, &Shutdown::new()))
    .expect_err("a foreign name owner is fatal");
  // A fatal rejection returns without sleeping through the retry budget.
  assert!(started.elapsed() < Duration::from_secs(1));
  assert!(err.to_string().contains("tenant name"));
}

#[test]
fn bootstrap_stops_when_the_shutdown_latch_is_hit() {
  let store = tenant_store();
  let stop = Shutdown::new();
  stop.trigger();
  let req = request("anydb", KeyspaceId::new(1).expect("valid keyspace id"));
  let err = block_on(bootstrap_default_valkey(&store, &req, &stop))
    .expect_err("a latched shutdown aborts the bootstrap");
  assert!(err.to_string().contains("canceled"));
}
