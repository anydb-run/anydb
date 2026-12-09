//! Regression tests for idempotent Valkey default-tenant bootstrapping.

mod support;

use anydb_base::{AuthCredential, EngineKind, KeyspaceId, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::EngineLoginReq;
use anydb_valkey_server::{ValkeyAuth, ValkeyBootstrapReq, bootstrap_default_valkey, sha256};
use hio_sync::AbortSource;
use support::{block_on, snapshot::tenant_store};

#[test]
fn bootstrap_default_valkey_seeds_once_and_never_overwrites_existing_role() {
  let store = tenant_store();
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");
  let first = ValkeyBootstrapReq {
    tenant_name: "anydb",
    keyspace_id,
    password: Some("secret"),
    timeout_ceiling: TimeoutCeiling::default(),
  };
  block_on(bootstrap_default_valkey(&store, &first)).expect("initial bootstrap");

  // Re-running with a different password must keep the persisted verifier intact.
  let second = ValkeyBootstrapReq {
    tenant_name: "anydb",
    keyspace_id,
    password: Some("override"),
    timeout_ceiling: TimeoutCeiling::default(),
  };
  block_on(bootstrap_default_valkey(&store, &second)).expect("idempotent retry");

  let auth = ValkeyAuth::with_tikv_node(8, store, 1, 0)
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
    user.credential,
    AuthCredential::ValkeySha256(sha256(b"secret"))
  );
}
