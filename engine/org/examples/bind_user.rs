//! Bind two explicitly chosen logins before accepting connections.
use std::error;

use anydb_base::{AuthCredential, EngineKind, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{DEFAULT_ROLE_OID, EngineBootstrapReq, TiKvOrgStore, bootstrap_default_engine};
use hio::MockRuntime;

fn main() -> Result<(), Box<dyn error::Error>> {
  MockRuntime::new()?.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let keyspace_id = codec.id();
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster, codec));
    let budget = TimeoutBudget::empty();
    let mut req = EngineBootstrapReq {
      engine: EngineKind::Pg,
      org_name: "acme",
      keyspace_id,
      role_name: "orders",
      role_oid: DEFAULT_ROLE_OID,
      role_scope: RoleScope::DatabaseScoped,
      credential: AuthCredential::ScramSha256(b"mock-verifier".to_vec()),
      can_create_db: false,
      can_create_role: false,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    let org = bootstrap_default_engine(&store, &req, || false).await?;
    req.engine = EngineKind::Valkey;
    req.role_name = "cache";
    req.credential = AuthCredential::ValkeySha256([5; 32]);
    assert_eq!(bootstrap_default_engine(&store, &req, || false).await?, org);
    let pg = store
      .get_role_by_name(org, EngineKind::Pg, "orders", budget)
      .await?
      .ok_or("missing orders login")?;
    let vk = store
      .get_role_by_name(org, EngineKind::Valkey, "cache", budget)
      .await?
      .ok_or("missing cache login")?;
    let (owner, _) = store.create_user(org, "owner", None, budget).await?;
    store
      .bind_login(org, owner.user_id, pg.engine, pg.role_id, budget)
      .await?;
    store
      .bind_login(org, owner.user_id, vk.engine, vk.role_id, budget)
      .await?;
    Ok(())
  })
}
