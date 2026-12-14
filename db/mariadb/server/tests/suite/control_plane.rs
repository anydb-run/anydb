//! Control-plane separation, role allocation and bounded directory residency.

use anydb_base::{RoleId, TenantId, TimeoutBudget};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_server::engine::{MariaDbEngine, RESIDENT_TENANT_CAP};
use anydb_tenant::TiKvTenantStore;

/// Engine plus its control-plane store and a data-plane probe.
type SplitEngine = (
  MariaDbEngine<MockTiKvClient>,
  TiKvTenantStore<MockTiKvClient>,
  TiKvTenantStore<MockTiKvClient>,
);

/// Builds one engine whose control plane and data plane use distinct keyspaces.
fn split_engine(cluster: &MockCluster) -> SplitEngine {
  cluster.add_keyspace("anydb_sys");
  let data_codec = cluster.codec("anydb").expect("data keyspace");
  let sys_codec = cluster.codec("anydb_sys").expect("sys keyspace");
  let data = MockTiKvClient::new(cluster.clone(), data_codec);
  let sys = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), sys_codec));
  let probe = TiKvTenantStore::new(data.clone());
  let engine =
    MariaDbEngine::try_from_backend(data.clone(), data, sys.clone()).expect("storage engine");
  (engine, sys, probe)
}

#[hio::test]
async fn tenant_rows_land_in_the_sys_keyspace_only() {
  let cluster = MockCluster::new();
  let (engine, sys, data_probe) = split_engine(&cluster);
  let budget = TimeoutBudget::empty();
  let tenant_id = TenantId::new(9);

  engine
    .ensure_database(tenant_id, "appdb", budget)
    .await
    .expect("create database");

  assert!(
    sys
      .get_tenant(tenant_id, budget)
      .await
      .expect("sys tenant read")
      .is_some(),
    "the tenant row must live in the control plane"
  );
  assert!(
    data_probe
      .get_tenant(tenant_id, budget)
      .await
      .expect("data tenant read")
      .is_none(),
    "the data keyspace must stay free of control-plane rows"
  );
}

#[hio::test]
async fn database_owner_roles_come_from_the_id_allocator() {
  let cluster = MockCluster::new();
  let (engine, _sys, _probe) = split_engine(&cluster);
  let budget = TimeoutBudget::empty();
  let tenant_id = TenantId::new(3);

  let first = engine
    .ensure_database(tenant_id, "alpha", budget)
    .await
    .expect("first database");
  let second = engine
    .ensure_database(tenant_id, "beta", budget)
    .await
    .expect("second database");

  assert_ne!(first.owner_role_id, RoleId::new(0));
  assert_ne!(
    first.owner_role_id, second.owner_role_id,
    "every database must own a freshly allocated role id"
  );
}

#[hio::test]
async fn directory_residency_is_bounded_and_reloads_evicted_tenants() {
  let cluster = MockCluster::new();
  let (engine, _sys, _probe) = split_engine(&cluster);
  let budget = TimeoutBudget::empty();
  let tenant_cnt = RESIDENT_TENANT_CAP + 1;

  for raw in 1..=tenant_cnt {
    let tenant_id = TenantId::new(raw as u64);
    engine
      .ensure_database(tenant_id, "db", budget)
      .await
      .expect("create database");
  }

  assert_eq!(
    engine.directory().resident_tenant_cnt(),
    RESIDENT_TENANT_CAP,
    "the resident tenant set must stay bounded"
  );
  let first = TenantId::new(1);
  assert!(
    engine.database(first, "db").is_none(),
    "the oldest tenant must be evicted"
  );

  engine
    .ensure_tenant(first, budget)
    .await
    .expect("reload evicted tenant");
  assert!(
    engine.database(first, "db").is_some(),
    "an evicted tenant must reload from the catalog"
  );
  assert!(
    engine.database(TenantId::new(2), "db").is_none(),
    "reloading one tenant evicts the next oldest one"
  );
  assert_eq!(
    engine.directory().resident_tenant_cnt(),
    RESIDENT_TENANT_CAP,
    "reloading must not grow the resident set past the bound"
  );
}
