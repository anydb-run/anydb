//! Control-plane separation, role allocation and bounded directory residency.

use anydb_base::{OrgId, RoleId, TimeoutBudget};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_server::engine::{MariaDbEngine, RESIDENT_ORG_CAP};
use anydb_org::TiKvOrgStore;

/// Engine plus its control-plane store and a data-plane probe.
type SplitEngine = (
  MariaDbEngine<MockTiKvClient>,
  TiKvOrgStore<MockTiKvClient>,
  TiKvOrgStore<MockTiKvClient>,
);

/// Builds one engine whose control plane and data plane use distinct keyspaces.
fn split_engine(cluster: &MockCluster) -> SplitEngine {
  cluster.add_keyspace("anydb_sys");
  let data_codec = cluster.codec("anydb").expect("data keyspace");
  let sys_codec = cluster.codec("anydb_sys").expect("sys keyspace");
  let data = MockTiKvClient::new(cluster.clone(), data_codec);
  let sys = TiKvOrgStore::new(MockTiKvClient::new(cluster.clone(), sys_codec));
  let probe = TiKvOrgStore::new(data.clone());
  let engine =
    MariaDbEngine::try_from_backend(data.clone(), data, sys.clone()).expect("storage engine");
  (engine, sys, probe)
}

#[hio::test]
async fn org_rows_land_in_the_sys_keyspace_only() {
  let cluster = MockCluster::new();
  let (engine, sys, data_probe) = split_engine(&cluster);
  let budget = TimeoutBudget::empty();
  let org_id = OrgId::new(9);

  engine
    .ensure_database(org_id, "appdb", budget)
    .await
    .expect("create database");

  assert!(
    sys
      .get_org(org_id, budget)
      .await
      .expect("sys org read")
      .is_some(),
    "the org row must live in the control plane"
  );
  assert!(
    data_probe
      .get_org(org_id, budget)
      .await
      .expect("data org read")
      .is_none(),
    "the data keyspace must stay free of control-plane rows"
  );
}

#[hio::test]
async fn database_owner_roles_come_from_the_id_allocator() {
  let cluster = MockCluster::new();
  let (engine, _sys, _probe) = split_engine(&cluster);
  let budget = TimeoutBudget::empty();
  let org_id = OrgId::new(3);

  let first = engine
    .ensure_database(org_id, "alpha", budget)
    .await
    .expect("first database");
  let second = engine
    .ensure_database(org_id, "beta", budget)
    .await
    .expect("second database");

  assert_ne!(first.owner_role_id, RoleId::new(0));
  assert_ne!(
    first.owner_role_id, second.owner_role_id,
    "every database must own a freshly allocated role id"
  );
}

#[hio::test]
async fn directory_residency_is_bounded_and_reloads_evicted_orgs() {
  let cluster = MockCluster::new();
  let (engine, _sys, _probe) = split_engine(&cluster);
  let budget = TimeoutBudget::empty();
  let org_cnt = RESIDENT_ORG_CAP + 1;

  for raw in 1..=org_cnt {
    let org_id = OrgId::new(raw as u64);
    engine
      .ensure_database(org_id, "db", budget)
      .await
      .expect("create database");
  }

  assert_eq!(
    engine.directory().resident_org_cnt(),
    RESIDENT_ORG_CAP,
    "the resident org set must stay bounded"
  );
  let first = OrgId::new(1);
  assert!(
    engine.database(first, "db").is_none(),
    "the oldest org must be evicted"
  );

  engine
    .ensure_org(first, budget)
    .await
    .expect("reload evicted org");
  assert!(
    engine.database(first, "db").is_some(),
    "an evicted org must reload from the catalog"
  );
  assert!(
    engine.database(OrgId::new(2), "db").is_none(),
    "reloading one org evicts the next oldest one"
  );
  assert_eq!(
    engine.directory().resident_org_cnt(),
    RESIDENT_ORG_CAP,
    "reloading must not grow the resident set past the bound"
  );
}
