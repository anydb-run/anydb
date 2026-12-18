//! Add-only org seeding used by protocol cold-start bootstraps.
use std::error;

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{EnabledEngineSet, Error, OrgLoader, OrgMeta, TiKvOrgStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn meta(org_id: u64, name: &str) -> OrgMeta {
  OrgMeta {
    org_id: OrgId::new(org_id),
    name: name.into(),
    timeout_ceiling: TimeoutCeiling::strict_multi_org(),
    max_conn: 32,
    require_tls: true,
    suspended: false,
    enabled_engine_set: EnabledEngineSet::ALL,
  }
}

#[test]
fn ensure_org_returns_the_persisted_policy_without_overwriting_it() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster, codec));
    let first = meta(7, "acme");
    assert_eq!(
      store.ensure_org(&first, TimeoutBudget::empty()).await?,
      first
    );

    // A deployment default must never replace an operator policy.
    let second = OrgMeta {
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      suspended: false,
      enabled_engine_set: EnabledEngineSet::ALL,
      ..first.clone()
    };
    assert_eq!(
      store.ensure_org(&second, TimeoutBudget::empty()).await?,
      first
    );

    let snapshot = store
      .load_by_id(OrgId::new(7), TimeoutBudget::empty())
      .await?
      .expect("org must exist");
    assert_eq!(snapshot.meta, first);
    // Seeding an org row must not invent allocation, role, ACL or binding rows.
    assert!(snapshot.allocation_li.is_empty());
    assert!(snapshot.role_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ensure_org_never_renames_an_existing_org() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster, codec));
    let first = meta(7, "acme");
    store.ensure_org(&first, TimeoutBudget::empty()).await?;

    let renamed = meta(7, "globex");
    assert_eq!(
      store.ensure_org(&renamed, TimeoutBudget::empty()).await?,
      first
    );
    assert!(
      store
        .load_by_name("globex", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert!(
      store
        .load_by_name("acme", TimeoutBudget::empty())
        .await?
        .is_some()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ensure_org_rejects_a_name_owned_by_another_org() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster, codec));
    store
      .ensure_org(&meta(7, "acme"), TimeoutBudget::empty())
      .await?;

    let err = store
      .ensure_org(&meta(8, "acme"), TimeoutBudget::empty())
      .await
      .expect_err("a claimed routing name must fail");
    assert!(matches!(
      err,
      Error::OrgNameTaken { ref name, owner_id }
        if name == "acme" && owner_id == OrgId::new(7)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn external_binding_survives_rename_and_separates_sites() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster, codec);
    let store = TiKvOrgStore::new(client.clone());
    let budget = TimeoutBudget::empty();
    assert_eq!(store.lookup_bound_org(1, 42, budget).await?, None);
    let id = store.ensure_bound_org(1, 42, budget).await?;
    let other = store.ensure_bound_org(2, 42, budget).await?;
    assert_ne!(id, other);
    let renamed = meta(id.get(), "renamed");
    store.upsert_org(&renamed, budget).await?;
    let reopened = TiKvOrgStore::new(client);
    assert_eq!(reopened.ensure_bound_org(1, 42, budget).await?, id);
    assert_eq!(reopened.lookup_bound_org(2, 42, budget).await?, Some(other));
    assert_eq!(reopened.get_org(id, budget).await?, Some(renamed));
    assert_eq!(reopened.list_org_li(budget).await?.len(), 2);
    Ok(())
  })
}
