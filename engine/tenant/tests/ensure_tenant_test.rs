//! Add-only tenant seeding used by protocol cold-start bootstraps.
use anydb_kv_mock::{MockCluster, MockTiKvClient};

use std::error;

use anydb_base::{TenantId, TimeoutBudget, TimeoutCeiling};

use anydb_tenant::{EnabledEngineSet, Error, TenantLoader, TenantMeta, TiKvTenantStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn meta(tenant_id: u64, name: &str) -> TenantMeta {
  TenantMeta {
    tenant_id: TenantId::new(tenant_id),
    name: name.into(),
    timeout_ceiling: TimeoutCeiling::strict_multi_tenant(),
    max_conn: 32,
    require_tls: true,
    enabled_engine_set: EnabledEngineSet::ALL,
  }
}

#[test]
fn ensure_tenant_returns_the_persisted_policy_without_overwriting_it() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    let first = meta(7, "acme");
    assert_eq!(
      store.ensure_tenant(&first, TimeoutBudget::empty()).await?,
      first
    );

    // A deployment default must never replace an operator policy.
    let second = TenantMeta {
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: EnabledEngineSet::ALL,
      ..first.clone()
    };
    assert_eq!(
      store.ensure_tenant(&second, TimeoutBudget::empty()).await?,
      first
    );

    let snapshot = store
      .load_by_id(TenantId::new(7), TimeoutBudget::empty())
      .await?
      .expect("tenant must exist");
    assert_eq!(snapshot.meta, first);
    // Seeding a tenant row must not invent allocation, role, ACL or binding rows.
    assert!(snapshot.allocation_li.is_empty());
    assert!(snapshot.role_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ensure_tenant_never_renames_an_existing_tenant() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    let first = meta(7, "acme");
    store.ensure_tenant(&first, TimeoutBudget::empty()).await?;

    let renamed = meta(7, "globex");
    assert_eq!(
      store
        .ensure_tenant(&renamed, TimeoutBudget::empty())
        .await?,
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
fn ensure_tenant_rejects_a_name_owned_by_another_tenant() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    store
      .ensure_tenant(&meta(7, "acme"), TimeoutBudget::empty())
      .await?;

    let err = store
      .ensure_tenant(&meta(8, "acme"), TimeoutBudget::empty())
      .await
      .expect_err("a claimed routing name must fail");
    assert!(matches!(
      err,
      Error::TenantNameTaken { ref name, owner_id }
        if name == "acme" && owner_id == TenantId::new(7)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
