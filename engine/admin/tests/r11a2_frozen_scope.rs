//! Organization-scoped R03 `principal.frozen` lookups use constant-time point reads.

mod support;
#[path = "support/trace.rs"]
mod trace;

use std::error::Error as StdError;

use anydb_admin_core::{
  AdminIdentity, CAP_PLATFORM_ADMIN, CAP_TENANT_ADMIN, CAP_VIEW, Error, FrozenAdminSpi,
  KvAdminPlane, OrgAdminSpi,
};
use anydb_base::{OrgId, TimeoutBudget};
use anydb_mock_kv::spi::MockKvCluster;
use support::block_on;
use trace::TraceKvStore;

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity::new(
    OrgId::new(org_id),
    1,
    true,
    CAP_PLATFORM_ADMIN.union(CAP_TENANT_ADMIN).union(CAP_VIEW),
    true,
  )
}

fn tenant_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity::new(
    OrgId::new(org_id),
    10,
    false,
    CAP_TENANT_ADMIN.union(CAP_VIEW),
    false,
  )
}

#[test]
fn frozen_lookup_and_unfreeze_address_one_key_only() -> Result<(), Box<dyn StdError>> {
  block_on(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let trace = TraceKvStore::new(store);
    let plane = KvAdminPlane::new(trace.clone(), OrgId::new(1000), "sys");
    let plat = platform_identity(1000);

    let org_a = plane.org_ensure(&plat, 10, 7, budget()).await?;
    let org_b = plane.org_ensure(&plat, 10, 8, budget()).await?;
    let tenant = tenant_identity(org_a.get());

    for org in [org_a, org_b] {
      plane.freeze_account(&plat, "shared", org, budget()).await?;
      for idx in 1..16_u64 {
        plane
          .freeze_account(&plat, &format!("login_{idx}"), org, budget())
          .await?;
      }
    }

    assert!(matches!(
      plane
        .get_frozen_org(&tenant, "shared", org_b, budget())
        .await,
      Err(Error::Forbidden("cross-organization access denied"))
    ));

    let scan_before = trace.scan_call_cnt();
    assert_eq!(
      plane
        .get_frozen_org(&plat, "shared", org_a, budget())
        .await?,
      Some(org_a.get())
    );
    assert_eq!(
      plane
        .get_frozen_org(&tenant, "shared", org_a, budget())
        .await?,
      Some(org_a.get())
    );
    assert!(
      plane
        .unfreeze_account(&plat, "shared", org_a, budget())
        .await?
    );
    assert_eq!(
      plane
        .get_frozen_org(&plat, "shared", org_a, budget())
        .await?,
      None
    );
    assert_eq!(
      plane
        .get_frozen_org(&plat, "shared", org_b, budget())
        .await?,
      Some(org_b.get())
    );
    assert_eq!(
      trace.scan_call_cnt() - scan_before,
      0,
      "tenant-scoped freeze lookup and unfreeze must use index point reads without scanning"
    );
    assert!(
      !plane
        .unfreeze_account(&plat, "shared", org_a, budget())
        .await?
    );
    assert_eq!(
      plane
        .get_frozen_org(&plat, "shared", org_b, budget())
        .await?,
      Some(org_b.get())
    );
    Ok::<(), Box<dyn StdError>>(())
  })
}
