//! Platform-authorized relative scheduling weights for organizations.

use anydb_admin_core::{
  AdminIdentity, Error, GroupAdminSpi, OrgAdminSpi, TiKvAdminPlane,
  key::{org_weight_key, parse_org_weight_key},
};
use anydb_base::{OrgId, RoleId, RoleScope, TimeoutBudget};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn identity(org_id: u64, platform: bool) -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(org_id),
    org_name: "org".to_owned(),
    role_id: RoleId::new(1),
    role_name: "root".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform,
  }
}

#[test]
fn r7a7_org_weight_lifecycle() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let plane = TiKvAdminPlane::new(MockTiKvClient::new(cluster, codec));
    let plat = identity(1, true);
    let tenant = identity(1, false);
    let org = plane.org_ensure(&plat, 30, 1, budget()).await.expect("org");

    assert_eq!(
      parse_org_weight_key(&org_weight_key(org.get())),
      Some(org.get())
    );
    assert_eq!(
      plane
        .effective_org_weight(org, budget())
        .await
        .expect("default weight")
        .get(),
      1_000
    );
    assert!(matches!(
      plane.set_org_weight(&tenant, org, 2_000, budget()).await,
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane.set_org_weight(&plat, org, 0, budget()).await,
      Err(Error::InvalidInput(_))
    ));
    assert!(
      plane
        .set_org_weight(&plat, org, 2_500, budget())
        .await
        .expect("set weight")
    );
    assert!(
      !plane
        .set_org_weight(&plat, org, 2_500, budget())
        .await
        .expect("idempotent weight")
    );
    assert_eq!(
      plane
        .effective_org_weight(org, budget())
        .await
        .expect("stored weight")
        .get(),
      2_500
    );
    assert!(matches!(
      plane
        .set_org_weight(&plat, OrgId::new(999), 2_000, budget())
        .await,
      Err(Error::Org(_))
    ));
  });
}
