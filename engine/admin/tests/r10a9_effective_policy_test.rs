//! Single-snapshot policy resolution reads the user CPU limit and org weight together.

use anydb_admin_core::{AdminIdentity, GroupAdminSpi as _, OrgAdminSpi as _, TiKvAdminPlane, UserAdminSpi as _};
use anydb_base::{OrgId, RoleId, RoleScope, TimeoutBudget};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity() -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(1),
    org_name: "sys".to_owned(),
    role_id: RoleId::new(1),
    role_name: "root".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: true,
  }
}

fn tenant_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(org_id),
    org_name: format!("org_{org_id}"),
    role_id: RoleId::new(10),
    role_name: "admin".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: false,
  }
}

#[test]
fn effective_policy_reads_limit_and_weight_together() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec"));
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity();
    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");
    plane
      .set_group(&plat, 3, 5_000, budget())
      .await
      .expect("set group");
    let org_id = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org");
    let tenant = tenant_identity(org_id.get());
    let (uid, _) = plane
      .user_create(&tenant, None, "bob", None, budget())
      .await
      .expect("user");
    assert!(plane.grant_org_group(&plat, org_id, 3, budget()).await.expect("grant"));
    assert!(
      plane
        .add_user_group(&tenant, None, uid, 3, budget())
        .await
        .expect("add")
    );
    plane
      .set_org_weight(&plat, org_id, 2_500, budget())
      .await
      .expect("weight");

    let (limit, weight) = plane
      .effective_policy(Some((org_id, uid)), org_id, budget())
      .await
      .expect("effective policy");
    assert_eq!(limit.get(), 5_000);
    assert_eq!(weight.get(), 2_500);
    assert_eq!(
      plane
        .effective_org_weight(org_id, budget())
        .await
        .expect("weight read")
        .get(),
      2_500
    );
  });
}
