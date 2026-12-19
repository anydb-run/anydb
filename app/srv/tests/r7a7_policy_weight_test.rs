//! The policy worker resolves org scheduling weight beside the CPU limit.

use anydb_admin_core::{AdminIdentity, GroupAdminSpi as _, OrgAdminSpi as _, TiKvAdminPlane};
use anydb_base::{RoleId, RoleScope, TimeoutBudget, cpu};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{DEFAULT_ORG, seed_org_id};
use anydb_srv::server::scope::ModuleScope;
use hio::MockRuntime;

#[test]
fn r7a7_policy_resolves_org_weight_without_changing_limit() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let client = MockTiKvClient::new(cluster, codec);
    let plane = TiKvAdminPlane::new(client, seed_org_id(DEFAULT_ORG), DEFAULT_ORG);
    let budget = TimeoutBudget::empty();
    let plat = AdminIdentity {
      org_id: seed_org_id(DEFAULT_ORG),
      org_name: DEFAULT_ORG.to_owned(),
      role_id: RoleId::new(1),
      role_name: "root".to_owned(),
      user_id: None,
      scope: RoleScope::OrgAdmin,
      platform: true,
    };
    plane
      .init_default_groups(&plat, budget)
      .await
      .expect("init");
    let org = plane.org_ensure(&plat, 1, 88, budget).await.expect("org");
    plane
      .set_org_weight(&plat, org, 2_500, budget)
      .await
      .expect("set weight");
    assert_eq!(
      plane
        .effective_org_weight(org, budget)
        .await
        .expect("effective weight")
        .get(),
      2_500
    );

    let policy = cpu::GroupPolicy::default();
    let scope = ModuleScope::new();
    scope
      .attach_policy(&policy, plane.clone())
      .expect("attach policy");
    let limit = policy
      .resolve(org, RoleId::new(1), None)
      .await
      .expect("limit")
      .expect("non-zero limit");
    assert_eq!(limit.get(), 1_000);
    assert_eq!(cpu::org_weight(org).get(), 2_500);

    // Weight changes are scheduling-only: the group time limit stays intact.
    plane
      .set_org_weight(&plat, org, 500, budget)
      .await
      .expect("change weight");
    assert_eq!(
      plane
        .effective_cpu_ms(None, budget)
        .await
        .expect("cpu limit"),
      1_000
    );
    assert_eq!(
      plane
        .effective_org_weight(org, budget)
        .await
        .expect("new weight")
        .get(),
      500
    );
  });
}
