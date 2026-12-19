//! Reverse `(group, org)` grant index maintenance and delete-time lookup.

use anydb_admin_core::{
  AdminIdentity, Error, GroupAdminSpi, OrgAdminSpi, SYS_ADMIN_GROUP_ORG, TiKvAdminPlane,
  key::prefix_range,
};
use anydb_base::{OrgId, RoleId, RoleScope, TimeoutBudget};
use anydb_catalog::table_prefix_with;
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

fn reverse_prefix(group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_ORG, 1 + 4 + 8);
  out.push(0xFF);
  out.extend_from_slice(&group_id.to_be_bytes());
  out
}

fn plain_plane(cluster: &MockCluster) -> TiKvAdminPlane<MockTiKvClient> {
  let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec"));
  TiKvAdminPlane::new(client, OrgId::new(1), "sys")
}

#[test]
fn delete_group_looks_up_reverse_index_and_ignores_stale_rows() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let plane = plain_plane(&cluster);
    let plat = platform_identity();
    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");
    plane
      .set_group(&plat, 3, 5_000, budget())
      .await
      .expect("set group 3");
    plane
      .set_group(&plat, 5, 6_000, budget())
      .await
      .expect("set group 5");
    let org_a = plane
      .org_ensure(&plat, 20, 1, budget())
      .await
      .expect("org a");
    let org_b = plane
      .org_ensure(&plat, 20, 2, budget())
      .await
      .expect("org b");
    let org_c = plane
      .org_ensure(&plat, 20, 3, budget())
      .await
      .expect("org c");

    // Many unrelated grants must not affect group 3's reverse lookup.
    for idx in 0..16_u64 {
      let org = plane
        .org_ensure(&plat, 20, 100 + idx, budget())
        .await
        .expect("bulk org");
      assert!(
        plane
          .grant_org_group(&plat, org, 5, budget())
          .await
          .expect("bulk grant")
      );
    }
    assert!(
      plane
        .grant_org_group(&plat, org_a, 2, budget())
        .await
        .expect("grant 2a")
    );
    assert!(
      plane
        .grant_org_group(&plat, org_b, 2, budget())
        .await
        .expect("grant 2b")
    );
    assert!(
      plane
        .grant_org_group(&plat, org_c, 3, budget())
        .await
        .expect("grant 3")
    );

    let reverse_3 = plane
      .scan_range(prefix_range(reverse_prefix(3)), u32::MAX, budget())
      .await
      .expect("scan group 3 reverse");
    assert_eq!(reverse_3.len(), 1);
    assert!(reverse_3[0].0.ends_with(&org_c.get().to_be_bytes()));

    assert!(matches!(
      plane.delete_group(&plat, 3, budget()).await,
      Err(Error::Conflict(_))
    ));
    assert!(
      plane
        .revoke_org_group(&plat, org_c, 3, budget())
        .await
        .expect("revoke 3")
    );
    let reverse_3 = plane
      .scan_range(prefix_range(reverse_prefix(3)), u32::MAX, budget())
      .await
      .expect("scan group 3 reverse after revoke");
    assert!(reverse_3.is_empty());
    assert!(
      plane
        .delete_group(&plat, 3, budget())
        .await
        .expect("delete group 3")
    );

    // Org destruction purges the primary grant row; the stale reverse row
    // must not block deletion of the group it references.
    plane
      .purge_org_admin_rows(org_a, budget())
      .await
      .expect("purge org a");
    assert!(
      plane
        .revoke_org_group(&plat, org_b, 2, budget())
        .await
        .expect("revoke 2b")
    );
    assert!(
      plane
        .delete_group(&plat, 2, budget())
        .await
        .expect("delete group 2")
    );
  });
}
