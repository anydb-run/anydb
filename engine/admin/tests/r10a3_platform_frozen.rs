//! Platform identity role checks and organization-scoped frozen pagination.

use anydb_admin_core::{
  AdminIdentity, Error, FrozenAdminSpi, OrgAdminSpi, TiKvAdminPlane, UsageAdminSpi, UserAdminSpi,
  key::{frozen_key, frozen_org_prefix, parse_frozen_key},
};
use anydb_base::{EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_usage::GapEvidence;
use hio::MockRuntime;
use hio_sync::AbortSource;

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(org_id),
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
fn platform_member_flag_cannot_bypass_scope() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let client = MockTiKvClient::new(cluster, codec);
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_a = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org a");
    let org_b = plane.org_ensure(&plat, 20, 2, budget()).await.expect("org b");
    let member = AdminIdentity {
      org_id: org_a,
      org_name: "sys".to_owned(),
      role_id: RoleId::new(11),
      role_name: "member".to_owned(),
      user_id: None,
      scope: RoleScope::DatabaseScoped,
      platform: true,
    };

    assert!(matches!(
      member.require_platform(),
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      member.require_viewer(),
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      member.resolve_org(Some(org_b)),
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane.org_list_page(&member, None, 10, budget()).await,
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane.org_view(&member, org_b, budget()).await,
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane.user_list_page(&member, None, None, 10, budget()).await,
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane.list_frozen_page(&member, None, 10, budget()).await,
      Err(Error::Forbidden(_))
    ));
  });
}

#[test]
fn tenant_frozen_page_scans_only_own_org_prefix_once() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_a = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org a");
    let org_b = plane.org_ensure(&plat, 20, 2, budget()).await.expect("org b");
    let tenant_a = tenant_identity(org_a.get());
    let tenant_b = tenant_identity(org_b.get());

    for idx in 0..3 {
      plane
        .freeze_account(&plat, &format!("f{idx}_a"), org_a, budget())
        .await
        .expect("freeze a");
      plane
        .freeze_account(&plat, &format!("f{idx}_b"), org_b, budget())
        .await
        .expect("freeze b");
    }

    // Interleaved global key order would force the old full-table scan to
    // issue a second scan (and a second TSO) for this page.
    let scan_before = cluster.scan_call_cnt();
    let page = plane
      .list_frozen_page(&tenant_a, None, 2, budget())
      .await
      .expect("tenant page");
    assert_eq!(page.item_li.len(), 2);
    assert!(page.item_li.iter().all(|row| row.org_id == org_a.get()));
    assert_eq!(
      cluster.scan_call_cnt() - scan_before,
      1,
      "tenant page must scan only its own org prefix in one snapshot"
    );

    assert!(plane
      .list_frozen_page(&tenant_b, None, 10, budget())
      .await
      .expect("tenant b page")
      .item_li
      .iter()
      .all(|row| row.org_id == org_b.get()));
  });
}

#[test]
fn gap_recovery_requires_bound_platform_organization() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let client = MockTiKvClient::new(cluster, codec);
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let abort = AbortSource::new();
    let token = abort.token();
    let evidence = GapEvidence {
      engine: EngineKind::Pg,
      node_id: 0,
      boot_epoch: 0,
      seq: 0,
      end_hour: 0,
      row_li: Vec::new(),
    };

    let tenant = tenant_identity(7);
    assert!(matches!(
      plane
        .recover_usage_gap(&tenant, EngineKind::Pg, evidence.clone(), budget(), &token)
        .await,
      Err(Error::Forbidden(_))
    ));

    let spoof = AdminIdentity {
      org_id: OrgId::new(7),
      org_name: "org_7".to_owned(),
      role_id: RoleId::new(1),
      role_name: "root".to_owned(),
      user_id: None,
      scope: RoleScope::OrgAdmin,
      platform: true,
    };
    assert!(matches!(
      plane
        .recover_usage_gap(&spoof, EngineKind::Pg, evidence, budget(), &token)
        .await,
      Err(Error::Forbidden(_))
    ));
  });
}

#[test]
fn frozen_key_layout_is_organization_scoped() {
  let key_a = frozen_key(7, "alice");
  let key_b = frozen_key(8, "alice");
  assert!(key_a.starts_with(&frozen_org_prefix(7)));
  assert!(key_b.starts_with(&frozen_org_prefix(8)));
  assert_ne!(key_a, key_b);
  let part = parse_frozen_key(&key_a).expect("valid frozen key");
  assert_eq!(part.org_id, 7);
  assert_eq!(part.login, "alice");
  assert!(parse_frozen_key(&frozen_key(0, "alice")).is_none());
  assert!(parse_frozen_key(&frozen_key(7, "")).is_none());
}

#[test]
fn platform_frozen_page_paginates_across_orgs_and_logins() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let client = MockTiKvClient::new(cluster, codec);
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_a = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org a");
    let org_b = plane.org_ensure(&plat, 20, 2, budget()).await.expect("org b");
    for idx in 0..2 {
      plane
        .freeze_account(&plat, &format!("f{idx}_a"), org_a, budget())
        .await
        .expect("freeze a");
      plane
        .freeze_account(&plat, &format!("f{idx}_b"), org_b, budget())
        .await
        .expect("freeze b");
    }

    let mut seen = Vec::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
      let page = plane
        .list_frozen_page(&plat, after.as_deref(), 1, budget())
        .await
        .expect("platform page");
      seen.extend(page.item_li.into_iter().map(|row| (row.org_id, row.login)));
      match page.next {
        Some(next) => after = Some(next),
        None => break,
      }
    }
    assert_eq!(seen.len(), 4);
    assert_eq!(
      seen.iter().filter(|(org, _)| *org == org_a.get()).count(),
      2
    );
    assert_eq!(
      seen.iter().filter(|(org, _)| *org == org_b.get()).count(),
      2
    );
  });
}
