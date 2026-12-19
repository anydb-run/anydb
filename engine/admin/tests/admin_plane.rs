//! Integration tests for `anydb_admin_core::TiKvAdminPlane`.

use anydb_admin_core::{
  AdminIdentity, Bill, BillAdminSpi, BillStatus, Decimal, Error, FrozenAdminSpi, GroupAdminSpi,
  OrgAdminSpi, Payment, TiKvAdminPlane, UsageAdminSpi, UsageManifestDetail, UsageReading,
  UsageVersion, UserAdminSpi, UserBill,
};
use anydb_admin_core::spi::{
  AdminScanReq, BillPublishReq, DbCreateReq, UsageDetailReq, UsageKeyReq, UsagePendingReq,
  UsageVersionReq,
};
use anydb_base::{AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{DbEngine, DbInstall, DbRequest, InstallFuture, Result as OrgResult};
use hio::MockRuntime;
use jiff::{civil::date, tz::TimeZone};

#[ctor::ctor(unsafe)]
fn init_test_log() {
  log_init::init();
}

struct MockPgEngine;

impl DbEngine for MockPgEngine {
  fn kind(&self) -> EngineKind {
    EngineKind::Pg
  }

  fn keyspace_id(&self) -> u32 {
    1
  }

  fn credential(&self, verifier: &[u8]) -> OrgResult<AuthCredential> {
    Ok(AuthCredential::ScramSha256(verifier.to_vec()))
  }

  fn install<'a>(&'a self, _job: &'a DbInstall, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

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

fn tenant_identity(org_id: u64, scope: RoleScope) -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(org_id),
    org_name: format!("org_{org_id}"),
    role_id: RoleId::new(10),
    role_name: "admin".to_owned(),
    user_id: None,
    scope,
    platform: false,
  }
}

fn utc_ms(year: i16, month: i8, day: i8) -> u64 {
  let zoned = TimeZone::UTC
    .to_ambiguous_zoned_datetime(date(year, month, day).at(0, 0, 0, 0))
    .unambiguous()
    .expect("valid utc date");
  u64::try_from(zoned.timestamp().as_millisecond()).expect("non-negative epoch ms")
}

#[test]
fn identity_permission_matrix() {
  let plat = platform_identity(1);
  assert!(plat.require_platform().is_ok());
  assert!(plat.require_org_admin().is_ok());
  assert!(plat.require_viewer().is_ok());
  assert_eq!(
    plat.resolve_org(Some(OrgId::new(9))).unwrap(),
    OrgId::new(9)
  );

  let tenant = tenant_identity(7, RoleScope::OrgAdmin);
  assert!(matches!(
    tenant.require_platform(),
    Err(Error::Forbidden(_))
  ));
  assert!(tenant.require_org_admin().is_ok());
  assert!(tenant.require_viewer().is_ok());
  assert_eq!(tenant.resolve_org(None).unwrap(), OrgId::new(7));
  assert!(matches!(
    tenant.resolve_org(Some(OrgId::new(8))),
    Err(Error::Forbidden(_))
  ));

  let db_scoped = tenant_identity(7, RoleScope::DatabaseScoped);
  assert!(matches!(
    db_scoped.require_org_admin(),
    Err(Error::Forbidden(_))
  ));
  assert!(matches!(
    db_scoped.require_viewer(),
    Err(Error::Forbidden(_))
  ));
}

#[test]
fn org_db_user_and_grant_flow() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let client = MockTiKvClient::new(cluster, codec);
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);

    let org_a = plane
      .org_ensure(&plat, 10, 100, budget())
      .await
      .expect("org_a");
    let org_b = plane
      .org_ensure(&plat, 10, 200, budget())
      .await
      .expect("org_b");
    let tenant_a = tenant_identity(org_a.get(), RoleScope::OrgAdmin);

    let req = DbRequest {
      source: 10,
      binding: 100,
      namespace: 1,
      ticket: 5001,
    };
    let receipt = plane
      .db_create(DbCreateReq {
        identity: &tenant_a,
        req,
        engine: &MockPgEngine,
        name: "app_db",
        verifier: b"SCRAM-SHA-256:v1",
        budget: budget(),
      })
      .await
      .expect("create db");
    assert_eq!(receipt.resource.reservation.org_id, org_a);

    let fetched = plane
      .db_get(&tenant_a, req, budget())
      .await
      .expect("db_get");
    assert_eq!(
      fetched.as_ref().map(|r| r.resource.db_id),
      Some(receipt.resource.db_id)
    );

    let db_view = plane
      .db_view(&tenant_a, receipt.resource.db_id, budget())
      .await
      .expect("db_view")
      .expect("db present");
    assert_eq!(db_view.name, "app_db");
    assert_eq!(db_view.default_user, Some(receipt.resource.user_id.get()));

    // Cross-org access is rejected for tenant sessions.
    let tenant_b = tenant_identity(org_b.get(), RoleScope::OrgAdmin);
    assert!(matches!(
      plane
        .db_view(&tenant_b, receipt.resource.db_id, budget())
        .await,
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane.org_ensure(&tenant_a, 10, 300, budget()).await,
      Err(Error::Forbidden(_))
    ));

    // User creation and DB admission grants.
    let (extra_uid, _) = plane
      .user_create(&tenant_a, None, "alice", None, budget())
      .await
      .expect("create user");
    plane
      .db_grant(&tenant_a, None, receipt.resource.db_id, extra_uid, budget())
      .await
      .expect("grant db");

    let user_page = plane
      .db_user_page(&tenant_a, receipt.resource.db_id, None, 10, budget())
      .await
      .expect("db_user_page");
    assert!(
      user_page
        .item_li
        .iter()
        .any(|u| u.user_id == extra_uid.get())
    );

    let grant_li = plane
      .db_grant_list(&tenant_a, None, budget())
      .await
      .expect("db_grant_list");
    assert_eq!(grant_li.len(), 1);
    assert_eq!(grant_li[0].user_id, extra_uid.get());

    plane
      .db_revoke(&tenant_a, None, receipt.resource.db_id, extra_uid, budget())
      .await
      .expect("revoke db");
    assert!(
      plane
        .db_grant_list(&tenant_a, None, budget())
        .await
        .expect("empty grant_li")
        .is_empty()
    );

    // Org pagination across platform admin.
    let page1 = plane
      .org_list_page(&plat, None, 1, budget())
      .await
      .expect("org page 1");
    assert_eq!(page1.item_li.len(), 1);
    assert!(page1.next.is_some());
    let page2 = plane
      .org_list_page(&plat, Some(page1.item_li[0].org_id), 10, budget())
      .await
      .expect("org page 2");
    assert!(!page2.item_li.is_empty());

    // Suspend/resume org.
    let commit = plane
      .org_set_suspended(&plat, 10, 100, true, budget())
      .await
      .expect("suspend");
    assert_eq!(commit.org_id, org_a);
    let org_view = plane
      .org_view(&tenant_a, org_a, budget())
      .await
      .expect("org_view")
      .expect("org exists");
    assert!(org_view.suspended);
  });
}

#[test]
fn group_policy_and_frozen_lifecycle() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let client = MockTiKvClient::new(cluster, codec);
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);

    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");
    assert_eq!(
      plane
        .effective_cpu_ms(None, budget())
        .await
        .expect("default cpu"),
      1_000
    );

    plane
      .set_group(&plat, 3, 5_000, budget())
      .await
      .expect("set group 3");
    let org_id = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org");
    let tenant = tenant_identity(org_id.get(), RoleScope::OrgAdmin);
    let (uid, _) = plane
      .user_create(&tenant, None, "bob", None, budget())
      .await
      .expect("create bob");

    // Without org grant, user selection is rejected.
    assert!(matches!(
      plane.add_user_group(&tenant, None, uid, 3, budget()).await,
      Err(Error::GroupNotGranted)
    ));

    // Grant group 2 and 3 to org, assign to bob, effective is max(30_000, 5_000).
    assert!(
      plane
        .grant_org_group(&plat, org_id, 2, budget())
        .await
        .expect("grant 2")
    );
    assert!(
      plane
        .grant_org_group(&plat, org_id, 3, budget())
        .await
        .expect("grant 3")
    );
    assert!(
      plane
        .add_user_group(&tenant, None, uid, 3, budget())
        .await
        .expect("add 3")
    );
    assert_eq!(
      plane
        .effective_cpu_ms(Some((org_id, uid)), budget())
        .await
        .expect("eff 5s"),
      5_000
    );
    assert!(
      plane
        .add_user_group(&tenant, None, uid, 2, budget())
        .await
        .expect("add 2")
    );
    assert_eq!(
      plane
        .effective_cpu_ms(Some((org_id, uid)), budget())
        .await
        .expect("eff 30s"),
      30_000
    );

    // Revoking group 2 from org immediately falls back effective limit to 5_000.
    assert!(
      plane
        .revoke_org_group(&plat, org_id, 2, budget())
        .await
        .expect("revoke 2")
    );
    assert_eq!(
      plane
        .effective_cpu_ms(Some((org_id, uid)), budget())
        .await
        .expect("eff 5s after revoke"),
      5_000
    );

    // Account freeze & pagination with tenant isolation.
    let org_other = plane
      .org_ensure(&plat, 20, 2, budget())
      .await
      .expect("org 2");
    assert!(
      plane
        .freeze_account(&plat, "a@x", org_id, budget())
        .await
        .expect("freeze a")
    );
    assert!(
      plane
        .freeze_account(&plat, "b@x", org_other, budget())
        .await
        .expect("freeze b")
    );
    assert_eq!(
      plane
        .get_frozen_org(&tenant, "a@x", org_id, budget())
        .await
        .expect("get frozen a"),
      Some(org_id.get())
    );
    assert_eq!(
      plane
        .get_frozen_org(&tenant, "b@x", org_id, budget())
        .await
        .expect("other-org freeze is invisible"),
      None
    );
    let tenant_page = plane
      .list_frozen_page(&tenant, None, 10, budget())
      .await
      .expect("tenant frozen page");
    assert_eq!(tenant_page.item_li.len(), 1);
    assert_eq!(tenant_page.item_li[0].login, "a@x");
    assert!(
      plane
        .unfreeze_account(&plat, "a@x", org_id, budget())
        .await
        .expect("unfreeze")
    );
    assert_eq!(
      plane
        .get_frozen_org(&plat, "a@x", org_id, budget())
        .await
        .expect("gone"),
      None
    );
  });
}

#[test]
fn usage_bill_and_payment_atomicity() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let client = MockTiKvClient::new(cluster, codec);
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);

    let org_id = plane.org_ensure(&plat, 30, 1, budget()).await.expect("org");
    let tenant = tenant_identity(org_id.get(), RoleScope::OrgAdmin);
    let req = DbRequest {
      source: 30,
      binding: 1,
      namespace: 1,
      ticket: 7001,
    };
    let mut receipt = plane
      .db_create(DbCreateReq {
        identity: &tenant,
        req,
        engine: &MockPgEngine,
        name: "prod_db",
        verifier: b"SCRAM-SHA-256:v1",
        budget: budget(),
      })
      .await
      .expect("create db");
    let month = 202503_u32;
    let db_id = receipt.resource.db_id;
    let default_uid = receipt.resource.user_id;

    // Pending usage manifest.
    assert!(
      plane
        .publish_pending_usage(UsagePendingReq {
          identity: &plat,
          org_id,
          month,
          engine: EngineKind::Pg,
          db_id,
          name: "prod_db",
          source: 30,
          budget: budget(),
        })
        .await
        .expect("pending")
    );
    assert!(matches!(
      plane
        .get_usage_detail(UsageDetailReq {
          identity: &tenant,
          org_id: None,
          month,
          user_id: default_uid,
          engine: EngineKind::Pg,
          db_id,
          budget: budget(),
        })
        .await
        .expect("pending detail"),
      Some(UsageManifestDetail::Pending)
    ));

    // Confirm usage reading across two users in one transaction.
    let (other_uid, _) = plane
      .user_create(&tenant, None, "reader", None, budget())
      .await
      .expect("user reader");
    let mid_month = utc_ms(2025, 3, 15);
    let mut share_li = vec![
      (
        default_uid.get(),
        UsageReading::from_cumulative(mid_month, 100_000, 1024, 86_400_000),
      ),
      (
        other_uid.get(),
        UsageReading::from_cumulative(mid_month, 200_000, 2048, 86_400_000),
      ),
    ];
    share_li.sort_by_key(|(uid, _)| *uid);
    assert!(
      plane
        .publish_database_usage(&plat, &receipt, month, &share_li, budget())
        .await
        .expect("publish usage")
    );

    // Regression check.
    let later = utc_ms(2025, 3, 20);
    let mut regressed_li = vec![
      (
        default_uid.get(),
        UsageReading::from_cumulative(later, 1_000, 1024, 86_400_000),
      ),
      (
        other_uid.get(),
        UsageReading::from_cumulative(later, 2_000, 2048, 86_400_000),
      ),
    ];
    regressed_li.sort_by_key(|(uid, _)| *uid);
    assert!(matches!(
      plane
        .publish_database_usage(&plat, &receipt, month, &regressed_li, budget())
        .await,
      Err(Error::Regression)
    ));

    // Pure rename at same timestamp before month close.
    receipt.resource.reservation.name = "prod_renamed".into();
    assert!(
      plane
        .publish_database_usage(&plat, &receipt, month, &share_li, budget())
        .await
        .expect("rename manifest")
    );
    let manifest = plane
      .get_usage_manifest(UsageKeyReq {
        identity: &tenant,
        org_id: None,
        month,
        engine: EngineKind::Pg,
        db_id,
        budget: budget(),
      })
      .await
      .expect("get manifest")
      .expect("manifest exists");
    assert_eq!(manifest.name, "prod_renamed");

    // Bill verified against confirmed usage version.
    let version: UsageVersion = plane
      .confirmed_usage_version(UsageVersionReq {
        identity: &tenant,
        org_id,
        month,
        engine: EngineKind::Pg,
        db_id,
        budget: budget(),
      })
      .await
      .expect("confirmed version");
    let bill = Bill {
      status: BillStatus::Priced,
      usage_as_of_ms: mid_month,
      usage_version: version,
      settlement_version: 1,
      currency: Some("USD".to_owned()),
      amount: Some(Decimal::new("12.50").expect("dec")),
      user_detail: vec![UserBill {
        user: default_uid.get(),
        currency: "USD".to_owned(),
        amount: Decimal::new("12.50").expect("dec"),
      }],
      upstream: None,
      downstream: None,
    };
    assert!(
      plane
        .publish_bill(BillPublishReq {
          identity: &plat,
          org_id,
          month,
          engine: EngineKind::Pg,
          db_id,
          bill: &bill,
          budget: budget(),
        })
        .await
        .expect("publish bill")
    );
    let bill_page = plane
      .scan_bill_page(AdminScanReq {
        identity: &tenant,
        org_id: None,
        month: Some(month),
        after: None,
        limit: 10,
        budget: budget(),
      })
      .await
      .expect("scan bills");
    assert_eq!(bill_page.item_li.len(), 1);
    assert_eq!(bill_page.item_li[0].bill, bill);

    // Payment idempotency and conflict.
    let payment = Payment {
      transaction: "tx_001".to_owned(),
      currency: "USD".to_owned(),
      amount: Decimal::new("12.5").expect("dec"),
    };
    assert!(
      plane
        .publish_payment(&plat, org_id, month, &payment, budget())
        .await
        .expect("pay")
    );
    assert!(
      !plane
        .publish_payment(&plat, org_id, month, &payment, budget())
        .await
        .expect("replay")
    );
    let conflict_payment = Payment {
      transaction: "tx_001".to_owned(),
      currency: "USD".to_owned(),
      amount: Decimal::new("99").expect("dec"),
    };
    assert!(matches!(
      plane
        .publish_payment(&plat, org_id, month, &conflict_payment, budget())
        .await,
      Err(Error::Conflict(_))
    ));

    let pay_page = plane
      .scan_payment_page(AdminScanReq {
        identity: &tenant,
        org_id: None,
        month: Some(month),
        after: None,
        limit: 10,
        budget: budget(),
      })
      .await
      .expect("scan payments");
    assert_eq!(pay_page.item_li.len(), 1);
  });
}
