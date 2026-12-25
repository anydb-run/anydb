//! Integration tests for `anydb_admin_core::KvAdminPlane` over R03 static tables.

mod support;

use anydb_admin_core::{
  AdminIdentity, CAP_PLATFORM_ADMIN, CAP_TENANT_ADMIN, CAP_VIEW, DbEngine, DbReceipt, DbRequest,
  Error, FrozenAdminSpi, KvAdminPlane, OrgAdminSpi, Result, UsageAdminSpi, UsageManifestDetail,
  UsageReading, UserAdminSpi,
  model::InstallFuture,
  spi::{DbCreateReq, UsageDetailReq, UsageKeyReq, UsagePendingReq},
};
use anydb_base::{OrgId, TimeoutBudget};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_tenant::CapMask;
use anydb_spi_type::EngineId;
use jiff::{civil::date, tz::TimeZone};
use support::block_on;

#[ctor::ctor(unsafe)]
fn init_test_log() {
  log_init::init();
}

struct MockPgEngine;

impl DbEngine for MockPgEngine {
  fn engine_id(&self) -> EngineId {
    EngineId::PG
  }

  fn keyspace_id(&self) -> u32 {
    1
  }

  fn credential(&self, verifier: &[u8]) -> Result<(u8, Vec<u8>)> {
    Ok((1, verifier.to_vec()))
  }

  fn install<'a>(&'a self, _receipt: &'a DbReceipt, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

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
  .with_names("sys", "root")
}

fn tenant_identity(org_id: u64, cap_mask: CapMask) -> AdminIdentity {
  AdminIdentity::new(OrgId::new(org_id), 10, false, cap_mask, false)
    .with_names(format!("org_{org_id}"), "admin")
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
  plat
    .require_platform()
    .expect("platform admin must pass require_platform");
  plat
    .require_org_admin()
    .expect("platform admin must pass require_org_admin");
  plat
    .require_viewer()
    .expect("platform admin must pass require_viewer");
  assert_eq!(
    plat.resolve_org(Some(OrgId::new(9))).unwrap(),
    OrgId::new(9)
  );

  let tenant = tenant_identity(7, CAP_TENANT_ADMIN.union(CAP_VIEW));
  assert!(matches!(
    tenant.require_platform(),
    Err(Error::Forbidden(_))
  ));
  tenant
    .require_org_admin()
    .expect("tenant admin must pass require_org_admin");
  tenant
    .require_viewer()
    .expect("tenant admin must pass require_viewer");
  assert_eq!(tenant.resolve_org(None).unwrap(), OrgId::new(7));
  assert!(matches!(
    tenant.resolve_org(Some(OrgId::new(8))),
    Err(Error::Forbidden(_))
  ));

  let viewer = tenant_identity(7, CAP_VIEW);
  assert!(matches!(
    viewer.require_org_admin(),
    Err(Error::Forbidden(_))
  ));
  viewer
    .require_viewer()
    .expect("viewer must pass require_viewer");

  let unprivileged = tenant_identity(7, CapMask::EMPTY);
  assert!(matches!(
    unprivileged.require_org_admin(),
    Err(Error::Forbidden(_))
  ));
  assert!(matches!(
    unprivileged.require_viewer(),
    Err(Error::Forbidden(_))
  ));
}

#[test]
fn org_db_user_and_grant_flow() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb").expect("scoped store");
    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);

    let org_a = plane
      .org_ensure(&plat, 10, 100, budget())
      .await
      .expect("org_a");
    let org_b = plane
      .org_ensure(&plat, 10, 200, budget())
      .await
      .expect("org_b");
    let tenant_a = tenant_identity(org_a.get(), CAP_TENANT_ADMIN.union(CAP_VIEW));

    let req = DbRequest {
      source: 10,
      binding: 100,
      org_id: Some(org_a),
      namespace: 1,
      engine: EngineId::PG,
    };
    let receipt = plane
      .db_create(DbCreateReq {
        identity: &tenant_a,
        req: req.clone(),
        engine: &MockPgEngine,
        name: "app_db",
        verifier: b"SCRAM-SHA-256:v1",
        budget: budget(),
      })
      .await
      .expect("create db");
    assert_eq!(receipt.org_id, org_a);

    let fetched = plane
      .db_get(&tenant_a, req, budget())
      .await
      .expect("db_get");
    assert_eq!(fetched.as_ref().map(|r| r.db_id), Some(receipt.db_id));

    let db_view = plane
      .db_view(&tenant_a, receipt.db_id, budget())
      .await
      .expect("db_view")
      .expect("db present");
    assert_eq!(db_view.name, "app_db");
    assert_eq!(db_view.default_user, Some(receipt.user_id.get()));

    let tenant_b = tenant_identity(org_b.get(), CAP_TENANT_ADMIN.union(CAP_VIEW));
    assert!(matches!(
      plane.db_view(&tenant_b, receipt.db_id, budget()).await,
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane.org_ensure(&tenant_a, 10, 300, budget()).await,
      Err(Error::Forbidden(_))
    ));

    let (extra_uid, _) = plane
      .user_create(&tenant_a, None, "alice", None, budget())
      .await
      .expect("create user");
    plane
      .db_grant(&tenant_a, None, receipt.db_id, extra_uid, budget())
      .await
      .expect("grant db");

    let user_page = plane
      .db_user_page(&tenant_a, receipt.db_id, None, 10, budget())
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
      .db_revoke(&tenant_a, None, receipt.db_id, extra_uid, budget())
      .await
      .expect("revoke db");
    assert!(
      plane
        .db_grant_list(&tenant_a, None, budget())
        .await
        .expect("empty grant_li")
        .is_empty()
    );

    let page1 = plane
      .org_list_page(&plat, None, 1, budget())
      .await
      .expect("org page 1");
    assert_eq!(page1.item_li.len(), 1);
    assert_eq!(
      page1.next,
      Some(page1.item_li[0].org_id.to_be_bytes().to_vec())
    );
    let page2 = plane
      .org_list_page(&plat, Some(page1.item_li[0].org_id), 10, budget())
      .await
      .expect("org page 2");
    assert!(!page2.item_li.is_empty());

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
fn frozen_lifecycle() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb").expect("scoped store");
    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);

    let org_id = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org");
    let tenant = tenant_identity(org_id.get(), CAP_TENANT_ADMIN.union(CAP_VIEW));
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
        .expect("other-org invisible"),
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
fn usage_manifest_lifecycle() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb").expect("scoped store");
    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);

    let org_id = plane.org_ensure(&plat, 30, 1, budget()).await.expect("org");
    let tenant = tenant_identity(org_id.get(), CAP_TENANT_ADMIN.union(CAP_VIEW));
    let req = DbRequest {
      source: 30,
      binding: 1,
      org_id: Some(org_id),
      namespace: 1,
      engine: EngineId::PG,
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
    let db_id = receipt.db_id;
    let default_uid = receipt.user_id;

    assert!(
      plane
        .publish_pending_usage(UsagePendingReq {
          identity: &plat,
          org_id,
          month,
          engine: EngineId::PG,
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
          engine: EngineId::PG,
          db_id,
          budget: budget(),
        })
        .await
        .expect("pending detail"),
      Some(UsageManifestDetail::Pending)
    ));

    let (other_uid, _) = plane
      .user_create(&tenant, None, "reader", None, budget())
      .await
      .expect("user reader");
    let mid_month = utc_ms(2025, 3, 15);
    let mut share_li = vec![
      (
        default_uid.get(),
        UsageReading::from_cumulative(mid_month, 1000, 20, 1024),
      ),
      (
        other_uid.get(),
        UsageReading::from_cumulative(mid_month, 2000, 40, 2048),
      ),
    ];
    share_li.sort_by_key(|(uid, _)| *uid);
    assert!(
      plane
        .publish_database_usage(&plat, &receipt, month, &share_li, budget())
        .await
        .expect("publish usage")
    );

    let later = utc_ms(2025, 3, 20);
    let mut regressed_li = vec![
      (
        default_uid.get(),
        UsageReading::from_cumulative(later, 10, 1, 1024),
      ),
      (
        other_uid.get(),
        UsageReading::from_cumulative(later, 20, 2, 2048),
      ),
    ];
    regressed_li.sort_by_key(|(uid, _)| *uid);
    assert!(matches!(
      plane
        .publish_database_usage(&plat, &receipt, month, &regressed_li, budget())
        .await,
      Err(Error::Regression)
    ));

    receipt.name = "prod_renamed".into();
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
        engine: EngineId::PG,
        db_id,
        budget: budget(),
      })
      .await
      .expect("get manifest")
      .expect("manifest exists");
    assert_eq!(manifest.name, "prod_renamed");
  });
}
