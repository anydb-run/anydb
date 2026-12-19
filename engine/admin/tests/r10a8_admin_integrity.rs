//! Cross-check guards for usage publication, scanning, bills and decimals.

use anydb_admin_core::{
  AdminIdentity, Bill, BillAdminSpi, BillStatus, Decimal, Error, FrozenAdminSpi, GroupAdminSpi,
  OrgAdminSpi, TiKvAdminPlane, UsageAdminSpi, UsageDetail, UsageManifest, UsageReading,
  UsageVersion, UserAdminSpi, key::{usage_detail_key, usage_manifest_key},
};
use anydb_admin_core::spi::{
  AdminScanReq, BillPublishReq, DbCreateReq, UsageDetailScanReq, UsageKeyReq, UsageVersionReq,
};
use anydb_base::{
  AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, cpu::ORG_WEIGHT_DEFAULT,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{DbEngine, DbInstall, DbRequest, InstallFuture, Result as OrgResult};
use hio::MockRuntime;
use jiff::{civil::date, tz::TimeZone};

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

fn utc_ms(year: i16, month: i8, day: i8) -> u64 {
  let zoned = TimeZone::UTC
    .to_ambiguous_zoned_datetime(date(year, month, day).at(0, 0, 0, 0))
    .unambiguous()
    .expect("valid utc date");
  u64::try_from(zoned.timestamp().as_millisecond()).expect("non-negative epoch ms")
}

fn raw_write(cluster: &MockCluster, key: &[u8], value: Option<Vec<u8>>) {
  let codec = cluster.codec("anydb").expect("codec");
  let physical = codec.pack_key(key);
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(vec![(physical, value)], start_ts, commit_ts, 0);
}

fn reading(as_of_ms: u64, cpu_us: u128) -> UsageReading {
  UsageReading::from_cumulative(as_of_ms, cpu_us * 1_000, 1024, 86_400_000)
}

#[test]
fn same_timestamp_rename_rejects_tampered_shares() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec"));
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_id = plane.org_ensure(&plat, 30, 1, budget()).await.expect("org");
    let tenant = tenant_identity(org_id.get());
    let mut receipt = plane
      .db_create(DbCreateReq {
        identity: &tenant,
        req: DbRequest {
          source: 30,
          binding: 1,
          namespace: 1,
          ticket: 7101,
        },
        engine: &MockPgEngine,
        name: "prod_db",
        verifier: b"SCRAM-SHA-256:v1",
        budget: budget(),
      })
      .await
      .expect("create db");
    let month = 202503_u32;
    let default_uid = receipt.resource.user_id.get();
    let (other_uid, _) = plane
      .user_create(&tenant, None, "reader", None, budget())
      .await
      .expect("user reader");
    let mid = utc_ms(2025, 3, 15);
    let mut share_li = vec![
      (default_uid, reading(mid, 100)),
      (other_uid.get(), reading(mid, 200)),
    ];
    share_li.sort_by_key(|(uid, _)| *uid);
    assert!(
      plane
        .publish_database_usage(&plat, &receipt, month, &share_li, budget())
        .await
        .expect("publish initial usage")
    );

    // Tamper shares while preserving the aggregate total so only per-user
    // detail reconciliation can detect the mismatch during a same-timestamp rename.
    receipt.resource.reservation.name = "prod_renamed".into();
    let mut tampered_li = vec![
      (default_uid, reading(mid, 150)),
      (other_uid.get(), reading(mid, 150)),
    ];
    tampered_li.sort_by_key(|(uid, _)| *uid);
    assert!(matches!(
      plane
        .publish_database_usage(&plat, &receipt, month, &tampered_li, budget())
        .await,
      Err(Error::Conflict(_))
    ));
  });
}

#[test]
fn scan_detail_uses_month_prefix_and_filters_orphans() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec"));
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_id = plane.org_ensure(&plat, 30, 2, budget()).await.expect("org");
    let tenant = tenant_identity(org_id.get());
    let receipt = plane
      .db_create(DbCreateReq {
        identity: &tenant,
        req: DbRequest {
          source: 30,
          binding: 2,
          namespace: 1,
          ticket: 7102,
        },
        engine: &MockPgEngine,
        name: "prod_db",
        verifier: b"SCRAM-SHA-256:v1",
        budget: budget(),
      })
      .await
      .expect("create db");
    let db_id = receipt.resource.db_id;
    let default_uid = receipt.resource.user_id.get();
    let (other_uid, _) = plane
      .user_create(&tenant, None, "reader", None, budget())
      .await
      .expect("user reader");
    let month_li = [202501_u32, 202502, 202503];
    for (idx, month) in month_li.into_iter().enumerate() {
      let day = 10_i8 + i8::try_from(idx).expect("day");
      let as_of = utc_ms(2025, i8::try_from(month % 100).expect("month"), day);
      let mut share_li = vec![
        (default_uid, reading(as_of, 100 + idx as u128)),
        (other_uid.get(), reading(as_of, 200 + idx as u128)),
      ];
      share_li.sort_by_key(|(uid, _)| *uid);
      assert!(
        plane
          .publish_database_usage(&plat, &receipt, month, &share_li, budget())
          .await
          .expect("publish monthly usage")
      );
    }

    // Orphan detail without a matching manifest membership in month 202502.
    let field = format!("pg:{}", db_id.get());
    let orphan = UsageDetail {
      usage: reading(utc_ms(2025, 2, 20), 999),
    };
    raw_write(
      &cluster,
      &usage_detail_key(org_id.get(), 202502, 999, field.as_bytes()),
      Some(sonic_rs::to_vec(&orphan).expect("encode orphan")),
    );
    // A pending manifest must hide its details until usage is confirmed.
    let pending_field = format!("pg:{}", db_id.get() + 1_000);
    let pending = UsageManifest {
      name: "ghost".to_owned(),
      usage: None,
      user_li: Vec::new(),
      source: 30,
      revision: 0,
    };
    raw_write(
      &cluster,
      &usage_manifest_key(org_id.get(), 202502, pending_field.as_bytes()),
      Some(sonic_rs::to_vec(&pending).expect("encode pending")),
    );
    let pending_detail = UsageDetail {
      usage: reading(utc_ms(2025, 2, 20), 1),
    };
    raw_write(
      &cluster,
      &usage_detail_key(
        org_id.get(),
        202502,
        default_uid,
        pending_field.as_bytes(),
      ),
      Some(sonic_rs::to_vec(&pending_detail).expect("encode pending detail")),
    );

    let feb_page = plane
      .scan_usage_detail(UsageDetailScanReq {
        identity: &tenant,
        org_id: None,
        month: Some(202502),
        user_id: None,
        after: None,
        limit: 10,
        budget: budget(),
      })
      .await
      .expect("scan feb");
    assert_eq!(feb_page.item_li.len(), 2, "orphan detail must be filtered");
    assert!(feb_page.item_li.iter().all(|row| row.month == 202502));

    let scan_before = cluster.scan_call_cnt();
    let mar_page = plane
      .scan_usage_detail(UsageDetailScanReq {
        identity: &tenant,
        org_id: None,
        month: Some(202503),
        user_id: None,
        after: None,
        limit: 2,
        budget: budget(),
      })
      .await
      .expect("scan mar");
    assert_eq!(mar_page.item_li.len(), 2);
    assert!(mar_page.item_li.iter().all(|row| row.month == 202503));
    assert_eq!(
      cluster.scan_call_cnt() - scan_before,
      1,
      "single-month detail scan must stay within the month prefix"
    );

    // A detail ahead of its manifest watermark conflicts with the manifest.
    let ahead = UsageDetail {
      usage: reading(utc_ms(2025, 2, 25), 999),
    };
    raw_write(
      &cluster,
      &usage_detail_key(org_id.get(), 202502, default_uid, field.as_bytes()),
      Some(sonic_rs::to_vec(&ahead).expect("encode ahead detail")),
    );
    assert!(matches!(
      plane
        .scan_usage_detail(UsageDetailScanReq {
          identity: &tenant,
          org_id: None,
          month: Some(202502),
          user_id: None,
          after: None,
          limit: 10,
          budget: budget(),
        })
        .await,
      Err(Error::Conflict(_))
    ));
  });
}

#[test]
fn bill_reads_reject_missing_or_mismatched_usage_manifest() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec"));
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_id = plane.org_ensure(&plat, 30, 3, budget()).await.expect("org");
    let tenant = tenant_identity(org_id.get());
    let receipt = plane
      .db_create(DbCreateReq {
        identity: &tenant,
        req: DbRequest {
          source: 30,
          binding: 3,
          namespace: 1,
          ticket: 7103,
        },
        engine: &MockPgEngine,
        name: "prod_db",
        verifier: b"SCRAM-SHA-256:v1",
        budget: budget(),
      })
      .await
      .expect("create db");
    let month = 202503_u32;
    let db_id = receipt.resource.db_id;
    let uid = receipt.resource.user_id.get();
    let mid = utc_ms(2025, 3, 15);
    let share_li = vec![(uid, reading(mid, 100))];
    assert!(
      plane
        .publish_database_usage(&plat, &receipt, month, &share_li, budget())
        .await
        .expect("publish usage")
    );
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
      .expect("version");
    let bill = Bill {
      status: BillStatus::Priced,
      usage_as_of_ms: mid,
      usage_version: version,
      settlement_version: 1,
      currency: Some("USD".to_owned()),
      amount: Some(Decimal::new("1.00").expect("dec")),
      user_detail: Vec::new(),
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
    assert!(
      plane
        .get_bill(UsageKeyReq {
          identity: &tenant,
          org_id: None,
          month,
          engine: EngineKind::Pg,
          db_id,
          budget: budget(),
        })
        .await
        .expect("bill read")
        .is_some()
    );

    // A later confirmed usage revision invalidates the bill reference.
    let later = utc_ms(2025, 3, 20);
    let newer_li = vec![(uid, reading(later, 200))];
    assert!(
      plane
        .publish_database_usage(&plat, &receipt, month, &newer_li, budget())
        .await
        .expect("publish newer usage")
    );
    assert!(matches!(
      plane
        .get_bill(UsageKeyReq {
          identity: &tenant,
          org_id: None,
          month,
          engine: EngineKind::Pg,
          db_id,
          budget: budget(),
        })
        .await,
      Err(Error::Conflict(_))
    ));
    assert!(matches!(
      plane
        .scan_bill_page(AdminScanReq {
          identity: &tenant,
          org_id: None,
          month: Some(month),
          after: None,
          limit: 10,
          budget: budget(),
        })
        .await,
      Err(Error::Conflict(_))
    ));

    // Removing the referenced manifest turns the bill into an orphan row.
    let field = format!("pg:{}", db_id.get());
    let manifest_key = usage_manifest_key(
      org_id.get(),
      month,
      field.as_bytes(),
    );
    raw_write(&cluster, &manifest_key, None);
    assert!(matches!(
      plane
        .get_bill(UsageKeyReq {
          identity: &tenant,
          org_id: None,
          month,
          engine: EngineKind::Pg,
          db_id,
          budget: budget(),
        })
        .await,
      Err(Error::Conflict(_))
    ));
  });
}

#[test]
fn decimal_ordering_is_numeric() {
  let ten = Decimal::new("10.00").expect("ten");
  let two = Decimal::new("2.00").expect("two");
  assert!(ten > two);
  assert!(Decimal::new("1.5").expect("a") > Decimal::new("1.49").expect("b"));
  assert!(Decimal::new("0.09").expect("a") < Decimal::new("0.1").expect("b"));
}

#[test]
fn purge_org_admin_rows_is_scoped_and_idempotent() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec"));
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    plane.set_group(&plat, 3, 5_000, budget()).await.expect("group");
    let org_a = plane.org_ensure(&plat, 30, 10, budget()).await.expect("org a");
    let org_b = plane.org_ensure(&plat, 30, 11, budget()).await.expect("org b");
    let (uid_a, _) = plane
      .user_create(&plat, Some(org_a), "user_a", None, budget())
      .await
      .expect("user a");
    let (uid_b, _) = plane
      .user_create(&plat, Some(org_b), "user_b", None, budget())
      .await
      .expect("user b");
    for (org_id, uid) in [(org_a, uid_a), (org_b, uid_b)] {
      assert!(
        plane
          .grant_org_group(&plat, org_id, 3, budget())
          .await
          .expect("grant")
      );
      assert!(
        plane
          .add_user_group(&plat, Some(org_id), uid, 3, budget())
          .await
          .expect("add user group")
      );
      assert!(
        plane
          .freeze_account(&plat, &format!("login_{}", org_id.get()), org_id, budget())
          .await
          .expect("freeze")
      );
      plane
        .set_org_weight(&plat, org_id, 2_000, budget())
        .await
        .expect("weight");
    }

    plane
      .purge_org_admin_rows(org_a, budget())
      .await
      .expect("purge a");
    plane
      .purge_org_admin_rows(org_a, budget())
      .await
      .expect("purge a again");

    assert!(
      plane
        .list_org_group(&plat, Some(org_a), budget())
        .await
        .expect("list a")
        .is_empty()
    );
    assert!(
      plane
        .list_user_group(&plat, Some(org_a), None, budget())
        .await
        .expect("list user a")
        .is_empty()
    );
    assert_eq!(
      plane
        .get_frozen_org(&plat, &format!("login_{}", org_a.get()), org_a, budget())
        .await
        .expect("frozen a"),
      None
    );
    assert_eq!(
      plane
        .effective_org_weight(org_a, budget())
        .await
        .expect("weight a")
        .get(),
      ORG_WEIGHT_DEFAULT.get()
    );

    assert_eq!(
      plane
        .list_org_group(&plat, Some(org_b), budget())
        .await
        .expect("list b")
        .len(),
      1
    );
    assert_eq!(
      plane
        .list_user_group(&plat, Some(org_b), None, budget())
        .await
        .expect("list user b")
        .len(),
      1
    );
    assert_eq!(
      plane
        .get_frozen_org(&plat, &format!("login_{}", org_b.get()), org_b, budget())
        .await
        .expect("frozen b"),
      Some(org_b.get())
    );
    assert_eq!(
      plane
        .effective_org_weight(org_b, budget())
        .await
        .expect("weight b")
        .get(),
      2_000
    );
  });
}
