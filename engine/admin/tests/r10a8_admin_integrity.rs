//! Cross-check guards for usage publication, scanning and org cleanup.

mod support;

use anydb_admin_core::{
  AdminIdentity, Error, FrozenAdminSpi, KvAdminPlane, OrgAdminSpi, UsageAdminSpi, UsageDetail,
  UsageManifest, UsageReading, UserAdminSpi,
  codec::{encode_usage_detail, encode_usage_manifest},
  key::{usage_detail_key, usage_manifest_key},
};
use anydb_admin_core::spi::{DbCreateReq, UsageDetailScanReq};
use anydb_base::{AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget};
use anydb_kv_mock::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_kv_spi::{KvResult, KvStore, KvTxn};
use anydb_org::{DbEngine, DbInstall, DbRequest, InstallFuture, Result as OrgResult};
use hio::MockRuntime;
use jiff::{civil::date, tz::TimeZone};
use support::TraceKvStore;

async fn raw_write(store: &ScopedMemKvStore, key: &[u8], value: Option<Vec<u8>>) -> KvResult<()> {
  let mut txn = store.begin(None).await?;
  match value {
    Some(val) => txn.put(key.to_vec(), val)?,
    None => txn.delete(key.to_vec())?,
  }
  txn.commit(None).await?;
  Ok(())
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

fn reading(as_of_ms: u64, rows: u128) -> UsageReading {
  let rows = u64::try_from(rows).unwrap_or(u64::MAX).saturating_mul(100);
  UsageReading::from_cumulative(as_of_ms, rows, rows / 2, 1024)
}

#[test]
fn same_timestamp_rename_rejects_tampered_shares() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb").expect("scoped store");
    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys");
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
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb").expect("scoped store");
    let trace = TraceKvStore::new(store.clone());
    let plane = KvAdminPlane::new(trace.clone(), OrgId::new(1), "sys");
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
    let orphan = UsageDetail {
      usage: reading(utc_ms(2025, 2, 20), 999),
    };
    raw_write(
      &store,
      &usage_detail_key(org_id.get(), 202502, 999, EngineKind::Pg, db_id.get()),
      Some(encode_usage_detail(&orphan).expect("encode orphan")),
    )
    .await
    .expect("raw write");
    // A pending manifest must hide its details until usage is confirmed.
    let pending_db_id = db_id.get() + 1_000;
    let pending = UsageManifest {
      name: "ghost".to_owned(),
      usage: None,
      user_li: Vec::new(),
      source: 30,
      revision: 0,
    };
    raw_write(
      &store,
      &usage_manifest_key(org_id.get(), 202502, EngineKind::Pg, pending_db_id),
      Some(encode_usage_manifest(&pending).expect("encode pending")),
    )
    .await
    .expect("raw write");
    let pending_detail = UsageDetail {
      usage: reading(utc_ms(2025, 2, 20), 1),
    };
    raw_write(
      &store,
      &usage_detail_key(
        org_id.get(),
        202502,
        default_uid,
        EngineKind::Pg,
        pending_db_id,
      ),
      Some(encode_usage_detail(&pending_detail).expect("encode pending detail")),
    )
    .await
    .expect("raw write");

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

    let scan_before = trace.scan_call_cnt();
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
      trace.scan_call_cnt() - scan_before,
      1,
      "single-month detail scan must stay within the month prefix"
    );

    // A detail ahead of its manifest watermark conflicts with the manifest.
    let ahead = UsageDetail {
      usage: reading(utc_ms(2025, 2, 25), 999),
    };
    raw_write(
      &store,
      &usage_detail_key(org_id.get(), 202502, default_uid, EngineKind::Pg, db_id.get()),
      Some(encode_usage_detail(&ahead).expect("encode ahead detail")),
    )
    .await
    .expect("raw write");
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
fn purge_org_admin_rows_is_scoped_and_idempotent() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb").expect("scoped store");
    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_a = plane.org_ensure(&plat, 30, 10, budget()).await.expect("org a");
    let org_b = plane.org_ensure(&plat, 30, 11, budget()).await.expect("org b");
    for org_id in [org_a, org_b] {
      assert!(
        plane
          .freeze_account(&plat, &format!("login_{}", org_id.get()), org_id, budget())
          .await
          .expect("freeze")
      );
    }

    plane
      .purge_org_admin_rows(org_a, budget())
      .await
      .expect("purge a");
    plane
      .purge_org_admin_rows(org_a, budget())
      .await
      .expect("purge a again");

    assert_eq!(
      plane
        .get_frozen_org(&plat, &format!("login_{}", org_a.get()), org_a, budget())
        .await
        .expect("frozen a"),
      None
    );
    assert_eq!(
      plane
        .get_frozen_org(&plat, &format!("login_{}", org_b.get()), org_b, budget())
        .await
        .expect("frozen b"),
      Some(org_b.get())
    );
  });
}
