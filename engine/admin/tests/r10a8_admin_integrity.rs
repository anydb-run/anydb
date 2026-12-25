//! Integrity and tamper-detection regression tests over R03 `usage_pub` (`13`).

mod support;
#[path = "support/trace.rs"]
mod trace;

use anydb_admin_core::{
  AdminIdentity, CAP_PLATFORM_ADMIN, CAP_TENANT_ADMIN, CAP_VIEW, DbEngine, DbReceipt, DbRequest,
  Error, FrozenAdminSpi, KvAdminPlane, OrgAdminSpi, Result, UsageAdminSpi, UsageDetail,
  UsageManifest, UsageReading, UserAdminSpi,
  codec::{encode_usage_detail_map, encode_usage_manifest},
  key::usage_pub_manifest_key,
  model::InstallFuture,
  spi::{DbCreateReq, UsageDetailScanReq},
};
use anydb_base::{OrgId, TimeoutBudget};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_rel_sys::UsagePubRow;
use anydb_spi_kv::{KvResult, KvStore, KvTxn};
use anydb_spi_rel::{RelRow, RowBuilder};
use anydb_spi_type::EngineId;
use anydb_usage::SUBJECT_DB;
use jiff::{civil::date, tz::TimeZone};
use support::block_on;
use trace::TraceKvStore;

async fn raw_write_pub(
  store: &ScopedMemKvStore,
  org_id: u64,
  month: u32,
  engine: EngineId,
  db_id: u64,
  row: UsagePubRow,
) -> KvResult<()> {
  let key = usage_pub_manifest_key(org_id, month, engine, db_id);
  let mut val = Vec::new();
  let mut builder = RowBuilder::new(&mut val);
  row.encode(&mut builder).expect("encode usage_pub");
  let fence = store.shard_fence(&key)?;
  let mut txn = store.begin(None).await?;
  txn.put(key, val)?;
  txn.commit(&[fence], None).await?;
  Ok(())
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

fn utc_ms(year: i16, month: i8, day: i8) -> u64 {
  let zoned = TimeZone::UTC
    .to_ambiguous_zoned_datetime(date(year, month, day).at(0, 0, 0, 0))
    .unambiguous()
    .expect("valid utc date");
  u64::try_from(zoned.timestamp().as_millisecond()).expect("non-negative epoch ms")
}

fn reading(as_of_ms: u64, rows: u128) -> UsageReading {
  UsageReading::from_cumulative(as_of_ms, rows as u64, rows as u64, 1024)
}

#[test]
fn same_timestamp_rename_rejects_tampered_shares() {
  block_on(async {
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
          org_id: Some(org_id),
          namespace: 1,
          engine: EngineId::PG,
        },
        engine: &MockPgEngine,
        name: "prod_db",
        verifier: b"SCRAM-SHA-256:v1",
        budget: budget(),
      })
      .await
      .expect("create db");
    let month = 202503_u32;
    let default_uid = receipt.user_id.get();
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

    receipt.name = "prod_renamed".into();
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
  block_on(async {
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
          org_id: Some(org_id),
          namespace: 1,
          engine: EngineId::PG,
        },
        engine: &MockPgEngine,
        name: "prod_db",
        verifier: b"SCRAM-SHA-256:v1",
        budget: budget(),
      })
      .await
      .expect("create db");
    let db_id = receipt.db_id;
    let default_uid = receipt.user_id.get();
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

    // Inject an unlisted user (999) into db_id's 202502 detail payload and verify filtering.
    let mut users = vec![default_uid, other_uid.get()];
    users.sort_unstable();
    let feb_manifest = UsageManifest {
      name: "prod_db".to_owned(),
      usage: Some(
        UsageReading::from_shares(&[
          reading(utc_ms(2025, 2, 11), 101),
          reading(utc_ms(2025, 2, 11), 201),
        ])
        .expect("sum"),
      ),
      user_li: users.clone(),
      source: 1,
      revision: 1,
    };
    let mut detail_entries = vec![
      (
        default_uid,
        UsageDetail {
          usage: reading(utc_ms(2025, 2, 11), 101),
        },
      ),
      (
        other_uid.get(),
        UsageDetail {
          usage: reading(utc_ms(2025, 2, 11), 201),
        },
      ),
      (
        999_u64,
        UsageDetail {
          usage: reading(utc_ms(2025, 2, 11), 999),
        },
      ),
    ];
    detail_entries.sort_by_key(|(uid, _)| *uid);
    raw_write_pub(
      &store,
      org_id.get(),
      202502,
      EngineId::PG,
      db_id.get(),
      UsagePubRow {
        tenant_id: org_id.get(),
        period_ts: 202502,
        engine_id: EngineId::PG.get(),
        subject_kind: SUBJECT_DB,
        subject_id: db_id.get(),
        manifest: encode_usage_manifest(&feb_manifest).expect("manifest"),
        detail: encode_usage_detail_map(&detail_entries).expect("detail"),
        published_ms: utc_ms(2025, 2, 11),
      },
    )
    .await
    .expect("raw write");

    // Pending manifest must hide details until confirmed.
    let pending_db_id = db_id.get() + 1_000;
    let pending = UsageManifest {
      name: "ghost".to_owned(),
      usage: None,
      user_li: Vec::new(),
      source: 30,
      revision: 0,
    };
    raw_write_pub(
      &store,
      org_id.get(),
      202502,
      EngineId::PG,
      pending_db_id,
      UsagePubRow {
        tenant_id: org_id.get(),
        period_ts: 202502,
        engine_id: EngineId::PG.get(),
        subject_kind: SUBJECT_DB,
        subject_id: pending_db_id,
        manifest: encode_usage_manifest(&pending).expect("pending"),
        detail: encode_usage_detail_map(&[(
          default_uid,
          UsageDetail {
            usage: reading(utc_ms(2025, 2, 20), 1),
          },
        )])
        .expect("pending detail"),
        published_ms: 0,
      },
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
    assert_eq!(
      feb_page.item_li.len(),
      2,
      "unlisted user detail must be filtered"
    );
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

    // Detail ahead of its manifest watermark triggers Conflict.
    raw_write_pub(
      &store,
      org_id.get(),
      202502,
      EngineId::PG,
      db_id.get(),
      UsagePubRow {
        tenant_id: org_id.get(),
        period_ts: 202502,
        engine_id: EngineId::PG.get(),
        subject_kind: SUBJECT_DB,
        subject_id: db_id.get(),
        manifest: encode_usage_manifest(&feb_manifest).expect("manifest"),
        detail: encode_usage_detail_map(&[(
          default_uid,
          UsageDetail {
            usage: reading(utc_ms(2025, 2, 25), 999),
          },
        )])
        .expect("ahead detail"),
        published_ms: utc_ms(2025, 2, 11),
      },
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
  block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb").expect("scoped store");
    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_a = plane
      .org_ensure(&plat, 30, 10, budget())
      .await
      .expect("org a");
    let org_b = plane
      .org_ensure(&plat, 30, 11, budget())
      .await
      .expect("org b");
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
