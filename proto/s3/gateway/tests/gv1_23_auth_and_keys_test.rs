//! Regression tests for `GV1_23`:
//! - Unknown non-`AK`/non-`@` access keys fail with `InvalidAccessKeyId` instead of falling back to `TenantId::ROOT`.
//! - `cred_id > u32::MAX` allocation overflows fail explicitly instead of silently truncating to `u32`.
//! - `refresh_tenant_state` updates stale gate state via `refresh_gate` without forged `CdcEvent`s.
//! - `usage_lease` encodes R03 static keys via `KvRelTable` matching `USAGE_DELTA_SCHEMA` / `USAGE_META_DELTA_SCHEMA`.

mod common;

use core::{slice::from_ref, time::Duration};

use anydb_base::{MetaUsageDelta, RawUsageDelta};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_rel_sys::{CredentialRow, GlobalRouteRow, USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA};
use anydb_s3_gateway::{
  S3ErrCode, S3GatewayCfg, S3UsageBucketKey, S3UsageCounters, S3UsageFlushEntry,
  auth::{S3ScopedCredReq, decode_s3_access_key, provision_s3_scoped_credential},
  bind_s3_gateway, provision_s3_credential,
  usage_quota::{accumulate_s3_usage_kv_rows, encode_s3_usage_kv_rows},
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelKey, RelRow, RelStaticTable, RelTable, RelTxn};
use anydb_spi_tenant::AllocCategory;
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, SchemaId, TenantId};
use anydb_store::KvRelTable;
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use hio::{MockRuntime, spawn_local, time::sleep};

#[hio::test]
async fn gv1_23_unknown_ak_never_falls_back_to_root_and_explicit_route_works() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");

  let root_custom_ak = "root-unrouted-custom-ak";
  let root_custom_sk = b"root-custom-secret";
  let mut txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      CredentialRow::TABLE,
    )
    .await
    .expect("begin root cred");
  CredentialRow::put(
    &mut txn,
    &CredentialRow {
      credential_id: 777,
      tenant_id: TenantId::ROOT.get(),
      principal_id: 1,
      engine_id: EngineId::S3.get(),
      kind: 1,
      cred_key: String::from(root_custom_ak),
      verifier: root_custom_sk.to_vec(),
      created_ms: 1,
      expires_ms: None,
      last_used_ms: None,
      disabled: false,
    },
  )
  .await
  .expect("put unrouted root cred");
  txn.commit().await.expect("commit root cred");

  let (t1_tid, t1_session, t1_ak, t1_sk) =
    setup_tenant_owner(&plane, "acme", "acme", b"acme-secret").await;

  let routed_ak = "routed-custom-ak";
  let routed_sk = b"routed-secret";
  let mut ctxn = plane
    .rel()
    .begin(
      t1_tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      CredentialRow::TABLE,
    )
    .await
    .expect("begin routed cred");
  CredentialRow::put(
    &mut ctxn,
    &CredentialRow {
      credential_id: 778,
      tenant_id: t1_tid.get(),
      principal_id: t1_session.principal_id.get(),
      engine_id: EngineId::S3.get(),
      kind: 1,
      cred_key: String::from(routed_ak),
      verifier: routed_sk.to_vec(),
      created_ms: 1,
      expires_ms: None,
      last_used_ms: None,
      disabled: false,
    },
  )
  .await
  .expect("put routed cred");
  ctxn.commit().await.expect("commit routed cred");

  let mut rtxn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      GlobalRouteRow::TABLE,
    )
    .await
    .expect("begin route");
  GlobalRouteRow::put(
    &mut rtxn,
    &GlobalRouteRow {
      route_key: format!("s3ak:{routed_ak}"),
      tenant_id: t1_tid.get(),
      engine_id: EngineId::S3.get(),
      resource_id: 0,
      kind: 0,
    },
  )
  .await
  .expect("put route");
  rtxn.commit().await.expect("commit route");

  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj,
    S3GatewayCfg::default(),
    stop.clone(),
  )
  .expect("bind gateway");
  let addr = bound.local_addr().expect("local addr");
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();

  // Unrouted credential on ROOT must NOT authenticate via fallback to TenantId::ROOT.
  let unrouted_resp = send_signed(
    (addr, &host),
    "GET",
    "/",
    (root_custom_ak, root_custom_sk),
    &[],
    b"",
  )
  .await;
  assert_eq!(unrouted_resp.status, 403);
  assert_eq!(
    xml_tag(unrouted_resp.body_str(), "Code").as_deref(),
    Some("InvalidAccessKeyId")
  );

  // Completely unknown non-AK key must fail with InvalidAccessKeyId.
  let unknown_resp = send_signed(
    (addr, &host),
    "GET",
    "/",
    ("unknown-ak-must-reject", b"x"),
    &[],
    b"",
  )
  .await;
  assert_eq!(unknown_resp.status, 403);
  assert_eq!(
    xml_tag(unknown_resp.body_str(), "Code").as_deref(),
    Some("InvalidAccessKeyId")
  );

  // Explicitly routed custom key resolves to t1 and succeeds.
  let routed_resp = send_signed((addr, &host), "GET", "/", (routed_ak, routed_sk), &[], b"").await;
  assert_eq!(routed_resp.status, 200);

  // Suspending t1 from another plane updates gateway gate via CDC once the stale window elapses.
  let plane2 = TenantPlane::new(kv).expect("plane2");
  plane2
    .set_suspended(TenantId::ROOT, t1_tid, true)
    .await
    .expect("suspend t1");
  sleep(Duration::from_millis(60)).await;
  let suspended_resp = send_signed(
    (addr, &host),
    "GET",
    "/",
    (t1_ak.as_str(), t1_sk.as_slice()),
    &[],
    b"",
  )
  .await;
  assert_eq!(suspended_resp.status, 403);
  assert_eq!(
    xml_tag(suspended_resp.body_str(), "Code").as_deref(),
    Some("AccessDenied")
  );

  plane2
    .set_suspended(TenantId::ROOT, t1_tid, false)
    .await
    .expect("unsuspend t1");
  sleep(Duration::from_millis(60)).await;
  let resumed_resp = send_signed(
    (addr, &host),
    "GET",
    "/",
    (t1_ak.as_str(), t1_sk.as_slice()),
    &[],
    b"",
  )
  .await;
  assert_eq!(resumed_resp.status, 200);

  stop.trigger();
  let _ = srv.await;
}

#[test]
fn gv1_23_cred_id_overflow_fails_explicitly_without_u32_truncation() {
  MockRuntime::new()
    .expect("mock runtime")
    .block_on(Box::pin(async {
      let kv = MemKvStore::new();
      let plane = TenantPlane::new(kv).expect("plane");
      plane.bootstrap_root(EngineMask::ALL).await.expect("root");
      let (_, owner_session, ..) =
        setup_tenant_owner(&plane, "overflow-org", "overflow-org", b"owner-sec").await;

      assert!(
        plane
          .raise_alloc_floor(AllocCategory::Credential, u64::from(u32::MAX) + 1)
          .await
          .is_ok(),
        "raise credential allocator floor above u32::MAX"
      );

      let (perm_ak, perm_rec) = provision_s3_credential(
        &plane,
        &owner_session,
        owner_session.principal_id.get(),
        b"perm-secret",
      )
      .await
      .expect("FD2_22 permanent credential above u32::MAX must preserve full u64");
      assert!(perm_rec.credential_id > u64::from(u32::MAX));
      assert_eq!(
        decode_s3_access_key(&perm_ak)
          .expect("decode perm AK2")
          .credential_id(),
        perm_rec.credential_id
      );

      let scoped = provision_s3_scoped_credential(
        &plane,
        &owner_session,
        &S3ScopedCredReq {
          principal_id: owner_session.principal_id.get(),
          secret: b"scoped-secret",
          bucket: "bucket-a",
          key_prefix: "",
          cap_mask: 1,
          max_object_bytes: 0,
          ttl_secs: 60,
        },
      )
      .await
      .expect("FD2_22 scoped credential above u32::MAX must preserve full u64");
      assert!(scoped.credential_id > u64::from(u32::MAX));
      assert_eq!(
        decode_s3_access_key(&scoped.access_key)
          .expect("decode scoped AK2")
          .credential_id(),
        scoped.credential_id
      );

      assert!(
        plane
          .raise_alloc_floor(
            AllocCategory::Credential,
            u64::try_from(i64::MAX).expect("i64::MAX") + 1,
          )
          .await
          .is_ok(),
        "raise credential allocator floor to i64::MAX watermark"
      );
      let perm_err = provision_s3_credential(
        &plane,
        &owner_session,
        owner_session.principal_id.get(),
        b"perm-overflow-secret",
      )
      .await
      .expect_err("permanent credential allocation above i64::MAX must fail explicitly");
      assert_eq!(perm_err.code(), S3ErrCode::InternalError);

      let scoped_err = provision_s3_scoped_credential(
        &plane,
        &owner_session,
        &S3ScopedCredReq {
          principal_id: owner_session.principal_id.get(),
          secret: b"scoped-overflow-secret",
          bucket: "bucket-a",
          key_prefix: "",
          cap_mask: 1,
          max_object_bytes: 0,
          ttl_secs: 60,
        },
      )
      .await
      .expect_err("scoped credential allocation above i64::MAX must fail explicitly");
      assert_eq!(scoped_err.code(), S3ErrCode::InternalError);
    }));
}

#[test]
fn gv1_23_usage_lease_keys_match_kv_rel_table_encoding() {
  MockRuntime::new()
    .expect("mock runtime")
    .block_on(Box::pin(async {
      let kv = MemKvStore::new();
      let tid = TenantId::new(42).expect("tid");
      let entry = S3UsageFlushEntry {
        key: S3UsageBucketKey {
          tenant_id: tid,
          bucket_id: 99,
          incarnation: 3,
          hour_ts: 500,
        },
        counters: S3UsageCounters {
          raw: RawUsageDelta {
            read_row_cnt: 1,
            write_row_cnt: 3,
            storage_byte_delta: 1_024,
            read_byte: 256,
            write_byte: 512,
            lua_cpu_ns: 0,
          },
          meta: MetaUsageDelta {
            meta_byte_delta: 64,
            db_cnt_delta: 0,
            table_cnt_delta: 0,
            obj_cnt_delta: 2,
          },
        },
      };
      let delta_row = entry.to_usage_delta_row();
      let meta_row = entry.to_usage_meta_delta_row(7, 11);
      let delta_expected = KvRelTable::new(USAGE_DELTA_SCHEMA.to_table_meta())
        .row_key(&delta_row.key().shard_key(), &delta_row.key().to_handle())
        .expect("delta row key")
        .into_vec();
      let meta_expected = KvRelTable::new(USAGE_META_DELTA_SCHEMA.to_table_meta())
        .row_key(&meta_row.key().shard_key(), &meta_row.key().to_handle())
        .expect("meta row key")
        .into_vec();

      let rows = encode_s3_usage_kv_rows(&entry, 7, 11).expect("encode usage rows");
      assert_eq!(rows[0].key, delta_expected);
      assert_eq!(rows[1].key, meta_expected);

      accumulate_s3_usage_kv_rows(&kv, from_ref(&entry), 7, 11)
        .await
        .expect("accumulate usage rows");
      assert!(
        kv.get(&delta_expected, None, None)
          .await
          .expect("read delta")
          .is_some()
      );
      assert!(
        kv.get(&meta_expected, None, None)
          .await
          .expect("read meta")
          .is_some()
      );
    }));
}
