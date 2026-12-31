//! Regression tests for IF181 retired-bucket cleanup: bounded object/version/blob draining,
//! cross-bucket shared-blob preservation, Object Lock fail-closed enforcement, and retry recovery.

mod common;
#[path = "common/gw_base.rs"]
mod gw;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::{
  S3BucketAdapter,
  key::{
    OBJ_OBJECT_CURRENT, OBJ_OBJECT_VERSION, OBJ_PACK_BACKREF, OBJ_PREFIX, OBJ_UPPER,
    cleanup_bucket_key,
  },
};
use anydb_s3_gateway::{S3ErrCode, S3Store};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_tenant::EngineHub;
use anydb_spi_type::EngineId;
use common::{send_signed, setup_tenant_owner};
use gw::{assert_s3_err, init_plane, start_gateway_with_obj};
use hio::time::{try_reset_wall_clock, try_set_wall_clock_us};
use ordkey::{KeyEncoder, prefix_end};

const LOCK_BASE_SEC: u64 = 1_767_225_600;
const RET_UNTIL_ISO: &str = "2026-01-01T00:05:00Z";
const AFTER_EXPIRY_SEC: u64 = 1_767_226_000;
const LARGE_BLOB_LEN: usize = 32 * 1024;
const BUCKET_SUBDOMAINS: [u8; 10] = [
  OBJ_OBJECT_CURRENT,
  OBJ_OBJECT_VERSION,
  OBJ_PACK_BACKREF,
  0x30,
  0x31,
  0x32,
  0x34,
  0x35,
  0x36,
  0x37,
];

fn bucket_sub_range(sub: u8, bucket_id: u64) -> (Vec<u8>, Vec<u8>) {
  let start = KeyEncoder::from_sink(vec![OBJ_PREFIX, sub])
    .u64(bucket_id)
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

async fn assert_bucket_kv_drained(kv: &MemKvStore, bucket_id: u64) {
  assert_eq!(
    kv.get(&cleanup_bucket_key(bucket_id), None, None)
      .await
      .expect("get marker"),
    None
  );
  for sub in BUCKET_SUBDOMAINS {
    let (start, end) = bucket_sub_range(sub, bucket_id);
    let rows = kv
      .scan(&KeyRange::forward(start, end, 8), None, None)
      .await
      .expect("scan subdomain");
    assert!(
      rows.is_empty(),
      "bucket {bucket_id} still has {} rows in subdomain 0x{sub:02x}",
      rows.len()
    );
  }
}

async fn count_bucket_object_rows(kv: &MemKvStore, bucket_id: u64) -> usize {
  let (start, end) = bucket_sub_range(OBJ_OBJECT_CURRENT, bucket_id);
  kv.scan(&KeyRange::forward(start, end, 1024), None, None)
    .await
    .expect("scan current")
    .len()
}

#[hio::test]
async fn if181_non_empty_bucket_cleans_inline_blobs_and_versions_across_bounded_pages() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, session, ak, sk) =
    setup_tenant_owner(&plane, "if181-clean", "if181c", b"if181-clean-secret").await;
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/retire-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "PUT", "/keep-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let ver_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/retire-bkt?versioning",
      creds,
      &[],
      ver_xml
    )
    .await
    .status,
    200
  );

  // Seed >256 inline objects to span multiple 256-row cleanup batches.
  for idx in 0..260_usize {
    let r = send_signed(
      (addr, &host),
      "PUT",
      &format!("/retire-bkt/small-{idx:03}"),
      creds,
      &[],
      b"inline-payload",
    )
    .await;
    assert_eq!(r.status, 200);
  }

  // Seed multi-version out-of-line blobs plus a delete marker.
  let v1_body = vec![b'A'; LARGE_BLOB_LEN];
  let v2_body = vec![b'B'; LARGE_BLOB_LEN];
  let b_body = vec![b'C'; LARGE_BLOB_LEN];
  let keep_body = vec![b'K'; LARGE_BLOB_LEN];

  let r_v1 = send_signed(
    (addr, &host),
    "PUT",
    "/retire-bkt/large-a",
    creds,
    &[],
    &v1_body,
  )
  .await;
  assert_eq!(r_v1.status, 200);
  assert!(r_v1.header("x-amz-version-id").is_some());

  let r_v2 = send_signed(
    (addr, &host),
    "PUT",
    "/retire-bkt/large-a",
    creds,
    &[],
    &v2_body,
  )
  .await;
  assert_eq!(r_v2.status, 200);
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/retire-bkt/large-b",
      creds,
      &[],
      &b_body
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/retire-bkt/del-target",
      creds,
      &[],
      b"to-delete"
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      "/retire-bkt/del-target",
      creds,
      &[],
      b""
    )
    .await
    .status,
    204
  );

  // Zero-copy CopyObject into keep-bkt shares large-a v2's BlobEntry (ref_cnt = 2).
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/keep-bkt/copied-a",
      creds,
      &[("x-amz-copy-source", "/retire-bkt/large-a")],
      b""
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/keep-bkt/own.bin",
      creds,
      &[],
      &keep_body
    )
    .await
    .status,
    200
  );

  let before_blobs = obj.list_page(&ListPageReq::prefix("", 64)).await.unwrap();
  assert_eq!(before_blobs.item_li.len(), 4);

  let retire_res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "retire-bkt")
    .await
    .unwrap()
    .expect("retire-bkt");
  plane
    .retire_resource(
      &EngineHub::new(S3BucketAdapter),
      &session,
      retire_res.resource_id,
      true,
    )
    .await
    .unwrap();
  assert!(
    kv.get(&cleanup_bucket_key(retire_res.resource_id), None, None)
      .await
      .unwrap()
      .is_some()
  );

  let after_retire =
    send_signed((addr, &host), "GET", "/retire-bkt/large-a", creds, &[], b"").await;
  assert_s3_err(&after_retire, 404, "NoSuchBucket", "retired bucket get");

  let store = S3Store::new(kv.clone(), obj.clone()).unwrap();
  for _ in 0..8 {
    let _ = store
      .sweep_pending_cleanups(Some(retire_res.resource_id))
      .await
      .unwrap();
    if kv
      .get(&cleanup_bucket_key(retire_res.resource_id), None, None)
      .await
      .unwrap()
      .is_none()
    {
      break;
    }
  }

  assert_bucket_kv_drained(&kv, retire_res.resource_id).await;

  // Only the shared copied-a blob and keep-bkt's own blob remain in ObjStore.
  let after_blobs = obj.list_page(&ListPageReq::prefix("", 64)).await.unwrap();
  assert_eq!(after_blobs.item_li.len(), 2);

  let got_copied = send_signed((addr, &host), "GET", "/keep-bkt/copied-a", creds, &[], b"").await;
  assert_eq!(got_copied.status, 200);
  assert_eq!(got_copied.body, v2_body);
  let got_own = send_signed((addr, &host), "GET", "/keep-bkt/own.bin", creds, &[], b"").await;
  assert_eq!(got_own.status, 200);
  assert_eq!(got_own.body, keep_body);

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn if181_fail_closed_on_legal_hold_and_unexpired_retention_then_retries_on_expiry() {
  try_set_wall_clock_us(LOCK_BASE_SEC * 1_000_000).expect("pin wall clock");
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, session, ak, sk) =
    setup_tenant_owner(&plane, "if181-lock", "if181l", b"if181-lock-secret").await;
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let creds = (ak.as_str(), sk.as_slice());

  for name in ["lh-bkt", "ret-bkt"] {
    assert_eq!(
      send_signed(
        (addr, &host),
        "PUT",
        &format!("/{name}"),
        creds,
        &[("x-amz-bucket-object-lock-enabled", "true")],
        b""
      )
      .await
      .status,
      200
    );
  }

  let payload = vec![b'L'; LARGE_BLOB_LEN];
  // Put v1 with Legal Hold ON, then overwrite with an unlocked v2 so lock lives only on non-current version.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lh-bkt/doc.bin",
      creds,
      &[("x-amz-object-lock-legal-hold", "ON")],
      &payload
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lh-bkt/doc.bin",
      creds,
      &[],
      &payload
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lh-bkt/unlocked.bin",
      creds,
      &[],
      &payload
    )
    .await
    .status,
    200
  );

  // Put COMPLIANCE-locked object in ret-bkt expiring at LOCK_BASE_SEC + 300s.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/ret-bkt/comp.bin",
      creds,
      &[
        ("x-amz-object-lock-mode", "COMPLIANCE"),
        ("x-amz-object-lock-retain-until-date", RET_UNTIL_ISO),
      ],
      &payload
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/ret-bkt/plain.txt",
      creds,
      &[],
      b"ok"
    )
    .await
    .status,
    200
  );

  let lh_res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "lh-bkt")
    .await
    .unwrap()
    .unwrap();
  let ret_res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "ret-bkt")
    .await
    .unwrap()
    .unwrap();

  let hub = EngineHub::new(S3BucketAdapter);
  plane
    .retire_resource(&hub, &session, lh_res.resource_id, true)
    .await
    .unwrap();
  plane
    .retire_resource(&hub, &session, ret_res.resource_id, true)
    .await
    .unwrap();

  let store = S3Store::new(kv.clone(), obj.clone()).unwrap();

  // Both legal-hold and unexpired retention must fail closed without deleting any KV rows or blobs.
  for rid in [lh_res.resource_id, ret_res.resource_id] {
    let err = store.sweep_pending_cleanups(Some(rid)).await.unwrap_err();
    assert_eq!(err.code(), S3ErrCode::AccessDenied);
    assert!(
      kv.get(&cleanup_bucket_key(rid), None, None)
        .await
        .unwrap()
        .is_some()
    );
    assert_eq!(count_bucket_object_rows(&kv, rid).await, 2);
  }
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .unwrap()
      .item_li
      .len(),
    4
  );

  // Advance wall clock past retention expiry; COMPLIANCE bucket drains cleanly while legal-hold bucket remains preserved.
  try_set_wall_clock_us(AFTER_EXPIRY_SEC * 1_000_000).expect("advance wall clock");
  assert_eq!(
    store
      .sweep_pending_cleanups(Some(ret_res.resource_id))
      .await
      .unwrap(),
    1
  );
  assert_bucket_kv_drained(&kv, ret_res.resource_id).await;
  assert_eq!(
    store
      .sweep_pending_cleanups(Some(ret_res.resource_id))
      .await
      .unwrap(),
    0
  );

  // Legal Hold bucket still fails closed across retries and preserves all 3 blobs.
  let err = store
    .sweep_pending_cleanups(Some(lh_res.resource_id))
    .await
    .unwrap_err();
  assert_eq!(err.code(), S3ErrCode::AccessDenied);
  assert_eq!(count_bucket_object_rows(&kv, lh_res.resource_id).await, 2);
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .unwrap()
      .item_li
      .len(),
    3
  );

  let _ = try_reset_wall_clock();
  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn if181_global_sweep_skips_governance_locked_bucket_and_retries_after_expiry() {
  try_set_wall_clock_us(LOCK_BASE_SEC * 1_000_000).expect("pin wall clock");
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, session, ak, sk) =
    setup_tenant_owner(&plane, "if181-gov", "if181g", b"if181-gov-secret").await;
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gov-bkt",
      creds,
      &[("x-amz-bucket-object-lock-enabled", "true")],
      b""
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "PUT", "/free-bkt", creds, &[], b"")
      .await
      .status,
    200
  );

  let payload = vec![b'G'; LARGE_BLOB_LEN];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/gov-bkt/item.bin",
      creds,
      &[
        ("x-amz-object-lock-mode", "GOVERNANCE"),
        ("x-amz-object-lock-retain-until-date", RET_UNTIL_ISO),
      ],
      &payload
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/free-bkt/item.bin",
      creds,
      &[],
      &payload
    )
    .await
    .status,
    200
  );

  let gov_res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "gov-bkt")
    .await
    .unwrap()
    .unwrap();
  let free_res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "free-bkt")
    .await
    .unwrap()
    .unwrap();

  let hub = EngineHub::new(S3BucketAdapter);
  plane
    .retire_resource(&hub, &session, gov_res.resource_id, true)
    .await
    .unwrap();
  plane
    .retire_resource(&hub, &session, free_res.resource_id, true)
    .await
    .unwrap();

  let store = S3Store::new(kv.clone(), obj.clone()).unwrap();

  // Global sweep drains free-bkt while skipping and preserving gov-bkt.
  assert_eq!(store.sweep_pending_cleanups(None).await.unwrap(), 1);
  assert_bucket_kv_drained(&kv, free_res.resource_id).await;
  assert!(
    kv.get(&cleanup_bucket_key(gov_res.resource_id), None, None)
      .await
      .unwrap()
      .is_some()
  );
  assert_eq!(count_bucket_object_rows(&kv, gov_res.resource_id).await, 1);
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .unwrap()
      .item_li
      .len(),
    1
  );

  // After retention expires, global sweep finishes gov-bkt cleanly and becomes idempotent.
  try_set_wall_clock_us(AFTER_EXPIRY_SEC * 1_000_000).expect("advance wall clock");
  assert_eq!(store.sweep_pending_cleanups(None).await.unwrap(), 1);
  assert_bucket_kv_drained(&kv, gov_res.resource_id).await;
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .unwrap()
      .item_li
      .len(),
    0
  );
  assert_eq!(store.sweep_pending_cleanups(None).await.unwrap(), 0);

  let _ = try_reset_wall_clock();
  stop.trigger();
  let _ = srv.await;
}
