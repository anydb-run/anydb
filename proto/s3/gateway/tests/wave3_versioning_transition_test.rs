//! Wave-3 regression tests for `Unversioned -> Suspended / Enabled` transitions on 2-key objects:
//! ordinary `DELETE`, batch `DeleteObjects`, `DELETE ?versionId=null` (solo and post-overwrite,
//! including Object Lock enforcement), and lifecycle expiration blob/metadata reclamation.

mod common;
#[path = "common/gw_base.rs"]
mod gw;

use core::time::Duration;
use std::net::SocketAddr;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::{
  OBJ_BLOB_ENTRY, OBJ_EXTRA_META, OBJ_OBJECT_CURRENT, OBJ_OBJECT_VERSION, OBJ_PACK_BACKREF,
  OBJ_PACK_CATALOG, OBJ_PACK_OBJ_REF, OBJ_PREFIX, OBJ_UPPER, OBJ_VERSION_LIST, OBJ_VERSION_META,
};
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway, meta::version_list_object_range};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_type::EngineId;
use common::{HttpResp, send_signed, setup_tenant_owner, xml_tag};
use gw::{assert_s3_err, init_plane, start_gateway_with_obj};
use hio::{spawn_local, time::sleep};
use ordkey::{KeyEncoder, prefix_end};

const PACK_BLOB_LEN: usize = 32 * 1024;
const STRIP_BLOB_LEN: usize = 1024 * 1024 + 128;

async fn scan_bucket_sub_cnt(kv: &MemKvStore, sub: u8, bid: u64) -> usize {
  let start = KeyEncoder::from_sink(vec![OBJ_PREFIX, sub])
    .u64(bid)
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  kv.scan(&KeyRange::forward(start, end, 256), None, None)
    .await
    .expect("scan bucket sub")
    .len()
}

async fn scan_global_sub_cnt(kv: &MemKvStore, sub: u8) -> usize {
  let start = vec![OBJ_PREFIX, sub];
  let end = vec![OBJ_PREFIX, sub.saturating_add(1)];
  kv.scan(&KeyRange::forward(start, end, 256), None, None)
    .await
    .expect("scan global sub")
    .len()
}

async fn scan_key_vl_cnt(kv: &MemKvStore, bid: u64, key: &str) -> usize {
  let (start, end) = version_list_object_range(bid, key);
  kv.scan(&KeyRange::forward(start, end, 64), None, None)
    .await
    .expect("scan key vl")
    .len()
}

fn assert_bucket_usage(resp: &HttpResp, exp_bytes: u64, exp_objs: u64, ctx: &str) {
  assert_eq!(resp.status, 200, "{ctx}: usage status={}", resp.status);
  let xml = resp.body_str();
  let got_bytes: u64 = xml_tag(xml, "LogicalBytes")
    .expect("LogicalBytes")
    .parse()
    .expect("parse LogicalBytes");
  let got_objs: u64 = xml_tag(xml, "ObjectCount")
    .expect("ObjectCount")
    .parse()
    .expect("parse ObjectCount");
  assert_eq!(
    (got_bytes, got_objs),
    (exp_bytes, exp_objs),
    "{ctx}: unexpected BucketUsageResult {xml}"
  );
}

struct Gw {
  addr: SocketAddr,
  host: String,
  ak: String,
  sk: Vec<u8>,
}

impl Gw {
  async fn req(&self, m: &str, p: &str, body: &[u8]) -> HttpResp {
    send_signed(
      (self.addr, &self.host),
      m,
      p,
      (&self.ak, self.sk.as_slice()),
      &[],
      body,
    )
    .await
  }

  async fn put_ok(&self, p: &str, body: &[u8]) -> HttpResp {
    let r = self.req("PUT", p, body).await;
    assert_eq!(r.status, 200, "PUT {p}: {}", r.body_str());
    r
  }
}

#[hio::test]
async fn wave3_unversioned_to_suspended_delete_batch_and_null_vid_cleanup() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "tr-susp-del", "trsdel", b"tr-susp-del-secret").await;
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/tr-susp", creds, &[], b"")
      .await
      .status,
    200
  );
  let bid = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "tr-susp")
    .await
    .expect("lookup")
    .expect("bucket")
    .resource_id;

  let pack_body = vec![b'P'; PACK_BLOB_LEN];
  let batch_body = vec![b'B'; PACK_BLOB_LEN];
  let strip_body = vec![b'S'; STRIP_BLOB_LEN];

  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/tr-susp/del-plain.bin",
      creds,
      &[],
      &pack_body
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/tr-susp/batch-plain.bin",
      creds,
      &[],
      &batch_body
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/tr-susp/del-null.bin",
      creds,
      &[],
      &strip_body
    )
    .await
    .status,
    200
  );

  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_OBJECT_CURRENT, bid).await, 3);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_VERSION_LIST, bid).await, 3);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_OBJECT_VERSION, bid).await, 0);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_VERSION_META, bid).await, 0);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_EXTRA_META, bid).await, 0);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_BLOB_ENTRY).await, 3);
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .expect("list blobs")
      .item_li
      .len(),
    3
  );
  let total_bytes = (PACK_BLOB_LEN * 2 + STRIP_BLOB_LEN) as u64;
  let u0 = send_signed((addr, &host), "GET", "/tr-susp?usage", creds, &[], b"").await;
  assert_bucket_usage(&u0, total_bytes, 3, "before suspend");

  // Transition Unversioned -> Suspended without rewriting pre-existing 2-key objects.
  let susp_xml = b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/tr-susp?versioning",
      creds,
      &[],
      susp_xml
    )
    .await
    .status,
    200
  );

  // 1) Ordinary DELETE without versionId replaces 2-key object with null delete marker,
  // reclaims its Pack blob + old 0x36, and decrements bucket usage.
  let d1 = send_signed(
    (addr, &host),
    "DELETE",
    "/tr-susp/del-plain.bin",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(d1.status, 204);
  assert_eq!(d1.header("x-amz-delete-marker"), Some("true"));
  assert_eq!(d1.header("x-amz-version-id"), Some("null"));
  assert_eq!(scan_key_vl_cnt(&kv, bid, "del-plain.bin").await, 1);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_BLOB_ENTRY).await, 2);
  let u1 = send_signed((addr, &host), "GET", "/tr-susp?usage", creds, &[], b"").await;
  assert_bucket_usage(&u1, (PACK_BLOB_LEN + STRIP_BLOB_LEN) as u64, 2, "after d1");

  // 2) Batch POST ?delete without versionId on pre-existing 2-key Pack object.
  let batch_xml = b"<Delete><Object><Key>batch-plain.bin</Key></Object></Delete>";
  let d2 = send_signed(
    (addr, &host),
    "POST",
    "/tr-susp?delete",
    creds,
    &[],
    batch_xml,
  )
  .await;
  assert_eq!(d2.status, 200);
  assert!(d2.body_str().contains("<DeleteMarker>true</DeleteMarker>"));
  assert_eq!(scan_key_vl_cnt(&kv, bid, "batch-plain.bin").await, 1);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_BLOB_ENTRY).await, 1);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_PACK_CATALOG).await, 0);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_PACK_BACKREF, bid).await, 0);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_PACK_OBJ_REF).await, 0);
  let u2 = send_signed((addr, &host), "GET", "/tr-susp?usage", creds, &[], b"").await;
  assert_bucket_usage(&u2, STRIP_BLOB_LEN as u64, 1, "after batch delete");

  // 3) DELETE ?versionId=null when 0x35 "null" was never materialized yet deletes the 2-key Strip object.
  let d3 = send_signed(
    (addr, &host),
    "DELETE",
    "/tr-susp/del-null.bin?versionId=null",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(d3.status, 204);
  assert_eq!(d3.header("x-amz-version-id"), Some("null"));
  assert_ne!(d3.header("x-amz-delete-marker"), Some("true"));
  assert_s3_err(
    &send_signed(
      (addr, &host),
      "GET",
      "/tr-susp/del-null.bin",
      creds,
      &[],
      b"",
    )
    .await,
    404,
    "NoSuchKey",
    "get deleted null current",
  );
  assert_s3_err(
    &send_signed(
      (addr, &host),
      "GET",
      "/tr-susp/del-null.bin?versionId=null",
      creds,
      &[],
      b"",
    )
    .await,
    404,
    "NoSuchVersion",
    "get deleted null version",
  );
  assert_eq!(scan_key_vl_cnt(&kv, bid, "del-null.bin").await, 0);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_OBJECT_CURRENT, bid).await, 0);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_BLOB_ENTRY).await, 0);
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .expect("list blobs empty")
      .item_li
      .len(),
    0
  );
  let u3 = send_signed((addr, &host), "GET", "/tr-susp?usage", creds, &[], b"").await;
  assert_bucket_usage(&u3, 0, 0, "after delete ?versionId=null");

  // Cleaning up the null delete marker removes the remaining 0x36 entry.
  let d4 = send_signed(
    (addr, &host),
    "DELETE",
    "/tr-susp/del-plain.bin?versionId=null",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(d4.status, 204);
  assert_eq!(scan_key_vl_cnt(&kv, bid, "del-plain.bin").await, 0);

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn wave3_unversioned_to_suspended_lifecycle_expiration_reclaims_pack_and_strip() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "tr-susp-lc", "trslc", b"tr-susp-lc-secret").await;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: Some(Duration::from_millis(20)),
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("addr");
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let srv = spawn_local(async move { bound.serve().await });

  assert_eq!(
    send_signed((addr, &host), "PUT", "/tr-lc", creds, &[], b"")
      .await
      .status,
    200
  );
  let bid = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "tr-lc")
    .await
    .expect("lookup")
    .expect("bucket")
    .resource_id;

  let pack_body = vec![b'K'; PACK_BLOB_LEN];
  let strip_body = vec![b'L'; STRIP_BLOB_LEN];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/tr-lc/logs/pack.bin",
      creds,
      &[],
      &pack_body
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/tr-lc/logs/strip.bin",
      creds,
      &[],
      &strip_body
    )
    .await
    .status,
    200
  );
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_BLOB_ENTRY).await, 2);
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .expect("list before lc")
      .item_li
      .len(),
    2
  );

  // Switch Unversioned -> Suspended, then apply past-date Expiration rule.
  let susp_xml = b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/tr-lc?versioning",
      creds,
      &[],
      susp_xml
    )
    .await
    .status,
    200
  );
  let lc_xml = br#"<LifecycleConfiguration>
    <Rule>
      <ID>expire-suspended-2key</ID>
      <Filter><Prefix>logs/</Prefix></Filter>
      <Status>Enabled</Status>
      <Expiration><Date>2020-01-01T00:00:00.000Z</Date></Expiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed((addr, &host), "PUT", "/tr-lc?lifecycle", creds, &[], lc_xml)
      .await
      .status,
    200
  );

  let mut both_expired = false;
  for _ in 0..50 {
    sleep(Duration::from_millis(20)).await;
    let r1 = send_signed(
      (addr, &host),
      "GET",
      "/tr-lc/logs/pack.bin",
      creds,
      &[],
      b"",
    )
    .await;
    let r2 = send_signed(
      (addr, &host),
      "GET",
      "/tr-lc/logs/strip.bin",
      creds,
      &[],
      b"",
    )
    .await;
    let obj_empty = obj
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .expect("poll blobs")
      .item_li
      .is_empty();
    let u = send_signed((addr, &host), "GET", "/tr-lc?usage", creds, &[], b"").await;
    let usage_zero = u.status == 200
      && xml_tag(u.body_str(), "LogicalBytes").as_deref() == Some("0")
      && xml_tag(u.body_str(), "ObjectCount").as_deref() == Some("0");
    if r1.status == 404 && r2.status == 404 && obj_empty && usage_zero {
      both_expired = true;
      break;
    }
  }
  assert!(
    both_expired,
    "lifecycle must expire both 2-key objects and reclaim blobs/usage after suspend"
  );

  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_OBJECT_CURRENT, bid).await, 0);
  // Only the newly created null delete-marker 0x36 remains per key (zero 0x36 ghosts).
  assert_eq!(scan_key_vl_cnt(&kv, bid, "logs/pack.bin").await, 1);
  assert_eq!(scan_key_vl_cnt(&kv, bid, "logs/strip.bin").await, 1);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_BLOB_ENTRY).await, 0);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_PACK_CATALOG).await, 0);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_PACK_BACKREF, bid).await, 0);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_PACK_OBJ_REF).await, 0);
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .expect("list after lc")
      .item_li
      .len(),
    0
  );
  let u = send_signed((addr, &host), "GET", "/tr-lc?usage", creds, &[], b"").await;
  assert_bucket_usage(&u, 0, 0, "after lifecycle expire");

  let lv = send_signed((addr, &host), "GET", "/tr-lc?versions", creds, &[], b"").await;
  assert_eq!(lv.status, 200);
  assert!(!lv.body_str().contains("<Version>"));
  assert!(lv.body_str().contains("<DeleteMarker>"));

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn wave3_unversioned_to_enabled_delete_null_alone_locked_and_after_overwrite() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "tr-en-del", "trend", b"tr-en-del-secret").await;
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let gw = Gw { addr, host, ak, sk };

  gw.put_ok("/tr-en", b"").await;
  let bid = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "tr-en")
    .await
    .expect("lookup")
    .expect("bucket")
    .resource_id;

  let solo_body = vec![b'N'; PACK_BLOB_LEN];
  let over_body = vec![b'M'; PACK_BLOB_LEN];
  gw.put_ok("/tr-en/null-only.bin", &solo_body).await;
  gw.put_ok("/tr-en/overwrite.bin", &over_body).await;

  // Switch Unversioned -> Enabled and enable Object Lock so lock enforcement on 2-key null is tested.
  gw.put_ok(
    "/tr-en?versioning",
    b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
  )
  .await;
  gw.put_ok("/tr-en?object-lock", b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>").await;

  // Case A: 2-key null object without 0x35 — Legal Hold blocks DELETE ?versionId=null.
  gw.put_ok(
    "/tr-en/null-only.bin?legal-hold&versionId=null",
    b"<LegalHold><Status>ON</Status></LegalHold>",
  )
  .await;
  assert_s3_err(
    &gw
      .req("DELETE", "/tr-en/null-only.bin?versionId=null", b"")
      .await,
    403,
    "AccessDenied",
    "locked 2-key null delete blocked",
  );
  gw.put_ok(
    "/tr-en/null-only.bin?legal-hold&versionId=null",
    b"<LegalHold><Status>OFF</Status></LegalHold>",
  )
  .await;

  let d_solo = gw
    .req("DELETE", "/tr-en/null-only.bin?versionId=null", b"")
    .await;
  assert_eq!(
    (d_solo.status, d_solo.header("x-amz-version-id")),
    (204, Some("null"))
  );
  assert_eq!(scan_key_vl_cnt(&kv, bid, "null-only.bin").await, 0);
  assert_s3_err(
    &gw.req("GET", "/tr-en/null-only.bin", b"").await,
    404,
    "NoSuchKey",
    "solo null removed from current",
  );
  assert_s3_err(
    &gw
      .req("GET", "/tr-en/null-only.bin?versionId=null", b"")
      .await,
    404,
    "NoSuchVersion",
    "solo null version gone",
  );
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_BLOB_ENTRY).await, 1);

  // Case B: overwrite 2-key null object with new version v2, then DELETE ?versionId=null.
  let v2_body = b"v2-after-unversioned-inline";
  let put_v2 = gw.put_ok("/tr-en/overwrite.bin", v2_body).await;
  let v2_vid = put_v2
    .header("x-amz-version-id")
    .expect("v2 version id")
    .to_owned();
  assert_ne!(v2_vid, "null");

  let got_null_before = gw
    .req("GET", "/tr-en/overwrite.bin?versionId=null", b"")
    .await;
  assert_eq!(
    (got_null_before.status, got_null_before.body.as_slice()),
    (200, over_body.as_slice())
  );

  let d_over_null = gw
    .req("DELETE", "/tr-en/overwrite.bin?versionId=null", b"")
    .await;
  assert_eq!(
    (d_over_null.status, d_over_null.header("x-amz-version-id")),
    (204, Some("null"))
  );

  let got_cur = gw.req("GET", "/tr-en/overwrite.bin", b"").await;
  assert_eq!(
    (
      got_cur.status,
      got_cur.header("x-amz-version-id"),
      got_cur.body.as_slice()
    ),
    (200, Some(v2_vid.as_str()), v2_body.as_slice())
  );
  assert_s3_err(
    &gw
      .req("GET", "/tr-en/overwrite.bin?versionId=null", b"")
      .await,
    404,
    "NoSuchVersion",
    "overwritten null version deleted",
  );
  assert_eq!(scan_key_vl_cnt(&kv, bid, "overwrite.bin").await, 1);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_BLOB_ENTRY).await, 0);
  assert_eq!(scan_global_sub_cnt(&kv, OBJ_PACK_CATALOG).await, 0);
  assert!(
    obj
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .expect("no pack blobs left")
      .item_li
      .is_empty()
  );
  let u_final = gw.req("GET", "/tr-en?usage", b"").await;
  assert_bucket_usage(&u_final, v2_body.len() as u64, 1, "final enabled usage");

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn wave3_enabled_to_suspended_preserves_assigned_inline_versions() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (_tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "tr-en-susp", "trens", b"tr-en-susp-secret").await;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: Some(Duration::from_millis(20)),
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("addr");
  let gw = Gw {
    addr,
    host: addr.to_string(),
    ak,
    sk,
  };
  let srv = spawn_local(async move { bound.serve().await });

  let en_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  let susp_xml = b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>";
  gw.put_ok("/en-susp", b"").await;
  gw.put_ok("/en-susp?versioning", en_xml).await;

  let (b_put, b_del, b_lc, b_dbl1, b_dbl2) = (
    b"assigned-inline-put-v1",
    b"assigned-inline-del-v1",
    b"assigned-inline-lc-v1",
    b"assigned-inline-dbl-v1",
    b"assigned-inline-dbl-v2",
  );
  let v_put = gw
    .put_ok("/en-susp/put.txt", b_put)
    .await
    .header("x-amz-version-id")
    .expect("v_put")
    .to_owned();
  let v_del = gw
    .put_ok("/en-susp/del.txt", b_del)
    .await
    .header("x-amz-version-id")
    .expect("v_del")
    .to_owned();
  let v_lc = gw
    .put_ok("/en-susp/lc/exp.txt", b_lc)
    .await
    .header("x-amz-version-id")
    .expect("v_lc")
    .to_owned();
  let v_dbl1 = gw
    .put_ok("/en-susp/dbl.txt", b_dbl1)
    .await
    .header("x-amz-version-id")
    .expect("v_dbl1")
    .to_owned();

  // Suspended Put/Delete/LifecycleExpire must preserve existing Assigned inline versions.
  gw.put_ok("/en-susp?versioning", susp_xml).await;

  let b_put2 = b"suspended-null-put-v2";
  gw.put_ok("/en-susp/put.txt", b_put2).await;
  let g_put1 = gw
    .req("GET", &format!("/en-susp/put.txt?versionId={v_put}"), b"")
    .await;
  assert_eq!(
    (g_put1.status, g_put1.body.as_slice()),
    (200, b_put.as_slice())
  );
  let g_put2 = gw.req("GET", "/en-susp/put.txt", b"").await;
  assert_eq!(
    (g_put2.status, g_put2.body.as_slice()),
    (200, b_put2.as_slice())
  );
  let lv_put = gw.req("GET", "/en-susp?versions&prefix=put.txt", b"").await;
  assert!(
    lv_put.body_str().contains(&v_put) && lv_put.body_str().contains("<VersionId>null</VersionId>")
  );

  let d_del = gw.req("DELETE", "/en-susp/del.txt", b"").await;
  assert_eq!(d_del.status, 204);
  assert_eq!(gw.req("GET", "/en-susp/del.txt", b"").await.status, 404);
  let g_del1 = gw
    .req("GET", &format!("/en-susp/del.txt?versionId={v_del}"), b"")
    .await;
  assert_eq!(
    (g_del1.status, g_del1.body.as_slice()),
    (200, b_del.as_slice())
  );
  let lv_del = gw.req("GET", "/en-susp?versions&prefix=del.txt", b"").await;
  assert!(lv_del.body_str().contains(&v_del) && lv_del.body_str().contains("<DeleteMarker>"));

  // Suspended Delete -> Enabled Put(v2) -> Suspended Delete must preserve both v1 and v2 inline payloads.
  assert_eq!(gw.req("DELETE", "/en-susp/dbl.txt", b"").await.status, 204);
  gw.put_ok("/en-susp?versioning", en_xml).await;
  let v_dbl2 = gw
    .put_ok("/en-susp/dbl.txt", b_dbl2)
    .await
    .header("x-amz-version-id")
    .expect("v_dbl2")
    .to_owned();
  gw.put_ok("/en-susp?versioning", susp_xml).await;
  assert_eq!(gw.req("DELETE", "/en-susp/dbl.txt", b"").await.status, 204);
  let g_dbl1 = gw
    .req("GET", &format!("/en-susp/dbl.txt?versionId={v_dbl1}"), b"")
    .await;
  let g_dbl2 = gw
    .req("GET", &format!("/en-susp/dbl.txt?versionId={v_dbl2}"), b"")
    .await;
  assert_eq!(
    (g_dbl1.status, g_dbl1.body.as_slice()),
    (200, b_dbl1.as_slice())
  );
  assert_eq!(
    (g_dbl2.status, g_dbl2.body.as_slice()),
    (200, b_dbl2.as_slice())
  );

  // Lifecycle expiration under Suspended mode spills Assigned inline payload before clearing 0x10.
  let lc_xml = br#"<LifecycleConfiguration><Rule><ID>exp-lc</ID><Filter><Prefix>lc/</Prefix></Filter><Status>Enabled</Status><Expiration><Date>2020-01-01T00:00:00.000Z</Date></Expiration></Rule></LifecycleConfiguration>"#;
  gw.put_ok("/en-susp?lifecycle", lc_xml).await;
  let mut lc_done = false;
  for _ in 0..50 {
    sleep(Duration::from_millis(20)).await;
    if gw.req("GET", "/en-susp/lc/exp.txt", b"").await.status == 404 {
      lc_done = true;
      break;
    }
  }
  assert!(lc_done, "lifecycle must expire lc/exp.txt under Suspended");
  let g_lc = gw
    .req("GET", &format!("/en-susp/lc/exp.txt?versionId={v_lc}"), b"")
    .await;
  assert_eq!((g_lc.status, g_lc.body.as_slice()), (200, b_lc.as_slice()));
  let lv_lc = gw.req("GET", "/en-susp?versions&prefix=lc/", b"").await;
  assert!(lv_lc.body_str().contains(&v_lc) && lv_lc.body_str().contains("<DeleteMarker>"));

  let exp_bytes =
    (b_put.len() + b_put2.len() + b_del.len() + b_lc.len() + b_dbl1.len() + b_dbl2.len()) as u64;
  let u = gw.req("GET", "/en-susp?usage", b"").await;
  assert_bucket_usage(&u, exp_bytes, 6, "enabled->suspended preserved usage");

  stop.trigger();
  let _ = srv.await;
}
