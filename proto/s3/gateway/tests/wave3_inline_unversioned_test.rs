//! Wave-3 regression tests for inline `0x10 + 0x30` merge, 2-key unversioned writes,
//! dual-mode legacy fallbacks, overwrite cleanup, and zero-wait solo pack sealing.

mod common;
#[path = "common/gw_base.rs"]
mod gw;

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::{
  BlobRef, ObjectCurrentRecord, ObjectVersionRecord, Placement, S3BucketAdapter,
  key::{
    OBJ_EXTRA_META, OBJ_OBJECT_CURRENT, OBJ_OBJECT_VERSION, OBJ_PACK_CATALOG, OBJ_PREFIX,
    OBJ_VERSION_LIST, OBJ_VERSION_META, bucket_object_range, object_current_key,
    object_version_key, version_list_object_range,
  },
};
use anydb_s3_gateway::{
  PackSubmitResult, S3ErrCode, S3Store,
  meta::{
    BLOB_KIND_OBJECT, BlobEntry, DEFAULT_BUCKET_NS, ObjectExtraMeta, ObjectLockMeta,
    ObjectVersionMeta, RETENTION_COMPLIANCE, ScopedBlobCoord, StoredVersionId, VersionListEntry,
    blob_entry_key, compute_etag_bytes, extra_meta_key, push_unique_fence, version_list_key,
    version_meta_key,
  },
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_obj::{ListPageReq, ObjStore, PutCond};
use anydb_spi_tenant::EngineHub;
use anydb_spi_type::{EngineId, EngineMask};
use common::{send_signed, setup_tenant_owner, xml_tag};
use crc32c_simd::crc32c;
use gw::{assert_s3_err, init_plane, start_gateway_with_obj};

async fn scan_bucket_sub_cnt(kv: &MemKvStore, sub: u8, bucket_id: u64) -> usize {
  let mut start = vec![OBJ_PREFIX, sub];
  start.extend_from_slice(&bucket_id.to_be_bytes());
  let mut end = start.clone();
  if let Some(last) = end.last_mut() {
    *last = last.saturating_add(1);
  }
  kv.scan(&KeyRange::forward(start, end, 256), None, None)
    .await
    .expect("scan sub")
    .len()
}

async fn put_kv_row(kv: &MemKvStore, key: Vec<u8>, val: Vec<u8>) {
  let mut fences = Vec::new();
  push_unique_fence(kv, &mut fences, &key).expect("fence");
  let mut txn = kv.begin(None).await.expect("begin");
  txn.put(key, val).expect("put");
  txn.commit(&fences, None).await.expect("commit");
}

#[hio::test]
async fn unversioned_two_key_writes_and_overwrite_cleans_version_list() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) = setup_tenant_owner(&plane, "w3-u2k", "w3u2k", b"w3-u2k-secret").await;
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/u2k-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let bid = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "u2k-bkt")
    .await
    .expect("res")
    .expect("bucket")
    .resource_id;

  let inline_v1 = vec![0x11_u8; 1024];
  let pack_v1 = vec![0x22_u8; 32 * 1024];
  let strip_v1 = vec![0x33_u8; 2 * 1024 * 1024];
  for (name, body) in [
    ("in.bin", inline_v1.as_slice()),
    ("pk.bin", pack_v1.as_slice()),
    ("st.bin", strip_v1.as_slice()),
  ] {
    let r = send_signed(
      (addr, &host),
      "PUT",
      &format!("/u2k-bkt/{name}"),
      creds,
      &[],
      body,
    )
    .await;
    assert_eq!(r.status, 200);
    assert!(r.header("x-amz-version-id").is_none());
  }

  // Multipart upload in unversioned bucket also writes only 0x10 + 0x36.
  let init = send_signed(
    (addr, &host),
    "POST",
    "/u2k-bkt/mp.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init.status, 200);
  let uid = xml_tag(init.body_str(), "UploadId").expect("uid");
  let part_body = vec![0x44_u8; 20 * 1024];
  let up = send_signed(
    (addr, &host),
    "PUT",
    &format!("/u2k-bkt/mp.bin?partNumber=1&uploadId={uid}"),
    creds,
    &[],
    &part_body,
  )
  .await;
  assert_eq!(up.status, 200);
  let et1 = up.header("etag").expect("etag").to_owned();
  let comp_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{et1}</ETag></Part></CompleteMultipartUpload>"
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "POST",
      &format!("/u2k-bkt/mp.bin?uploadId={uid}"),
      creds,
      &[],
      comp_xml.as_bytes(),
    )
    .await
    .status,
    200
  );

  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_OBJECT_CURRENT, bid).await, 4);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_VERSION_LIST, bid).await, 4);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_EXTRA_META, bid).await, 0);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_OBJECT_VERSION, bid).await, 0);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_VERSION_META, bid).await, 0);

  for name in ["in.bin", "pk.bin", "st.bin", "mp.bin"] {
    let raw = kv
      .get(&object_current_key(bid, name), None, None)
      .await
      .expect("get cur")
      .expect("cur exists");
    let cur: ObjectCurrentRecord = icode::decode(&raw).expect("decode cur");
    assert_ne!(cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA, 0);
    assert!(!cur.http_meta_raw.is_empty());
  }

  // Overwrite inline and packed objects; old 0x36 rows must be deleted without leaving ghosts.
  let inline_v2 = b"inline-v2".to_vec();
  let pack_v2 = vec![0x55_u8; 24 * 1024];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/u2k-bkt/in.bin",
      creds,
      &[],
      &inline_v2
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/u2k-bkt/pk.bin",
      creds,
      &[],
      &pack_v2
    )
    .await
    .status,
    200
  );
  for (name, expected) in [
    ("in.bin", inline_v2.as_slice()),
    ("pk.bin", pack_v2.as_slice()),
  ] {
    let (vs, ve) = version_list_object_range(bid, name);
    let rows = kv
      .scan(&KeyRange::forward(vs, ve, 16), None, None)
      .await
      .expect("scan vl");
    assert_eq!(
      rows.len(),
      1,
      "{name} must have exactly one 0x36 row after overwrite"
    );
    let got = send_signed(
      (addr, &host),
      "GET",
      &format!("/u2k-bkt/{name}"),
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(got.status, 200);
    assert_eq!(got.body, expected);
  }
  let list_v2 = send_signed(
    (addr, &host),
    "GET",
    "/u2k-bkt?list-type=2",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(list_v2.status, 200);
  assert_eq!(list_v2.body_str().matches("<Contents>").count(), 4);
  assert!(list_v2.body_str().contains("<Size>9</Size>"));
  assert!(
    list_v2
      .body_str()
      .contains(&format!("<Size>{}</Size>", pack_v2.len()))
  );

  // Suspended versioning still skips 0x30 while keeping 0x11 and 0x35.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/sus-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/sus-bkt?versioning",
      creds,
      &[],
      b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>",
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/sus-bkt/s.txt",
      creds,
      &[],
      b"sus-v1"
    )
    .await
    .status,
    200
  );
  let sbid = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "sus-bkt")
    .await
    .expect("res")
    .expect("sus")
    .resource_id;
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_EXTRA_META, sbid).await, 0);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_OBJECT_VERSION, sbid).await, 1);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_VERSION_META, sbid).await, 1);

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn dual_mode_legacy_fallback_and_overwrite_cleanup() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) = setup_tenant_owner(&plane, "w3-leg", "w3leg", b"w3-leg-secret").await;
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/leg-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let bid = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "leg-bkt")
    .await
    .expect("res")
    .expect("leg")
    .resource_id;

  // Seed legacy 5-key out-of-line object (no OBJECT_FLAG_INLINE_EXTRA) + legacy inline without 0x30.
  let leg_body = vec![0x7a_u8; 32 * 1024];
  let leg_etag = compute_etag_bytes(&leg_body);
  let blob_id = 900_001_u64;
  let hlc_ms = 1_700_000_001_000_u64;
  let seq = 42_u64;
  let coord = ScopedBlobCoord::new(tid, bid, BLOB_KIND_OBJECT, "legacy.bin", blob_id);
  let ok = coord.to_obj_key().expect("obj key");
  obj
    .put(&ok, &leg_body, PutCond::if_absent())
    .await
    .expect("put leg blob");
  let entry = BlobEntry {
    blob_id,
    blob_coord: coord,
    ref_cnt: 1,
    crc32c: crc32c(&leg_body),
    size_byte: leg_body.len() as u64,
  };
  let bref = BlobRef {
    blob_id,
    pack_id: 0,
    offset: 0,
    len: leg_body.len() as u64,
    packed: false,
    pool_id: 0,
  };
  let ex = ObjectExtraMeta {
    crc32c: entry.crc32c,
    blob_coord: Some(coord),
    content_type: String::from("application/octet-stream"),
    ..ObjectExtraMeta::default()
  };
  let cur = ObjectCurrentRecord {
    version_seq: seq,
    size_byte: leg_body.len() as u64,
    etag: leg_etag,
    placement: Placement::Pack,
    updated_ms: hlc_ms,
    blob_ref: Some(bref.clone()),
    hlc_physical_ms: hlc_ms,
    flags: ObjectCurrentRecord::OBJECT_FLAG_IS_CURRENT,
    ..ObjectCurrentRecord::default()
  };
  let ver = ObjectVersionRecord {
    size_byte: leg_body.len() as u64,
    etag: leg_etag,
    is_current: true,
    placement: Placement::Pack,
    blob_ref: Some(bref),
    hlc_physical_ms: hlc_ms,
    flags: ObjectVersionRecord::OBJECT_FLAG_IS_CURRENT,
    ..ObjectVersionRecord::default()
  };
  let vl = VersionListEntry {
    flags: VersionListEntry::pack_flags(false, true),
    size_byte: leg_body.len() as u64,
    etag: leg_etag,
    multipart_parts: 0,
  };
  let mut vm = ObjectVersionMeta {
    hlc_ms,
    hlc_logical: 0,
    seq,
    flags: ObjectVersionMeta::pack_flags(false, true),
    extra: None,
  };
  vm.set_stripped_extra(ex.clone());

  put_kv_row(&kv, blob_entry_key(blob_id), icode::encode(&entry)).await;
  put_kv_row(
    &kv,
    object_current_key(bid, "legacy.bin"),
    icode::encode(&cur),
  )
  .await;
  put_kv_row(&kv, extra_meta_key(bid, "legacy.bin"), icode::encode(&ex)).await;
  put_kv_row(
    &kv,
    object_version_key(bid, "legacy.bin", hlc_ms, 0, seq),
    icode::encode(&ver),
  )
  .await;
  put_kv_row(
    &kv,
    version_list_key(bid, "legacy.bin", hlc_ms, 0, seq),
    icode::encode(&vl),
  )
  .await;
  put_kv_row(
    &kv,
    version_meta_key(bid, "legacy.bin", "null"),
    icode::encode(&vm),
  )
  .await;

  // Legacy inline object without 0x30 row must remain readable via validate_current_extra_pair.
  let leg_in_body = b"legacy-inline-no-extra".to_vec();
  let leg_in_etag = compute_etag_bytes(&leg_in_body);
  let leg_in_cur = ObjectCurrentRecord {
    version_seq: 43,
    size_byte: leg_in_body.len() as u64,
    etag: leg_in_etag,
    placement: Placement::Inline,
    updated_ms: hlc_ms + 1,
    inline_data: leg_in_body.clone(),
    hlc_physical_ms: hlc_ms + 1,
    flags: ObjectCurrentRecord::OBJECT_FLAG_IS_CURRENT,
    ..ObjectCurrentRecord::default()
  };
  let leg_in_vl = VersionListEntry {
    flags: VersionListEntry::pack_flags(false, true),
    size_byte: leg_in_body.len() as u64,
    etag: leg_in_etag,
    multipart_parts: 0,
  };
  put_kv_row(
    &kv,
    object_current_key(bid, "leg-in.txt"),
    icode::encode(&leg_in_cur),
  )
  .await;
  put_kv_row(
    &kv,
    version_list_key(bid, "leg-in.txt", hlc_ms + 1, 0, 43),
    icode::encode(&leg_in_vl),
  )
  .await;

  let got_leg = send_signed((addr, &host), "GET", "/leg-bkt/legacy.bin", creds, &[], b"").await;
  assert_eq!(got_leg.status, 200);
  assert_eq!(got_leg.body, leg_body);
  let got_in = send_signed((addr, &host), "GET", "/leg-bkt/leg-in.txt", creds, &[], b"").await;
  assert_eq!(got_in.status, 200);
  assert_eq!(got_in.body, leg_in_body);

  // CopyObject from legacy source works via fallback.
  let cp = send_signed(
    (addr, &host),
    "PUT",
    "/leg-bkt/copied.bin",
    creds,
    &[("x-amz-copy-source", "/leg-bkt/legacy.bin")],
    b"",
  )
  .await;
  assert_eq!(cp.status, 200);
  assert_eq!(
    send_signed((addr, &host), "GET", "/leg-bkt/copied.bin", creds, &[], b"")
      .await
      .body,
    leg_body
  );

  // Overwriting legacy 5-key object cleans up 0x30, 0x11, 0x35, and old 0x36.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/leg-bkt/legacy.bin",
      creds,
      &[],
      b"new-inline"
    )
    .await
    .status,
    200
  );
  assert!(
    kv.get(&extra_meta_key(bid, "legacy.bin"), None, None)
      .await
      .expect("get ex")
      .is_none()
  );
  assert!(
    kv.get(&version_meta_key(bid, "legacy.bin", "null"), None, None)
      .await
      .expect("get vm")
      .is_none()
  );
  assert!(
    kv.get(
      &object_version_key(bid, "legacy.bin", hlc_ms, 0, seq),
      None,
      None
    )
    .await
    .expect("get vk")
    .is_none()
  );
  assert!(
    kv.get(
      &version_list_key(bid, "legacy.bin", hlc_ms, 0, seq),
      None,
      None
    )
    .await
    .expect("get old vl")
    .is_none()
  );
  assert_eq!(
    send_signed((addr, &host), "GET", "/leg-bkt/legacy.bin", creds, &[], b"")
      .await
      .body,
    b"new-inline"
  );

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn unversioned_blind_spots_and_retired_inline_lock_verification() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, session, ak, sk) = setup_tenant_owner(&plane, "w3-bs", "w3bs", b"w3-bs-secret").await;
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/bs-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let bid = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "bs-bkt")
    .await
    .expect("res")
    .expect("bs")
    .resource_id;

  // 1. Tagging on 2-key unversioned object updates inline http_meta_raw without NoSuchKey.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/bs-bkt/a-tag.txt",
      creds,
      &[],
      b"tag-body"
    )
    .await
    .status,
    200
  );
  let tag_xml = b"<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/bs-bkt/a-tag.txt?tagging",
      creds,
      &[],
      tag_xml
    )
    .await
    .status,
    200
  );
  let got_tag = send_signed(
    (addr, &host),
    "GET",
    "/bs-bkt/a-tag.txt?tagging",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(got_tag.status, 200);
  assert!(got_tag.body_str().contains("<Value>v</Value>"));
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_EXTRA_META, bid).await, 0);
  assert_eq!(scan_bucket_sub_cnt(&kv, OBJ_VERSION_META, bid).await, 0);

  // 2. ?versionId=null read and ListObjectVersions ?version-id-marker=null fallback to cur_key.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/bs-bkt/b-next.txt",
      creds,
      &[],
      b"next-body"
    )
    .await
    .status,
    200
  );
  let get_null = send_signed(
    (addr, &host),
    "GET",
    "/bs-bkt/a-tag.txt?versionId=null",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(get_null.status, 200);
  assert_eq!(get_null.body, b"tag-body");

  let paged = send_signed(
    (addr, &host),
    "GET",
    "/bs-bkt?versions&key-marker=a-tag.txt&version-id-marker=null",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(paged.status, 200);
  assert!(paged.body_str().contains("<Key>b-next.txt</Key>"));
  assert!(!paged.body_str().contains("<Key>a-tag.txt</Key>"));

  // 3. DELETE ?versionId=null on unversioned 2-key object deletes 0x10, 0x36, and releases pack catalog.
  let pack_body = vec![0x66_u8; 32 * 1024];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/bs-bkt/del-null.bin",
      creds,
      &[],
      &pack_body
    )
    .await
    .status,
    200
  );
  let del_null = send_signed(
    (addr, &host),
    "DELETE",
    "/bs-bkt/del-null.bin?versionId=null",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(del_null.status, 204);
  assert!(
    kv.get(&object_current_key(bid, "del-null.bin"), None, None)
      .await
      .expect("get cur")
      .is_none()
  );
  let (vs, ve) = version_list_object_range(bid, "del-null.bin");
  assert!(
    kv.scan(&KeyRange::forward(vs, ve, 8), None, None)
      .await
      .expect("scan vl")
      .is_empty()
  );
  assert!(
    kv.scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_PACK_CATALOG],
        vec![OBJ_PREFIX, OBJ_PACK_CATALOG + 1],
        8,
      ),
      None,
      None,
    )
    .await
    .expect("scan pack catalog")
    .is_empty()
  );
  let bad_marker = send_signed(
    (addr, &host),
    "GET",
    "/bs-bkt?versions&key-marker=del-null.bin&version-id-marker=null",
    creds,
    &[],
    b"",
  )
  .await;
  assert_s3_err(&bad_marker, 400, "InvalidArgument", "deleted null marker");

  // 4. Transition Unversioned -> Enabled preserves pre-versioning object as ?versionId=null.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/tr-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/tr-bkt/k.txt",
      creds,
      &[],
      b"pre-ver-null"
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/tr-bkt?versioning",
      creds,
      &[],
      b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/tr-bkt/k.txt",
      creds,
      &[],
      b"enabled-v2"
    )
    .await
    .status,
    200
  );
  let read_old = send_signed(
    (addr, &host),
    "GET",
    "/tr-bkt/k.txt?versionId=null",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(read_old.status, 200);
  assert_eq!(read_old.body, b"pre-ver-null");

  // 5. verify_retired_bucket_unlocked must catch Object Lock stored solely inside 0x10 http_meta_raw.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/lock-inline", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lock-inline/held.txt",
      creds,
      &[],
      b"locked"
    )
    .await
    .status,
    200
  );
  let lres = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "lock-inline")
    .await
    .expect("res")
    .expect("lock-inline");
  let lkey = object_current_key(lres.resource_id, "held.txt");
  let mut lcur: ObjectCurrentRecord =
    icode::decode(&kv.get(&lkey, None, None).await.expect("get").expect("cur"))
      .expect("decode cur");
  let mut lex: ObjectExtraMeta = icode::decode(&lcur.http_meta_raw).expect("decode ex");
  lex.set_lock(ObjectLockMeta {
    retention_mode: RETENTION_COMPLIANCE,
    retain_until_ms: u64::MAX / 2,
    legal_hold: true,
  });
  lcur.http_meta_raw = icode::encode(&lex);
  put_kv_row(&kv, lkey, icode::encode(&lcur)).await;
  assert_eq!(
    scan_bucket_sub_cnt(&kv, OBJ_EXTRA_META, lres.resource_id).await,
    0
  );
  assert_eq!(
    scan_bucket_sub_cnt(&kv, OBJ_VERSION_META, lres.resource_id).await,
    0
  );

  let blobs_before = obj
    .list_page(&ListPageReq::prefix("", 16))
    .await
    .expect("list")
    .item_li
    .len();
  plane
    .retire_resource(
      &EngineHub::new(S3BucketAdapter),
      &session,
      lres.resource_id,
      true,
    )
    .await
    .expect("retire");
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  let err = store
    .sweep_pending_cleanups(Some(lres.resource_id))
    .await
    .expect_err("inline lock must fail closed");
  assert_eq!(err.code(), S3ErrCode::AccessDenied);
  let (cs, ce) = bucket_object_range(lres.resource_id);
  assert_eq!(
    kv.scan(&KeyRange::forward(cs, ce, 8), None, None)
      .await
      .expect("scan cur")
      .len(),
    1
  );
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 16))
      .await
      .expect("list")
      .item_li
      .len(),
    blobs_before
  );

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn pack_solo_needle_seals_without_coalesce_delay() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let store = S3Store::new(kv, obj).expect("store");

  // Default 2 ms coalesce_wait must seal a solo 32 KiB needle on first poll with zero timer sleep.
  let fut = pin!(store.submit_packed_needle(700_001, vec![0x99_u8; 32 * 1024]));
  let mut cx = Context::from_waker(Waker::noop());
  match fut.poll(&mut cx) {
    Poll::Ready(Ok(PackSubmitResult::Packed { pack_id, len, .. })) => {
      assert_ne!(pack_id, 0);
      assert_eq!(len, 32 * 1024);
    }
    other => panic!("solo needle under default 2ms cfg must seal immediately, got {other:?}"),
  }
  assert_ne!(StoredVersionId::Unversioned, StoredVersionId::Null);
}
