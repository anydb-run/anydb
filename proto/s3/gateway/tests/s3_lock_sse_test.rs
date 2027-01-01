//! E2E tests for S3 lifecycle, Object Lock (retention + legal hold), bucket encryption, and SSE-C.

mod common;

use core::time::Duration;
use std::net::SocketAddr;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::{object_current_key, object_version_key};
use anydb_s3_gateway::{
  BoundS3Server, S3GatewayCfg, bind_s3_gateway,
  checksum::SseKeyProvider,
  meta::{decode_version_list_parts, version_list_object_range, version_meta_key},
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use hio::{spawn_local, time::sleep};

async fn setup_gateway() -> (
  MemKvStore,
  MemObjStore,
  TenantPlane<MemKvStore>,
  TenantId,
  SocketAddr,
  String,
  Vec<u8>,
  Shutdown,
  BoundS3Server<MemKvStore, MemObjStore>,
) {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _owner_session, ak, sk) =
    setup_tenant_owner(&plane, "ver-org", "verorg", b"test-secret-key-version-lock").await;
  let stop = Shutdown::new();
  let sse_provider = SseKeyProvider::with_local_master_key(1, [0x42_u8; 32]).expect("sse");
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    sse_key_provider: Some(sse_provider),
    ..S3GatewayCfg::default()
  };
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    cfg,
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("local_addr");
  (kv, obj, plane, tid, addr, ak, sk, stop, bound)
}

#[hio::test]
async fn lifecycle_object_lock_encryption_and_ssec_at_rest() {
  let (kv, obj, plane, tid, addr, ak, sk, stop, bound) = setup_gateway().await;
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());

  // Object-lock enabled bucket auto-enables versioning.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/sec-bkt",
      creds,
      &[("x-amz-bucket-object-lock-enabled", "true")],
      b""
    )
    .await
    .status,
    200
  );
  assert!(
    send_signed(
      (addr, &host),
      "GET",
      "/sec-bkt?object-lock",
      creds,
      &[],
      b""
    )
    .await
    .body_str()
    .contains("<ObjectLockEnabled>Enabled</ObjectLockEnabled>")
  );

  // Lifecycle validation (Days: 0 -> 400 InvalidArgument) + CRUD.
  let bad_lc = b"<LifecycleConfiguration><Rule><ID>r0</ID><Status>Enabled</Status><Expiration><Days>0</Days></Expiration></Rule></LifecycleConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/sec-bkt?lifecycle",
      creds,
      &[],
      bad_lc
    )
    .await
    .status,
    400
  );
  let ok_lc = b"<LifecycleConfiguration><Rule><ID>expire-logs</ID><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/sec-bkt?lifecycle",
      creds,
      &[],
      ok_lc
    )
    .await
    .status,
    200
  );
  assert!(
    send_signed((addr, &host), "GET", "/sec-bkt?lifecycle", creds, &[], b"")
      .await
      .body_str()
      .contains("<Days>30</Days>")
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      "/sec-bkt?lifecycle",
      creds,
      &[],
      b""
    )
    .await
    .status,
    204
  );

  // Retention GOVERNANCE + Legal Hold delete protection + bypass + DeleteObjects partial error.
  let p_gov = send_signed(
    (addr, &host),
    "PUT",
    "/sec-bkt/locked.txt",
    creds,
    &[
      ("x-amz-object-lock-mode", "GOVERNANCE"),
      (
        "x-amz-object-lock-retain-until-date",
        "2099-01-01T00:00:00Z",
      ),
      ("x-amz-object-lock-legal-hold", "ON"),
    ],
    b"locked-data",
  )
  .await;
  assert_eq!(p_gov.status, 200);
  let vid_gov = p_gov
    .header("x-amz-version-id")
    .expect("vid_gov")
    .to_owned();

  // Put unlocked object too.
  let p_free = send_signed(
    (addr, &host),
    "PUT",
    "/sec-bkt/free.txt",
    creds,
    &[],
    b"free-data",
  )
  .await;
  let vid_free = p_free
    .header("x-amz-version-id")
    .expect("vid_free")
    .to_owned();

  // Direct version delete blocked by Legal Hold even with bypass; batch DeleteObjects returns partial Error + Deleted.
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      &format!("/sec-bkt/locked.txt?versionId={vid_gov}"),
      creds,
      &[("x-amz-bypass-governance-retention", "true")],
      b""
    )
    .await
    .status,
    403
  );
  let batch_xml = format!(
    "<Delete><Object><Key>locked.txt</Key><VersionId>{vid_gov}</VersionId></Object><Object><Key>free.txt</Key><VersionId>{vid_free}</VersionId></Object></Delete>"
  );
  let batch_resp = send_signed(
    (addr, &host),
    "POST",
    "/sec-bkt?delete",
    creds,
    &[],
    batch_xml.as_bytes(),
  )
  .await;
  assert_eq!(batch_resp.status, 200);
  assert!(
    batch_resp
      .body_str()
      .contains("<Deleted><Key>free.txt</Key>")
  );
  assert!(
    batch_resp
      .body_str()
      .contains("<Error><Key>locked.txt</Key><Code>AccessDenied</Code>")
  );

  // Turn Legal Hold OFF -> still blocked without bypass, allowed WITH bypass!
  let lh_off = b"<LegalHold><Status>OFF</Status></LegalHold>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/sec-bkt/locked.txt?legal-hold&versionId={vid_gov}"),
      creds,
      &[],
      lh_off
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      &format!("/sec-bkt/locked.txt?versionId={vid_gov}"),
      creds,
      &[],
      b""
    )
    .await
    .status,
    403
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      &format!("/sec-bkt/locked.txt?versionId={vid_gov}"),
      creds,
      &[("x-amz-bypass-governance-retention", "true")],
      b""
    )
    .await
    .status,
    204
  );

  // Default bucket encryption + SSE-C single & multipart + at-rest ciphertext verification.
  let enc_xml = b"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/sec-bkt?encryption",
      creds,
      &[],
      enc_xml
    )
    .await
    .status,
    200
  );
  let p_sse = send_signed(
    (addr, &host),
    "PUT",
    "/sec-bkt/default-sse.txt",
    creds,
    &[],
    b"sse-s3",
  )
  .await;
  assert_eq!(p_sse.header("x-amz-server-side-encryption"), Some("AES256"));

  let k1 = "KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=";
  let md1 = "SaaDheEjzuynJH8eW6AEpQ==";
  let k2 = "QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE=";
  let md2 = "UhbdzFjo2t5SVgded/ZC2g==";
  let secret_msg = b"TOP-SECRET-SSEC-PLAINTEXT-VALUE!";

  // Mismatched MD5 rejected on PUT (400); valid SSE-C PUT hides plaintext in KV/ObjStore!
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/sec-bkt/ssec.bin",
      creds,
      &[
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        ("x-amz-server-side-encryption-customer-key", k1),
        ("x-amz-server-side-encryption-customer-key-MD5", md2),
      ],
      secret_msg,
    )
    .await
    .status,
    400
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/sec-bkt/ssec.bin",
      creds,
      &[
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        ("x-amz-server-side-encryption-customer-key", k1),
        ("x-amz-server-side-encryption-customer-key-MD5", md1),
      ],
      secret_msg,
    )
    .await
    .status,
    200
  );

  // Verify raw KV row does NOT contain plaintext bytes!
  let sec_res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "sec-bkt")
    .await
    .unwrap()
    .unwrap();
  let raw_kv = kv
    .get(
      &object_current_key(sec_res.resource_id, "ssec.bin"),
      None,
      None,
    )
    .await
    .unwrap()
    .unwrap();
  assert!(!raw_kv.windows(secret_msg.len()).any(|w| w == secret_msg));

  // Missing key on GET -> 400; wrong key -> 403; right key + Range -> 206; GetObjectAttributes -> ObjectSize.
  assert_eq!(
    send_signed((addr, &host), "GET", "/sec-bkt/ssec.bin", creds, &[], b"")
      .await
      .status,
    400
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "GET",
      "/sec-bkt/ssec.bin",
      creds,
      &[
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        ("x-amz-server-side-encryption-customer-key", k2),
        ("x-amz-server-side-encryption-customer-key-MD5", md2),
      ],
      b"",
    )
    .await
    .status,
    403
  );
  let r_ssec = send_signed(
    (addr, &host),
    "GET",
    "/sec-bkt/ssec.bin",
    creds,
    &[
      ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
      ("x-amz-server-side-encryption-customer-key", k1),
      ("x-amz-server-side-encryption-customer-key-MD5", md1),
      ("Range", "bytes=4-9"),
    ],
    b"",
  )
  .await;
  assert_eq!(r_ssec.status, 206);
  assert_eq!(r_ssec.body, b"SECRET");

  let attrs = send_signed(
    (addr, &host),
    "GET",
    "/sec-bkt/ssec.bin?attributes",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(attrs.status, 200);
  assert!(
    attrs
      .body_str()
      .contains(&format!("<ObjectSize>{}</ObjectSize>", secret_msg.len()))
  );

  // Large SSE-C MultipartUpload (> 16KiB out-of-line in ObjStore) without resending key on Complete!
  let init_mp = send_signed(
    (addr, &host),
    "POST",
    "/sec-bkt/mp-ssec.bin?uploads",
    creds,
    &[
      ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
      ("x-amz-server-side-encryption-customer-key", k1),
      ("x-amz-server-side-encryption-customer-key-MD5", md1),
    ],
    b"",
  )
  .await;
  assert_eq!(init_mp.status, 200);
  let uid = xml_tag(init_mp.body_str(), "UploadId").expect("uid");
  let part1 = vec![0x7au8; 20 * 1024];
  let up1 = send_signed(
    (addr, &host),
    "PUT",
    &format!("/sec-bkt/mp-ssec.bin?partNumber=1&uploadId={uid}"),
    creds,
    &[
      ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
      ("x-amz-server-side-encryption-customer-key", k1),
      ("x-amz-server-side-encryption-customer-key-MD5", md1),
    ],
    &part1,
  )
  .await;
  assert_eq!(up1.status, 200);
  let et1 = up1.header("etag").expect("et1").to_owned();
  let comp = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{et1}</ETag></Part></CompleteMultipartUpload>"
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "POST",
      &format!("/sec-bkt/mp-ssec.bin?uploadId={uid}"),
      creds,
      &[],
      comp.as_bytes()
    )
    .await
    .status,
    200
  );

  // Confirm stored ObjStore blob is sealed (not 0x7a repeated plaintext).
  let page = obj.list_page(&ListPageReq::prefix("", 100)).await.unwrap();
  assert!(!page.item_li.is_empty());
  for item in &page.item_li {
    let data = obj.get(&item.key).await.unwrap().data;
    assert!(!data.windows(64).any(|w| w.iter().all(|&b| b == 0x7a)));
  }

  let get_mp_ssec = send_signed(
    (addr, &host),
    "GET",
    "/sec-bkt/mp-ssec.bin",
    creds,
    &[
      ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
      ("x-amz-server-side-encryption-customer-key", k1),
      ("x-amz-server-side-encryption-customer-key-MD5", md1),
    ],
    b"",
  )
  .await;
  assert_eq!(get_mp_ssec.status, 200);
  assert_eq!(get_mp_ssec.body, part1);

  stop.trigger();
  let _ = srv.await;
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn batch_delete_rolls_back_staged_deletes_on_corrupt_version() {
  let (kv, _obj, plane, tid, addr, ak, sk, stop, bound) = setup_gateway().await;
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let put = send_signed((addr, &host), "PUT", "/atomic", creds, &[], b"").await;
  assert_eq!(put.status, 200);
  let sus = b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed((addr, &host), "PUT", "/atomic?versioning", creds, &[], sus)
      .await
      .status,
    200
  );
  let paths = ["/atomic/a", "/atomic/b"];
  let bodies = [vec![1; 65536], vec![2; 65536]];
  for (path, body) in paths.iter().zip(&bodies) {
    let put = send_signed((addr, &host), "PUT", path, creds, &[], body).await;
    assert_eq!(put.status, 200);
  }
  let bucket = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "atomic")
    .await
    .expect("lookup")
    .expect("bucket");
  // The second delete reaches this row after staging its own current-row deletion.
  let key = version_meta_key(bucket.resource_id, "b", "null");
  let fence = kv.shard_fence(&key).expect("fence");
  let mut txn = kv.begin(None).await.expect("begin");
  assert!(txn.get(&key, None).await.expect("version").is_some());
  txn.put(key, b"invalid".to_vec()).expect("inject");
  txn.commit(&[fence], None).await.expect("commit");

  let xml = b"<Delete><Object><Key>a</Key></Object><Object><Key>b</Key></Object></Delete>";
  let batch = send_signed((addr, &host), "POST", "/atomic?delete", creds, &[], xml).await;
  for (path, body) in paths.iter().zip(bodies).rev() {
    let read = send_signed((addr, &host), "GET", path, creds, &[], b"").await;
    assert_eq!(
      read.status,
      200,
      "{path}, batch response {}",
      batch.body_str()
    );
    assert_eq!(read.body, body);
  }
  assert_eq!(batch.status, 500);
  assert!(batch.body_str().contains("<Code>InternalError</Code>"));
  let usage = send_signed((addr, &host), "GET", "/atomic?usage", creds, &[], b"").await;
  assert_eq!(
    xml_tag(usage.body_str(), "ObjectCount").as_deref(),
    Some("2")
  );
  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn batch_delete_rolls_back_when_promotion_scan_fails() {
  let (kv, _obj, plane, tid, addr, ak, sk, stop, bound) = setup_gateway().await;
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  assert_eq!(
    send_signed((addr, &host), "PUT", "/promote-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let versioning = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/promote-bkt?versioning",
      creds,
      &[],
      versioning,
    )
    .await
    .status,
    200
  );
  let bucket = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "promote-bkt")
    .await
    .expect("lookup")
    .expect("bucket");
  let other = send_signed(
    (addr, &host),
    "PUT",
    "/promote-bkt/other",
    creds,
    &[],
    b"other",
  )
  .await;
  assert_eq!(other.status, 200);
  let put_a = send_signed(
    (addr, &host),
    "PUT",
    "/promote-bkt/promote",
    creds,
    &[],
    b"older-body",
  )
  .await;
  assert_eq!(put_a.status, 200);
  let a_vid = put_a
    .header("x-amz-version-id")
    .expect("older version id")
    .to_owned();
  let put_b = send_signed(
    (addr, &host),
    "PUT",
    "/promote-bkt/promote",
    creds,
    &[],
    b"newer-body",
  )
  .await;
  assert_eq!(put_b.status, 200);
  let b_vid = put_b
    .header("x-amz-version-id")
    .expect("newer version id")
    .to_owned();
  assert_ne!(a_vid, b_vid);
  let usage_before = send_signed((addr, &host), "GET", "/promote-bkt?usage", creds, &[], b"").await;
  assert_eq!(usage_before.status, 200);

  let (vs, ve) = version_list_object_range(bucket.resource_id, "promote");
  let pairs = kv
    .scan(&KeyRange::forward(vs, ve, 16), None, None)
    .await
    .expect("version list");
  assert_eq!(pairs.len(), 2, "expected two version rows");
  let (_, _, hlc_ms, hlc_logical, seq) =
    decode_version_list_parts(&pairs[1].key).expect("decode older version key");
  let old_vk = object_version_key(bucket.resource_id, "promote", hlc_ms, hlc_logical, seq);
  let fence = kv.shard_fence(&old_vk).expect("fence");
  let mut txn = kv.begin(None).await.expect("begin");
  txn
    .put(old_vk.clone(), b"invalid".to_vec())
    .expect("inject");
  txn.commit(&[fence], None).await.expect("commit");

  let xml = format!(
    "<Delete><Object><Key>other</Key></Object><Object><Key>promote</Key><VersionId>{b_vid}</VersionId></Object></Delete>"
  );
  let batch = send_signed(
    (addr, &host),
    "POST",
    "/promote-bkt?delete",
    creds,
    &[],
    xml.as_bytes(),
  )
  .await;
  assert_eq!(batch.status, 500, "batch delete: {}", batch.body_str());
  assert!(batch.body_str().contains("<Code>InternalError</Code>"));

  let other = send_signed((addr, &host), "GET", "/promote-bkt/other", creds, &[], b"").await;
  assert_eq!(other.status, 200, "staged sibling delete must roll back");
  assert_eq!(other.body.as_slice(), b"other".as_slice());
  let current = send_signed(
    (addr, &host),
    "GET",
    "/promote-bkt/promote",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(current.status, 200);
  assert_eq!(current.body.as_slice(), b"newer-body".as_slice());
  let get_b = send_signed(
    (addr, &host),
    "GET",
    &format!("/promote-bkt/promote?versionId={b_vid}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(get_b.status, 200);
  assert_eq!(get_b.body.as_slice(), b"newer-body".as_slice());
  let versions = send_signed(
    (addr, &host),
    "GET",
    "/promote-bkt?versions&prefix=promote",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(versions.status, 200);
  assert!(versions.body_str().contains(&a_vid));
  assert!(versions.body_str().contains(&b_vid));
  let usage_after = send_signed((addr, &host), "GET", "/promote-bkt?usage", creds, &[], b"").await;
  assert_eq!(
    xml_tag(usage_after.body_str(), "ObjectCount"),
    xml_tag(usage_before.body_str(), "ObjectCount")
  );
  stop.trigger();
  let _ = srv.await;
  sleep(Duration::from_millis(10)).await;
}
