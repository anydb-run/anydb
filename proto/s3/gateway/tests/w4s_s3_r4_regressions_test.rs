//! Regressions for w4s-s3-r4:
//! - `GV9_04`: Bucket-level `pending_mp_bytes` ledger prevents N-upload multipart quota bypass
//! - `GV9_25`: Shared `anydb_obj_s3::key` constants & fail-closed lifecycle cursor stage invariant
//! - `GV9_29`: `S3ChecksumAlg` re-exports `anydb_alg_base::checksum::ChecksumAlg`
//! - `GV9_36`: Promotion on delete fails closed if `ObjectVersionRecord` is missing
//! - `GV9_38`: `check_target_pack_occupancy` fails closed on corrupt `PackCatalogRecord`
//! - `GV10_01`: Strict `decode_exact_with_budget` & fail-closed `BucketEncryptionConfig::alg`
//! - `GV10_21`: Closed `RetentionMode` enum rejects unknown tags `3..=255` across WORM paths

mod common;
#[path = "common/gw_plane.rs"]
mod gw_plane;
#[path = "os2_02_pack_e2e/pack_store.rs"]
mod pack_store;
#[path = "w4s_s3_r4_regressions/undetermined_kv.rs"]
mod undetermined_kv;

use core::error::Error;
use std::net::SocketAddr;

use anydb_alg_base::checksum::ChecksumAlg;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  S3ObjectEventV2,
  key::{
    CLEANUP_KIND_PACK, CLEANUP_KIND_PACK_REL, CLEANUP_KIND_PACK_TARGET, OBJ_CLEANUP_PENDING,
    OBJ_LIFECYCLE_CURSOR, OBJ_PREFIX, object_version_key, pack_catalog_key,
  },
};
use anydb_s3_gateway::{
  S3ErrCode, S3GatewayCfg, S3Store, bind_s3_gateway,
  checksum::{S3ChecksumAlg, SseKeyProvider, compute_checksum_b64, parse_checksum_alg},
  meta::{
    ObjectExtraMeta, ObjectLockMeta, RetentionMode, bucket_cfg_key, parse_version_id,
    push_unique_fence,
  },
  xml_config::{parse_encryption_xml, parse_object_lock_xml, render_retention_xml},
};
use anydb_spi_kv::{CdcSource, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::EngineId;
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use gw_plane::init_plane;
use icode::{Decode, Encode};
use pack_store::PackMemObjStore;

pub(crate) fn make_bytes(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| seed.wrapping_add((i % 251) as u8).wrapping_mul(17))
    .collect()
}

async fn write_raw_kv(kv: &MemKvStore, key: Vec<u8>, val: Vec<u8>) -> Result<(), Box<dyn Error>> {
  let mut fences = Vec::new();
  push_unique_fence(kv, &mut fences, &key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  };
  kv.write_batch(&fences, &[item], None).await?;
  Ok(())
}

pub(crate) async fn start_gateway<K: KvStore + CdcSource + Clone + 'static>(
  kv: K,
  obj: PackMemObjStore,
) -> Result<(SocketAddr, String, Shutdown, hio::JoinHandle<()>), Box<dyn Error>> {
  let sse = SseKeyProvider::with_local_master_key(1, [0x44_u8; 32])?;
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    sse_key_provider: Some(sse),
    ..Default::default()
  };
  let stop = Shutdown::new();
  let bound = bind_s3_gateway("127.0.0.1:0".parse()?, kv, obj, cfg, stop.clone())?;
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let task = hio::spawn_local(async move {
    let _ = bound.serve().await;
  });
  Ok((addr, host, stop, task))
}

#[derive(Encode, Decode)]
struct RawBucketEncMirror {
  sse_algorithm: u8,
  kms_key_id: String,
  bucket_key_enabled: bool,
}

#[derive(Encode, Decode)]
struct RawObjectLockCfgMirror {
  enabled: bool,
  default_mode: u8,
  default_days: Option<u32>,
  default_years: Option<u32>,
}

#[derive(Encode, Decode)]
struct RawCursorMirror {
  last_bucket_id: u64,
  last_version_list_key: Vec<u8>,
  last_upload_key: Vec<u8>,
  stage: u8,
}

#[derive(Encode, Decode)]
struct RawCompactTargetMirror {
  target_pack_id: u64,
  writer_id: u64,
  created_ms: u64,
  total_byte: u64,
  needle_li: Vec<(u64, u64, u32)>,
  counted_blob_li: Vec<u64>,
  generation: u64,
}

#[hio::test]
async fn gv9_04_concurrent_multipart_uploads_cannot_bypass_bucket_quota()
-> Result<(), Box<dyn Error>> {
  let kv = MemKvStore::new();
  let obj = PackMemObjStore::default();
  let plane = init_plane(kv.clone()).await;
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "gv904", "gv904", b"gv904-sec").await;
  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj.clone()).await?;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/mpq-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let quota_xml = b"<QuotaConfiguration><MaxLogicalBytes>40000</MaxLogicalBytes><MaxObjectCount>10</MaxObjectCount></QuotaConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/mpq-bkt?quota",
      creds,
      &[],
      quota_xml
    )
    .await
    .status,
    200
  );

  // Start upload 1 for k1 and upload 30,000 bytes.
  let init1 = send_signed(
    (addr, &host),
    "POST",
    "/mpq-bkt/k1.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init1.status, 200);
  let uid1 = xml_tag(init1.body_str(), "UploadId").ok_or("uid1")?;
  let p1 = send_signed(
    (addr, &host),
    "PUT",
    &format!("/mpq-bkt/k1.bin?partNumber=1&uploadId={uid1}"),
    creds,
    &[],
    &make_bytes(1, 30_000),
  )
  .await;
  assert_eq!(p1.status, 200);

  // Start upload 2 for k2; 20,000 bytes would push pending_mp_bytes to 50,000 > 40,000 -> 507.
  let init2 = send_signed(
    (addr, &host),
    "POST",
    "/mpq-bkt/k2.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init2.status, 200);
  let uid2 = xml_tag(init2.body_str(), "UploadId").ok_or("uid2")?;
  let p2_over = send_signed(
    (addr, &host),
    "PUT",
    &format!("/mpq-bkt/k2.bin?partNumber=1&uploadId={uid2}"),
    creds,
    &[],
    &make_bytes(2, 20_000),
  )
  .await;
  assert_eq!(p2_over.status, 507);

  // PutObject on k3 (15,000 bytes) must also be blocked (30,000 pending + 15,000 > 40,000).
  let put_over = send_signed(
    (addr, &host),
    "PUT",
    "/mpq-bkt/k3.bin",
    creds,
    &[],
    &make_bytes(3, 15_000),
  )
  .await;
  assert_eq!(put_over.status, 507);

  // Abort upload 1; pending_mp_bytes drops to 0 so upload 2 (20,000B) succeeds and completes.
  let abort1 = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/mpq-bkt/k1.bin?uploadId={uid1}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(abort1.status, 204);

  let p2_ok = send_signed(
    (addr, &host),
    "PUT",
    &format!("/mpq-bkt/k2.bin?partNumber=1&uploadId={uid2}"),
    creds,
    &[],
    &make_bytes(2, 20_000),
  )
  .await;
  assert_eq!(p2_ok.status, 200);
  let etag2 = p2_ok.header("etag").ok_or("etag2")?.to_owned();
  let comp2_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
  );
  let comp2 = send_signed(
    (addr, &host),
    "POST",
    &format!("/mpq-bkt/k2.bin?uploadId={uid2}"),
    creds,
    &[],
    comp2_xml.as_bytes(),
  )
  .await;
  assert_eq!(comp2.status, 200, "complete failed: {}", comp2.body_str());

  // Two concurrent uploads overwriting the same unversioned k2.bin (20,000B) cannot both fit
  // if their combined pending_mp_bytes exceeds max_logical_bytes.
  let init_a = send_signed(
    (addr, &host),
    "POST",
    "/mpq-bkt/k2.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  let uid_a = xml_tag(init_a.body_str(), "UploadId").ok_or("uid_a")?;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/mpq-bkt/k2.bin?partNumber=1&uploadId={uid_a}"),
      creds,
      &[],
      &make_bytes(4, 30_000),
    )
    .await
    .status,
    200
  );
  let init_b = send_signed(
    (addr, &host),
    "POST",
    "/mpq-bkt/k2.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  let uid_b = xml_tag(init_b.body_str(), "UploadId").ok_or("uid_b")?;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/mpq-bkt/k2.bin?partNumber=1&uploadId={uid_b}"),
      creds,
      &[],
      &make_bytes(5, 20_000),
    )
    .await
    .status,
    507
  );

  // Also check UploadPartCopy against remaining headroom (committed 20,000 + pending 30,000).
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/mpq-bkt/k2.bin?partNumber=1&uploadId={uid_b}"),
      creds,
      &[("x-amz-copy-source", "/mpq-bkt/k2.bin")],
      b"",
    )
    .await
    .status,
    507
  );

  stop.trigger();
  let _ = srv.await;
  Ok(())
}

#[hio::test]
async fn gv9_25_and_gv9_29_and_gv9_38_regressions() -> Result<(), Box<dyn Error>> {
  // GV9_25: authoritative cleanup sub-kind constants are distinct in anydb_obj_s3::key.
  assert_ne!(CLEANUP_KIND_PACK, CLEANUP_KIND_PACK_TARGET);
  assert_ne!(CLEANUP_KIND_PACK_TARGET, CLEANUP_KIND_PACK_REL);
  assert_ne!(CLEANUP_KIND_PACK, CLEANUP_KIND_PACK_REL);

  // GV9_25: corrupt lifecycle cursor with Bucket stage + non-empty version key fails closed.
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let store = S3Store::new(kv.clone(), obj)?;
  let bad_cursor = RawCursorMirror {
    last_bucket_id: 1,
    last_version_list_key: vec![1, 2, 3],
    last_upload_key: Vec::new(),
    stage: 0,
  };
  write_raw_kv(
    &kv,
    vec![OBJ_PREFIX, OBJ_LIFECYCLE_CURSOR],
    icode::encode(&bad_cursor),
  )
  .await?;
  let err = store
    .sweep_lifecycle_at(0)
    .await
    .expect_err("Bucket stage with resume key must fail closed");
  assert_eq!(err.code(), S3ErrCode::InternalError);

  // GV9_29: S3ChecksumAlg is anydb_alg_base::checksum::ChecksumAlg.
  let alg: ChecksumAlg = parse_checksum_alg("  sHa256 ")?;
  assert_eq!(alg, S3ChecksumAlg::Sha256);
  assert_eq!(alg.header_name(), "x-amz-checksum-sha256");
  assert_eq!(alg.digest_len(), 32);
  assert!(!compute_checksum_b64(alg, b"abc").is_empty());

  // GV9_38: corrupt PackCatalogRecord during target occupancy check fails closed.
  let kv_pack = MemKvStore::new();
  let obj_pack = MemObjStore::new();
  let store_pack = S3Store::new(kv_pack.clone(), obj_pack)?;
  let mut target_key = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK_TARGET];
  target_key.extend_from_slice(&11_u64.to_be_bytes());
  let target = RawCompactTargetMirror {
    target_pack_id: 99,
    writer_id: 42,
    created_ms: 1,
    total_byte: 128,
    needle_li: Vec::new(),
    counted_blob_li: Vec::new(),
    generation: 1,
  };
  write_raw_kv(&kv_pack, target_key.clone(), icode::encode(&target)).await?;
  write_raw_kv(&kv_pack, pack_catalog_key(99), vec![0xFF, 0xFF, 0xFF]).await?;
  let pack_err = store_pack
    .flush_retired_packs()
    .await
    .expect_err("corrupt PackCatalogRecord must fail closed");
  assert_eq!(pack_err.code(), S3ErrCode::InternalError);
  let target_after = kv_pack
    .get(&target_key, None, None)
    .await?
    .ok_or("target missing")?;
  let decoded_target: RawCompactTargetMirror = icode::decode(&target_after)?;
  assert_eq!(
    decoded_target.writer_id, 42,
    "corrupt catalog must prevent tombstoning"
  );
  Ok(())
}

#[hio::test]
async fn gv9_36_delete_promoting_missing_object_version_fails_closed() -> Result<(), Box<dyn Error>>
{
  let kv = MemKvStore::new();
  let obj = PackMemObjStore::default();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) = setup_tenant_owner(&plane, "gv936", "gv936", b"gv936-sec").await;
  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj).await?;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/ver-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/ver-bkt?versioning",
      creds,
      &[],
      b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
    )
    .await
    .status,
    200
  );

  let put1 = send_signed(
    (addr, &host),
    "PUT",
    "/ver-bkt/promo.bin",
    creds,
    &[],
    b"v1-data-payload",
  )
  .await;
  assert_eq!(put1.status, 200);
  let put2 = send_signed(
    (addr, &host),
    "PUT",
    "/ver-bkt/promo.bin",
    creds,
    &[],
    b"v2-data-payload",
  )
  .await;
  assert_eq!(put2.status, 200);
  let v2 = put2.header("x-amz-version-id").ok_or("v2")?.to_owned();

  let bid = TenantPlane::new(kv.clone())?
    .resource_by_name(tid, "default", EngineId::S3.get(), "ver-bkt")
    .await?
    .ok_or("bucket")?
    .resource_id;
  let v1 = put1.header("x-amz-version-id").ok_or("v1")?.to_owned();
  let Some((hlc_ms, hlc_logical, seq)) = parse_version_id(&v1) else {
    return Err("expected assigned version id".into());
  };
  let vk1 = object_version_key(bid, "promo.bin", hlc_ms, hlc_logical, seq);
  let fence = kv.shard_fence(&vk1)?;
  kv.write_batch(
    &[fence],
    &[WriteItem {
      key: vk1,
      op: WriteOp::Delete,
      cond: WriteCond::None,
    }],
    None,
  )
  .await?;

  // Deleting v2 triggers promoting v1; missing ObjectVersionRecord must return 500, not write empty record.
  let del = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/ver-bkt/promo.bin?versionId={v2}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(del.status, 500, "expected 500, got: {}", del.body_str());
  assert_eq!(
    xml_tag(del.body_str(), "Code").as_deref(),
    Some("InternalError")
  );

  stop.trigger();
  let _ = srv.await;
  Ok(())
}

#[hio::test]
async fn gv10_01_and_gv10_21_fail_closed_codec_encryption_and_retention()
-> Result<(), Box<dyn Error>> {
  // Trailing bytes rejected on S3ObjectEventV2::decode_bytes (decode_exact_with_budget).
  let ev = S3ObjectEventV2 {
    version: S3ObjectEventV2::VERSION_V2,
    bucket_id: 1,
    bucket: "b".to_owned(),
    key: "k".to_owned(),
    etag: "e".to_owned(),
    size_byte: 10,
    version_id: None,
  };
  let mut ev_trailing = ev.encode_bytes();
  ev_trailing.extend_from_slice(&[0xAA, 0xBB]);
  assert!(S3ObjectEventV2::decode_bytes(&ev_trailing).is_err());

  // Closed RetentionMode rejects 3..=255 on ObjectLockConfig / ObjectLockMeta / ObjectExtraMeta.
  let raw_bad_lock_cfg = icode::encode(&RawObjectLockCfgMirror {
    enabled: true,
    default_mode: 3,
    default_days: Some(1),
    default_years: None,
  });
  let valid_lock_cfg = parse_object_lock_xml(
    b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days></DefaultRetention></Rule></ObjectLockConfiguration>",
  )?;
  let mut trailing_lock_cfg = icode::encode(&valid_lock_cfg);
  trailing_lock_cfg.push(0x99);

  let kv = MemKvStore::new();
  let obj = PackMemObjStore::default();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) = setup_tenant_owner(&plane, "gv10", "gv10", b"gv10-sec").await;
  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj).await?;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/sec-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/sec-bkt?versioning",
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
      "/sec-bkt?object-lock",
      creds,
      &[],
      b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
    )
    .await
    .status,
    200
  );

  let bid = TenantPlane::new(kv.clone())?
    .resource_by_name(tid, "default", EngineId::S3.get(), "sec-bkt")
    .await?
    .ok_or("bucket")?
    .resource_id;

  // GV10_01: corrupt BucketEncryptionConfig sse_algorithm = 3 fails closed instead of plaintext.
  let bad_enc = RawBucketEncMirror {
    sse_algorithm: 3,
    kms_key_id: String::new(),
    bucket_key_enabled: false,
  };
  write_raw_kv(&kv, bucket_cfg_key(bid, 7), icode::encode(&bad_enc)).await?;
  assert_eq!(
    send_signed((addr, &host), "GET", "/sec-bkt?encryption", creds, &[], b"")
      .await
      .status,
    500
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/sec-bkt/obj.txt",
      creds,
      &[],
      b"must-not-write-plaintext",
    )
    .await
    .status,
    500
  );

  // Trailing bytes on CFG_ENCRYPTION also rejected by decode_exact_with_budget.
  let valid_enc = parse_encryption_xml(
    b"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>",
  )?;
  let mut trailing_enc = icode::encode(&valid_enc);
  trailing_enc.extend_from_slice(&[1, 2, 3]);
  write_raw_kv(&kv, bucket_cfg_key(bid, 7), trailing_enc).await?;
  assert_eq!(
    send_signed((addr, &host), "GET", "/sec-bkt?encryption", creds, &[], b"")
      .await
      .status,
    500
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      "/sec-bkt?encryption",
      creds,
      &[],
      b""
    )
    .await
    .status,
    204
  );

  // GV10_21: corrupt ObjectLockConfig default_mode = 3 & trailing bytes rejected.
  write_raw_kv(&kv, bucket_cfg_key(bid, 8), raw_bad_lock_cfg).await?;
  assert_eq!(
    send_signed(
      (addr, &host),
      "GET",
      "/sec-bkt?object-lock",
      creds,
      &[],
      b""
    )
    .await
    .status,
    500
  );
  write_raw_kv(&kv, bucket_cfg_key(bid, 8), trailing_lock_cfg).await?;
  assert_eq!(
    send_signed(
      (addr, &host),
      "GET",
      "/sec-bkt?object-lock",
      creds,
      &[],
      b""
    )
    .await
    .status,
    500
  );

  // Also test corrupt RetentionMode = 3 inside ObjectLockMeta / ObjectExtraMeta fails decode.
  let mut extra = ObjectExtraMeta::default();
  extra.set_lock(ObjectLockMeta {
    retention_mode: RetentionMode::Compliance,
    retain_until_ms: u64::MAX / 2,
    legal_hold: false,
  });
  let raw_extra = icode::encode(&extra);
  assert!(icode::decode_exact_with_budget::<ObjectExtraMeta>(&raw_extra, 4096, 65536).is_ok());

  // Mutate the encoded RetentionMode byte (Compliance=2 -> 3) in a standalone ObjectLockMeta.
  let raw_lock_meta = icode::encode(&ObjectLockMeta {
    retention_mode: RetentionMode::Compliance,
    retain_until_ms: 123_456,
    legal_hold: false,
  });
  let mut bad_lock_meta = raw_lock_meta.clone();
  let pos = bad_lock_meta
    .iter()
    .position(|&b| b == 2)
    .ok_or("mode byte")?;
  bad_lock_meta[pos] = 3;
  assert!(icode::decode_exact_with_budget::<ObjectLockMeta>(&bad_lock_meta, 64, 1024).is_err());

  // render_retention_xml rejects RetentionMode::None instead of defaulting to GOVERNANCE.
  assert!(render_retention_xml(RetentionMode::None, 1_000).is_err());

  // GV11_40: multipart CompleteMultipartUpload ETag matching via byte_hex::hex_pair.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/etag-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let mp_init = send_signed(
    (addr, &host),
    "POST",
    "/etag-bkt/etag-check.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(mp_init.status, 200);
  let uid = xml_tag(mp_init.body_str(), "UploadId").ok_or("missing upload id")?;
  let up = send_signed(
    (addr, &host),
    "PUT",
    &format!("/etag-bkt/etag-check.bin?partNumber=1&uploadId={uid}"),
    creds,
    &[],
    b"hello-etag",
  )
  .await;
  assert_eq!(up.status, 200);
  let raw_etag = up.header("etag").ok_or("missing etag")?;
  let unquoted = raw_etag.trim_matches('"');
  let bad_upper = unquoted.to_ascii_uppercase();
  let bad_short = &unquoted[..30];
  for bad_etag in [bad_upper.as_str(), bad_short] {
    let xml = format!(
      "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{bad_etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let resp = send_signed(
      (addr, &host),
      "POST",
      &format!("/etag-bkt/etag-check.bin?uploadId={uid}"),
      creds,
      &[],
      xml.as_bytes(),
    )
    .await;
    assert_eq!(resp.status, 400);
    assert!(resp.body_str().contains("<Code>InvalidPart</Code>"));
  }
  let ok_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{unquoted}</ETag></Part></CompleteMultipartUpload>"
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "POST",
      &format!("/etag-bkt/etag-check.bin?uploadId={uid}"),
      creds,
      &[],
      ok_xml.as_bytes(),
    )
    .await
    .status,
    200
  );

  stop.trigger();
  let _ = srv.await;
  Ok(())
}
