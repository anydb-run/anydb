//! Regression tests for W3-B optimization, quota, format strictness, and legacy removal:
//! - `GV6_45`: Zero-copy `PartManifest` `CompleteMultipartUpload` + GF(2) `crc32c_combine` + range/copy/delete
//! - `GV6_62`: Cryptographic binary domain-separated `ScopedBlobCoord::part_hash`
//! - `GV6_73`: `UploadPartCopy` reading `Placement::Pack` plain & SSE objects (full and ranged)
//! - `GV6_98`: Multipart part upload logical byte quota reservation & overwrite baseline
//! - `GV7_58`: Strict binary decoding without `#[icode(default)]` & fail-closed `sweep_write_intents`
//! - `GV8_04`: Strict `parse_quota_xml` validation
//! - `GV8_05`: Complete removal of `0x30` extra-meta rows & fail-closed missing inline extra flag

mod common;
#[path = "common/gw_plane.rs"]
mod gw_plane;
#[path = "os2_02_pack_e2e/pack_store.rs"]
mod pack_store;
#[path = "w3b_s3_opt_safety_and_manifest/versioned_manifest.rs"]
mod versioned_manifest;

use core::error::Error;
use std::net::SocketAddr;

use anydb_base::crypto::sha256;
use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  ObjectCurrentRecord, ObjectVersionRecord,
  key::{OBJ_PREFIX, object_current_key},
};
use anydb_s3_gateway::{
  S3ErrCode, S3GatewayCfg, S3Store, bind_s3_gateway,
  checksum::SseKeyProvider,
  meta::{
    BLOB_KIND_OBJECT, BlobEntry, ChecksumDigest, DEFAULT_BUCKET_NS, ManifestPartEntry,
    MultipartPartRecord, MultipartUploadRecord, ObjectExtraMeta, ObjectVersionMeta, PartManifest,
    ScopedBlobCoord, VersionListEntry, WriteIntentRecord, WriteIntentState, WriteIntentTarget,
    mp_part_key, parse_upload_id, push_unique_fence, write_intent_key,
  },
  usage_quota::S3BucketQuotaCfg,
  xml_config::{parse_cors_xml, parse_encryption_xml, parse_lifecycle_xml, parse_quota_xml},
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_obj::{ObjStore, PutCond};
use anydb_spi_type::EngineId;
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use crc32c_simd::crc32c;
use gw_plane::init_plane;
use hio::spawn_local;
use icode::{Decode, Encode};
use pack_store::PackMemObjStore;
use sha2::{Digest, Sha256};

const SSEC_HDRS: [(&str, &str); 3] = [
  ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
  (
    "x-amz-server-side-encryption-customer-key",
    "KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=",
  ),
  (
    "x-amz-server-side-encryption-customer-key-MD5",
    "SaaDheEjzuynJH8eW6AEpQ==",
  ),
];

fn make_bytes(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| seed.wrapping_add((i % 251) as u8).wrapping_mul(17))
    .collect()
}

fn expected_part_hash(upload_id: u64, part_num: u32) -> [u8; 16] {
  let mut h = Sha256::new();
  h.update([1_u8]);
  h.update(upload_id.to_be_bytes());
  h.update(part_num.to_be_bytes());
  let d = h.finalize();
  d[..16].try_into().expect("16B prefix")
}

async fn start_sse_pack_gateway(
  kv: MemKvStore,
  obj: PackMemObjStore,
) -> Result<(SocketAddr, String, Shutdown, hio::JoinHandle<()>), Box<dyn Error>> {
  let sse = SseKeyProvider::with_local_master_key(1, [0x71_u8; 32])?;
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    sse_key_provider: Some(sse),
    ..Default::default()
  };
  let stop = Shutdown::new();
  let bound = bind_s3_gateway("127.0.0.1:0".parse()?, kv, obj, cfg, stop.clone())?;
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let srv = spawn_local(async move {
    bound.serve().await.expect("serve");
  });
  Ok((addr, host, stop, srv))
}

fn assert_truncation_rejected<T: Encode + for<'a> Decode<'a>>(val: &T, label: &str) {
  let raw = icode::encode(val);
  assert!(
    raw.len() > 2,
    "{label}: encoded value too short ({}B)",
    raw.len()
  );
  assert!(
    icode::decode::<T>(&raw[..raw.len() - 1]).is_err(),
    "{label}: truncated payload must fail decoding without #[icode(default)]"
  );
  assert!(
    icode::decode::<T>(&raw[..raw.len() / 2]).is_err(),
    "{label}: half-truncated payload must fail decoding"
  );
}

#[test]
fn gv8_04_and_gv7_58_strict_xml_and_binary_decoding() {
  // GV8_04: strict parse_quota_xml checks.
  assert_eq!(
    parse_quota_xml(
      b"<QuotaConfiguration><MaxLogicalBytes>0</MaxLogicalBytes><MaxObjectCount>0</MaxObjectCount></QuotaConfiguration>"
    )
    .expect("explicit zero allowed"),
    (0, 0)
  );
  for bad_xml in [
    b"<QuotaConfiguration><MaxLogicalBytes>10</MaxLogicalBytes></QuotaConfiguration>".as_slice(),
    b"<QuotaConfiguration><MaxObjectCount>10</MaxObjectCount></QuotaConfiguration>".as_slice(),
    b"<QuotaConfiguration><MaxLogicalBytes></MaxLogicalBytes><MaxObjectCount>1</MaxObjectCount></QuotaConfiguration>".as_slice(),
    b"<QuotaConfiguration><MaxLogicalBytes>1</MaxLogicalBytes><MaxLogicalBytes>2</MaxLogicalBytes><MaxObjectCount>1</MaxObjectCount></QuotaConfiguration>".as_slice(),
    b"<QuotaConfiguration><MaxLogicalBytes>1</MaxLogicalBytes><MaxObjectCount>1</MaxObjectCount><Extra>1</Extra></QuotaConfiguration>".as_slice(),
    b"<QuotaConfiguration><MaxLogicalBytes>abc</MaxLogicalBytes><MaxObjectCount>1</MaxObjectCount></QuotaConfiguration>".as_slice(),
  ] {
    assert!(
      parse_quota_xml(bad_xml).is_err(),
      "expected MalformedXml for {}",
      String::from_utf8_lossy(bad_xml)
    );
  }

  // GV7_58: verify zero `#[icode(default)]` truncation tolerance across metadata structs.
  let coord = ScopedBlobCoord::default();
  assert_truncation_rejected(&ObjectCurrentRecord::default(), "ObjectCurrentRecord");
  assert_truncation_rejected(&ObjectVersionRecord::default(), "ObjectVersionRecord");
  assert_truncation_rejected(
    &ObjectExtraMeta {
      crc32c: 1,
      blob_coord: Some(coord),
      content_type: String::from("text/plain"),
      opt: None,
      checksum: Some(ChecksumDigest::Crc32([0, 0, 0, 7])),
      sse: Default::default(),
      ext_flags: 0,
      hlc_logical: 1,
    },
    "ObjectExtraMeta",
  );
  assert_truncation_rejected(
    &PartManifest {
      upload_id: 9,
      parts: vec![ManifestPartEntry::default()],
    },
    "PartManifest",
  );
  assert_truncation_rejected(&WriteIntentRecord::default(), "WriteIntentRecord");
  assert_truncation_rejected(&MultipartUploadRecord::default(), "MultipartUploadRecord");
  assert_truncation_rejected(&MultipartPartRecord::default(), "MultipartPartRecord");
  assert_truncation_rejected(&ObjectVersionMeta::default(), "ObjectVersionMeta");
  assert_truncation_rejected(&VersionListEntry::default(), "VersionListEntry");
  assert_truncation_rejected(&BlobEntry::default(), "BlobEntry");
  assert_truncation_rejected(&S3BucketQuotaCfg::default(), "S3BucketQuotaCfg");

  let cors = parse_cors_xml(
    b"<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>",
  )
  .expect("cors");
  let lc = parse_lifecycle_xml(
    b"<LifecycleConfiguration><Rule><ID>r1</ID><Filter><Prefix>a/</Prefix></Filter><Status>Enabled</Status><Expiration><Days>3</Days></Expiration></Rule></LifecycleConfiguration>",
  )
  .expect("lc");
  let enc = parse_encryption_xml(
    b"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>",
  )
  .expect("enc");
  assert_truncation_rejected(&cors, "CorsConfig");
  assert_truncation_rejected(&lc, "LifecycleConfig");
  assert_truncation_rejected(&enc, "BucketEncryptionConfig");
}

#[hio::test]
async fn gv6_45_62_73_manifest_zero_copy_part_hash_and_pack_copy() -> Result<(), Box<dyn Error>> {
  let kv = MemKvStore::new();
  let obj = PackMemObjStore::default();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) = setup_tenant_owner(&plane, "opt-t1", "optt1", b"opt-secret").await;
  let (addr, host, stop, srv) = start_sse_pack_gateway(kv.clone(), obj.clone()).await?;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/m-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let bid = TenantPlane::new(kv.clone())?
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "m-bkt")
    .await?
    .ok_or("missing bucket")?
    .resource_id;

  // Test both plaintext and SSE-S3 PartManifest flows.
  for (key, extra_hdrs) in [
    ("manifest-plain.bin", &[][..]),
    (
      "manifest-sse.bin",
      &[("x-amz-server-side-encryption", "AES256")][..],
    ),
  ] {
    let init = send_signed(
      (addr, &host),
      "POST",
      &format!("/m-bkt/{key}?uploads"),
      creds,
      extra_hdrs,
      b"",
    )
    .await;
    assert_eq!(init.status, 200);
    let uid_str = xml_tag(init.body_str(), "UploadId").ok_or("uid")?;
    let uid_u64 = parse_upload_id(&uid_str)?;

    let parts = [
      make_bytes(1, 40 * 1024),
      make_bytes(2, 25 * 1024),
      make_bytes(3, 35 * 1024),
      make_bytes(4, 8 * 1024),
    ];
    let mut comp_xml = String::from("<CompleteMultipartUpload>");
    let mut expected_plain = Vec::new();
    for (idx, body) in parts.iter().enumerate() {
      let pn = (idx + 1) as u32;
      expected_plain.extend_from_slice(body);
      let up = send_signed(
        (addr, &host),
        "PUT",
        &format!("/m-bkt/{key}?partNumber={pn}&uploadId={uid_str}"),
        creds,
        &[],
        body,
      )
      .await;
      assert_eq!(up.status, 200);
      let etag = up.header("etag").ok_or("part etag")?.trim_matches('"');
      comp_xml.push_str(&format!(
        "<Part><PartNumber>{pn}</PartNumber><ETag>{etag}</ETag></Part>"
      ));
    }
    comp_xml.push_str("</CompleteMultipartUpload>");

    // GV6_62: verify out-of-line MultipartPartRecord uses binary SHA-256 part_hash(upload_id, part_num).
    let p1_raw = kv
      .get(&mp_part_key(bid, uid_u64, 1), None, None)
      .await?
      .ok_or("part 1 row")?;
    let p1: MultipartPartRecord = icode::decode(&p1_raw)?;
    assert_eq!(
      p1.blob_coord.ok_or("p1 coord")?.key_hash,
      expected_part_hash(uid_u64, 1)
    );
    let p2_raw = kv
      .get(&mp_part_key(bid, uid_u64, 2), None, None)
      .await?
      .ok_or("part 2 row")?;
    let p2: MultipartPartRecord = icode::decode(&p2_raw)?;
    assert_ne!(
      p1.blob_coord.ok_or("p1")?.key_hash,
      p2.blob_coord.ok_or("p2")?.key_hash
    );

    // GV6_45: CompleteMultipartUpload must perform ZERO ObjStore writes or reads.
    let puts_before = obj.puts.get();
    let gets_before = obj.full_gets.get();
    let needles_before = obj.needle_gets.get();
    let comp = send_signed(
      (addr, &host),
      "POST",
      &format!("/m-bkt/{key}?uploadId={uid_str}"),
      creds,
      &[],
      comp_xml.as_bytes(),
    )
    .await;
    assert_eq!(comp.status, 200);
    assert_eq!(obj.puts.get(), puts_before);
    assert_eq!(obj.full_gets.get(), gets_before);
    assert_eq!(obj.needle_gets.get(), needles_before);

    // Verify PartManifest metadata and combined GF(2) CRC32C.
    let cur_raw = kv
      .get(&object_current_key(bid, key), None, None)
      .await?
      .ok_or("cur")?;
    let cur: ObjectCurrentRecord = icode::decode(&cur_raw)?;
    let ex: ObjectExtraMeta = icode::decode(&cur.http_meta_raw)?;
    assert!(ex.blob_coord.is_none());
    let manifest = ex.part_manifest().ok_or("missing part_manifest")?;
    assert_eq!(manifest.parts.len(), 4);
    assert!(manifest.parts[3].blob_coord.is_none());
    if extra_hdrs.is_empty() {
      assert_eq!(ex.crc32c, crc32c(&expected_plain));
    }

    // Full GET and cross-part Range GET.
    let got = send_signed(
      (addr, &host),
      "GET",
      &format!("/m-bkt/{key}"),
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(got.status, 200);
    assert_eq!(sha256(&got.body), sha256(&expected_plain));

    let rng = send_signed(
      (addr, &host),
      "GET",
      &format!("/m-bkt/{key}"),
      creds,
      &[("Range", "bytes=39000-70000")],
      b"",
    )
    .await;
    assert_eq!(rng.status, 206);
    assert_eq!(rng.body.as_slice(), &expected_plain[39000..=70000]);

    // CopyObject (zero-copy or SSE-C re-encrypt) and UploadPartCopy range from PartManifest source.
    let cp_reenc = send_signed(
      (addr, &host),
      "PUT",
      &format!("/m-bkt/{key}-ssec"),
      creds,
      &[
        ("x-amz-copy-source", &format!("/m-bkt/{key}")),
        SSEC_HDRS[0],
        SSEC_HDRS[1],
        SSEC_HDRS[2],
      ],
      b"",
    )
    .await;
    assert_eq!(cp_reenc.status, 200);
    let got_reenc = send_signed(
      (addr, &host),
      "GET",
      &format!("/m-bkt/{key}-ssec"),
      creds,
      &SSEC_HDRS,
      b"",
    )
    .await;
    assert_eq!(got_reenc.status, 200);
    assert_eq!(sha256(&got_reenc.body), sha256(&expected_plain));

    // Zero-copy CopyObject preserving manifest refcount, then delete source and confirm copy survives.
    let cp_zc = send_signed(
      (addr, &host),
      "PUT",
      &format!("/m-bkt/{key}-zc"),
      creds,
      &[("x-amz-copy-source", &format!("/m-bkt/{key}"))],
      b"",
    )
    .await;
    assert_eq!(cp_zc.status, 200);
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/m-bkt/{key}"),
        creds,
        &[],
        b"",
      )
      .await
      .status,
      204
    );
    let got_zc = send_signed(
      (addr, &host),
      "GET",
      &format!("/m-bkt/{key}-zc"),
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(got_zc.status, 200);
    assert_eq!(sha256(&got_zc.body), sha256(&expected_plain));

    // UploadPartCopy range across PartManifest boundary into a new object.
    let upc_init = send_signed(
      (addr, &host),
      "POST",
      &format!("/m-bkt/{key}-upc?uploads"),
      creds,
      &[],
      b"",
    )
    .await;
    let upc_uid = xml_tag(upc_init.body_str(), "UploadId").ok_or("upc uid")?;
    let upc_part = send_signed(
      (addr, &host),
      "PUT",
      &format!("/m-bkt/{key}-upc?partNumber=1&uploadId={upc_uid}"),
      creds,
      &[
        ("x-amz-copy-source", &format!("/m-bkt/{key}-zc")),
        ("x-amz-copy-source-range", "bytes=38000-66000"),
      ],
      b"",
    )
    .await;
    assert_eq!(upc_part.status, 200);
    let upc_etag_raw = xml_tag(upc_part.body_str(), "ETag").ok_or("upc etag")?;
    let upc_etag = upc_etag_raw.trim_matches('"');
    let upc_comp = send_signed(
      (addr, &host),
      "POST",
      &format!("/m-bkt/{key}-upc?uploadId={upc_uid}"),
      creds,
      &[],
      format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{upc_etag}</ETag></Part></CompleteMultipartUpload>"
      )
      .as_bytes(),
    )
    .await;
    assert_eq!(upc_comp.status, 200);
    let got_upc = send_signed(
      (addr, &host),
      "GET",
      &format!("/m-bkt/{key}-upc"),
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(got_upc.body.as_slice(), &expected_plain[38000..=66000]);
  }

  // GV6_73: UploadPartCopy from Placement::Pack (both plain and SSE-S3, full and ranged).
  for (pk_key, put_hdrs) in [
    ("pack-plain.bin", &[][..]),
    (
      "pack-sse.bin",
      &[("x-amz-server-side-encryption", "AES256")][..],
    ),
  ] {
    let pk_body = make_bytes(9, 32 * 1024);
    assert_eq!(
      send_signed(
        (addr, &host),
        "PUT",
        &format!("/m-bkt/{pk_key}"),
        creds,
        put_hdrs,
        &pk_body,
      )
      .await
      .status,
      200
    );
    let pk_cur: ObjectCurrentRecord = icode::decode(
      &kv
        .get(&object_current_key(bid, pk_key), None, None)
        .await?
        .ok_or("pk cur")?,
    )?;
    assert!(pk_cur.blob_ref.ok_or("pk bref")?.packed);

    let init = send_signed(
      (addr, &host),
      "POST",
      &format!("/m-bkt/{pk_key}-mp?uploads"),
      creds,
      &[],
      b"",
    )
    .await;
    let uid = xml_tag(init.body_str(), "UploadId").ok_or("pk uid")?;
    let p1 = send_signed(
      (addr, &host),
      "PUT",
      &format!("/m-bkt/{pk_key}-mp?partNumber=1&uploadId={uid}"),
      creds,
      &[
        ("x-amz-copy-source", &format!("/m-bkt/{pk_key}")),
        ("x-amz-copy-source-range", "bytes=4096-24575"),
      ],
      b"",
    )
    .await;
    assert_eq!(p1.status, 200);
    let e1_raw = xml_tag(p1.body_str(), "ETag").ok_or("p1 etag")?;
    let e1 = e1_raw.trim_matches('"');
    let cp = send_signed(
      (addr, &host),
      "POST",
      &format!("/m-bkt/{pk_key}-mp?uploadId={uid}"),
      creds,
      &[],
      format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{e1}</ETag></Part></CompleteMultipartUpload>"
      )
      .as_bytes(),
    )
    .await;
    assert_eq!(cp.status, 200);
    let got = send_signed(
      (addr, &host),
      "GET",
      &format!("/m-bkt/{pk_key}-mp"),
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(got.body.as_slice(), &pk_body[4096..=24575]);
  }

  // GV8_05: zero 0x30 extra-meta rows exist; stripping OBJECT_FLAG_INLINE_EXTRA fails closed.
  let rows_30 = kv
    .scan(
      &KeyRange::forward(vec![OBJ_PREFIX, 0x30], vec![OBJ_PREFIX, 0x31], 16),
      None,
      None,
    )
    .await?;
  assert!(rows_30.is_empty(), "0x30 extra_meta rows must never exist");
  let c_key = object_current_key(bid, "pack-plain.bin");
  let mut c_rec: ObjectCurrentRecord =
    icode::decode(&kv.get(&c_key, None, None).await?.ok_or("c")?)?;
  c_rec.flags &= !ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA;
  let mut fences = Vec::new();
  push_unique_fence(&kv, &mut fences, &c_key)?;
  let mut txn = kv.begin(None).await?;
  txn.put(c_key, icode::encode(&c_rec))?;
  txn.commit(&fences, None).await?;
  assert_eq!(
    send_signed(
      (addr, &host),
      "GET",
      "/m-bkt/pack-plain.bin",
      creds,
      &[],
      b""
    )
    .await
    .status,
    500
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "HEAD",
      "/m-bkt/pack-plain.bin",
      creds,
      &[],
      b""
    )
    .await
    .status,
    500
  );

  stop.trigger();
  srv.await.expect("join srv");
  Ok(())
}

#[hio::test]
async fn gv6_98_and_gv7_58_multipart_quota_and_fail_closed_intent_sweep()
-> Result<(), Box<dyn Error>> {
  let kv = MemKvStore::new();
  let obj = PackMemObjStore::default();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) = setup_tenant_owner(&plane, "qmp", "qmp", b"qmp-sec").await;
  let (addr, host, stop, srv) = start_sse_pack_gateway(kv.clone(), obj.clone()).await?;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/q-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let quota_xml = b"<QuotaConfiguration><MaxLogicalBytes>40000</MaxLogicalBytes><MaxObjectCount>2</MaxObjectCount></QuotaConfiguration>";
  assert_eq!(
    send_signed((addr, &host), "PUT", "/q-bkt?quota", creds, &[], quota_xml)
      .await
      .status,
    200
  );

  // Seed unversioned object q.bin = 25,000 bytes (1 object committed).
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/q-bkt/q.bin",
      creds,
      &[],
      &make_bytes(1, 25_000),
    )
    .await
    .status,
    200
  );
  let init = send_signed(
    (addr, &host),
    "POST",
    "/q-bkt/q.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  let uid = xml_tag(init.body_str(), "UploadId").ok_or("uid")?;

  // Part 1 (20,000B <= 25,000B overwrite baseline) succeeds without incrementing ObjectCount.
  let p1 = send_signed(
    (addr, &host),
    "PUT",
    &format!("/q-bkt/q.bin?partNumber=1&uploadId={uid}"),
    creds,
    &[],
    &make_bytes(2, 20_000),
  )
  .await;
  assert_eq!(p1.status, 200);
  // Part 2 (25,000B -> cumulative 45,000B > 40,000B cap) must be blocked by GV6_98 quota.
  let p2_over = send_signed(
    (addr, &host),
    "PUT",
    &format!("/q-bkt/q.bin?partNumber=2&uploadId={uid}"),
    creds,
    &[],
    &make_bytes(3, 25_000),
  )
  .await;
  assert_eq!(
    p2_over.status,
    507,
    "over-quota part: {}",
    p2_over.body_str()
  );
  // Part 2 (10,000B -> cumulative 30,000B <= 40,000B cap) succeeds.
  let p2_ok = send_signed(
    (addr, &host),
    "PUT",
    &format!("/q-bkt/q.bin?partNumber=2&uploadId={uid}"),
    creds,
    &[],
    &make_bytes(4, 10_000),
  )
  .await;
  assert_eq!(p2_ok.status, 200);
  let usage = send_signed((addr, &host), "GET", "/q-bkt?usage", creds, &[], b"").await;
  assert_eq!(
    xml_tag(usage.body_str(), "ObjectCount").as_deref(),
    Some("1")
  );

  // GV7_58: sweep_write_intents refuses missing ref_key on active Object write intent & preserves blob.
  let store = S3Store::new(kv.clone(), obj.clone())?;
  let active_coord = ScopedBlobCoord::new(tid, 1, BLOB_KIND_OBJECT, "live.bin", 777);
  let active_key = active_coord.to_obj_key()?;
  obj
    .put(&active_key, b"do-not-delete", PutCond::if_absent())
    .await?;
  let bad_intent_key = write_intent_key(&active_coord);
  let bad_intent = WriteIntentRecord {
    coord: active_coord,
    state: WriteIntentState::Armed,
    target: WriteIntentTarget::NewBlob,
    writer_id: 1,
    ref_key: Vec::new(),
    paired_key: Vec::new(),
    created_ms: 0,
  };
  let mut fences = Vec::new();
  push_unique_fence(&kv, &mut fences, &bad_intent_key)?;
  let mut txn = kv.begin(None).await?;
  txn.put(bad_intent_key.clone(), icode::encode(&bad_intent))?;
  txn.commit(&fences, None).await?;
  let err = store
    .sweep_write_intents()
    .await
    .expect_err("corrupt pending intent with empty ref_key must fail closed");
  assert_eq!(err.code(), S3ErrCode::InternalError);
  assert!(obj.head(&active_key).await.is_ok(), "live blob preserved");

  // Explicit Revoked + RetiredBlob + empty paired_key tombstone cleanly sweeps its orphan blob.
  let revoked_intent = WriteIntentRecord {
    coord: active_coord,
    state: WriteIntentState::Revoked,
    target: WriteIntentTarget::RetiredBlob,
    writer_id: 0,
    ref_key: Vec::new(),
    paired_key: Vec::new(),
    created_ms: 0,
  };
  let mut txn2 = kv.begin(None).await?;
  txn2.put(bad_intent_key, icode::encode(&revoked_intent))?;
  txn2.commit(&fences, None).await?;
  let swept = store.sweep_write_intents().await?;
  assert_eq!(swept, 1);
  assert!(obj.head(&active_key).await.is_err());

  stop.trigger();
  srv.await.expect("join srv");
  Ok(())
}
