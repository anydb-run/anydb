//! Regression tests for DF1_12:
//! - Eliminating cross-row redundant key/size/etag/updated_ms mirroring across 5 KV rows
//! - Binarized SSE-S3/SSE-C/ChecksumDigest/StoredVersionId/ScopedBlobCoord (>= 45% byte reduction)
//! - Full 128-bit ETag + `multipart_parts` on `ObjectCurrentRecord` & `ObjectVersionRecord` (no zero-low-64 fallback)
//! - `#[icode(default)]` forward-compatible decoding across all S3 metadata records

use icode::Error;
mod common;
#[path = "common/gw.rs"]
mod gw;

use anydb_base::crypto::{md5, sha256};
use anydb_mock_kv::MemKvStore;
use anydb_obj_s3::{
  ObjectCurrentRecord, ObjectVersionRecord, Placement,
  key::{object_current_key, object_version_key},
};
use anydb_s3_gateway::{
  checksum::{S3ChecksumAlg, base64_encode},
  meta::{
    BLOB_KIND_OBJECT, ChecksumDigest, DEFAULT_BUCKET_NS, ObjectExtraMeta, ObjectVersionMeta,
    ScopedBlobCoord, SseAlg, SseCAlg, StoredVersionId, VersionListEntry, compute_etag_128,
    etag_bytes_from_halves, extra_meta_key, format_etag_bytes, push_unique_fence, version_list_key,
    version_meta_key,
  },
};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::EngineId;
use common::{hex_lower, send_signed, setup_tenant_owner, xml_tag};
use gw::{assert_s3_err, init_plane, ok_or_fail, start_gateway};
use hio::Runtime;
use icode::Encode;

// The same gateway fixture measured 604 bytes for the metadata pair and
// 923 for all five values. Round 55% down to preserve the 45% reduction.
const MAX_META_PAIR_BYTES: usize = 332;
const MAX_TOTAL_BYTES: usize = 507;

#[derive(Encode)]
struct CoreCurrentPrefix {
  version_seq: u64,
  size_byte: u64,
  etag: [u8; 16],
  multipart_parts: u32,
  placement: Placement,
  updated_ms: u64,
}

#[test]
fn df1_12_sse_c_checksum_version_meta_bytes_reduced_over_45_percent() {
  let rt = ok_or_fail(Runtime::new(), "runtime df1_12 size");
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = init_plane(kv.clone()).await;
    let (tid, _sess, ak, sk) =
      setup_tenant_owner(&plane, "df1-12-sz", "df112sz", b"secret-df1-12").await;
    let (addr, host, stop, srv) = start_gateway(kv.clone(), None).await;
    let creds = (ak.as_str(), sk.as_slice());

    assert_eq!(
      send_signed((addr, &host), "PUT", "/df1-bkt", creds, &[], b"")
        .await
        .status,
      200
    );
    assert_eq!(
      send_signed(
        (addr, &host),
        "PUT",
        "/df1-bkt?versioning",
        creds,
        &[],
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
      )
      .await
      .status,
      200
    );

    let key_name = "photos/2026/holiday.jpg";
    let payload = vec![0x6b_u8; 32 * 1024];
    let ssec_key = [0x3c_u8; 32];
    let ssec_b64 = base64_encode(&ssec_key);
    let ssec_md5_raw = md5(&ssec_key);
    let ssec_md5_b64 = base64_encode(&ssec_md5_raw);
    let csum_b64 = S3ChecksumAlg::Sha256.compute_b64(&payload);

    let put_resp = send_signed(
      (addr, &host),
      "PUT",
      &format!("/df1-bkt/{key_name}"),
      creds,
      &[
        ("content-type", "image/jpeg"),
        ("x-amz-checksum-sha256", &csum_b64),
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        ("x-amz-server-side-encryption-customer-key", &ssec_b64),
        (
          "x-amz-server-side-encryption-customer-key-md5",
          &ssec_md5_b64,
        ),
      ],
      &payload,
    )
    .await;
    assert_eq!(put_resp.status, 200);
    let vid = match put_resp.header("x-amz-version-id") {
      Some(v) => v.to_owned(),
      None => {
        assert_eq!(put_resp.status, 0, "missing x-amz-version-id");
        String::new()
      }
    };
    assert!(vid.starts_with('v'));

    let (exp_hi, exp_lo) = compute_etag_128(&payload);
    let expected_etag = etag_bytes_from_halves(exp_hi, exp_lo);
    let expected_etag_str = format_etag_bytes(&expected_etag, 0);
    assert_eq!(
      put_resp.header("etag"),
      Some(format!("\"{expected_etag_str}\"").as_str())
    );

    let bucket_res = ok_or_fail(
      plane
        .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "df1-bkt")
        .await,
      "lookup df1-bkt",
    );
    let bucket_id = match bucket_res {
      Some(r) => r.resource_id,
      None => {
        assert_eq!(tid.get(), 0, "missing df1-bkt");
        0
      }
    };

    let cur_raw = match ok_or_fail(
      kv.get(&object_current_key(bucket_id, key_name), None, None)
        .await,
      "get cur",
    ) {
      Some(v) => v,
      None => {
        assert_eq!(bucket_id, 0, "missing ObjectCurrentRecord");
        Vec::new()
      }
    };
    assert!(
      ok_or_fail(
        kv.get(&extra_meta_key(bucket_id, key_name), None, None)
          .await,
        "get extra",
      )
      .is_none(),
      "extra_meta_key must not be written when inlined into ObjectCurrentRecord"
    );
    let vm_raw = match ok_or_fail(
      kv.get(&version_meta_key(bucket_id, key_name, &vid), None, None)
        .await,
      "get vm",
    ) {
      Some(v) => v,
      None => {
        assert_eq!(bucket_id, 0, "missing ObjectVersionMeta");
        Vec::new()
      }
    };

    let cur: ObjectCurrentRecord = ok_or_fail(icode::decode(&cur_raw), "decode cur");
    assert_ne!(
      cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA,
      0
    );
    let ex: ObjectExtraMeta = ok_or_fail(icode::decode(&cur.http_meta_raw), "decode extra");
    let vm: ObjectVersionMeta = ok_or_fail(icode::decode(&vm_raw), "decode vm");
    let ver_raw = match ok_or_fail(
      kv.get(
        &object_version_key(bucket_id, key_name, vm.hlc_ms, vm.hlc_logical, vm.seq),
        None,
        None,
      )
      .await,
      "get ver",
    ) {
      Some(v) => v,
      None => {
        assert_eq!(bucket_id, 0, "missing ObjectVersionRecord");
        Vec::new()
      }
    };
    let vl_raw = match ok_or_fail(
      kv.get(
        &version_list_key(bucket_id, key_name, vm.hlc_ms, vm.hlc_logical, vm.seq),
        None,
        None,
      )
      .await,
      "get vlist",
    ) {
      Some(v) => v,
      None => {
        assert_eq!(bucket_id, 0, "missing VersionListEntry");
        Vec::new()
      }
    };
    let ver: ObjectVersionRecord = ok_or_fail(icode::decode(&ver_raw), "decode ver");
    let vl: VersionListEntry = ok_or_fail(icode::decode(&vl_raw), "decode vlist");

    assert_eq!(cur_raw[0], ObjectCurrentRecord::VERSION_V2);
    assert_eq!(ver_raw[0], ObjectVersionRecord::VERSION_V2);
    assert_eq!(cur.etag, expected_etag);
    assert_eq!(ver.etag, expected_etag);
    assert_eq!(vl.etag, expected_etag);
    assert_eq!(ex.sse.sse_alg(), SseAlg::None);
    assert_eq!(ex.sse.sse_c_alg(), SseCAlg::Aes256);
    assert_eq!(ex.sse.sse_c_key_md5(), Some(ssec_md5_raw));
    assert_eq!(ex.checksum, Some(ChecksumDigest::Sha256(sha256(&payload))));
    assert_eq!(
      ex.stored_version(cur.updated_ms, cur.version_seq),
      StoredVersionId::Assigned {
        hlc_ms: vm.hlc_ms,
        hlc_logical: vm.hlc_logical,
        seq: vm.seq,
      }
    );
    let coord = ScopedBlobCoord::new(
      tid,
      bucket_id,
      BLOB_KIND_OBJECT,
      key_name,
      cur.blob_ref.as_ref().map_or(0, |b| b.blob_id),
    );
    assert_eq!(ex.blob_coord, Some(coord));
    ok_or_fail(coord.to_obj_key(), "coord to obj key");
    assert_eq!(icode::encode(&cur), cur_raw);
    assert_eq!(icode::encode(&ver), ver_raw);
    assert_eq!(icode::encode(&ex), cur.http_meta_raw);
    assert_eq!(icode::encode(&vm), vm_raw);
    assert_eq!(icode::encode(&vl), vl_raw);

    let pair_bytes = cur.http_meta_raw.len() + vm_raw.len();
    let total_bytes = cur_raw.len() + ver_raw.len() + vl_raw.len() + vm_raw.len();
    assert!(
      pair_bytes <= MAX_META_PAIR_BYTES,
      "metadata pair uses {pair_bytes} bytes, limit {MAX_META_PAIR_BYTES}"
    );
    assert!(
      total_bytes <= MAX_TOTAL_BYTES,
      "five persisted values use {total_bytes} bytes, limit {MAX_TOTAL_BYTES}"
    );

    stop.trigger();
    ok_or_fail(srv.await, "srv shutdown");
  }));
}

#[test]
fn df1_12_full_128bit_etag_without_extra_meta_and_icode_default_compat() {
  let rt = ok_or_fail(Runtime::new(), "runtime df1_12 etag");
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = init_plane(kv.clone()).await;
    let (tid, _sess, ak, sk) =
      setup_tenant_owner(&plane, "df1-12-et", "df112et", b"secret-df1-12-et").await;
    let (addr, host, stop, srv) = start_gateway(kv.clone(), None).await;
    let creds = (ak.as_str(), sk.as_slice());

    assert_eq!(
      send_signed((addr, &host), "PUT", "/etag-bkt", creds, &[], b"")
        .await
        .status,
      200
    );

    let init = send_signed(
      (addr, &host),
      "POST",
      "/etag-bkt/mp.bin?uploads",
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(init.status, 200);
    let uid = match xml_tag(init.body_str(), "UploadId") {
      Some(u) => u,
      None => {
        assert_eq!(init.status, 0, "missing UploadId");
        String::new()
      }
    };
    let p1 = send_signed(
      (addr, &host),
      "PUT",
      &format!("/etag-bkt/mp.bin?partNumber=1&uploadId={uid}"),
      creds,
      &[],
      b"part-one-data",
    )
    .await;
    assert_eq!(p1.status, 200);
    let etag1 = match p1.header("etag") {
      Some(v) => v.to_owned(),
      None => String::new(),
    };
    let comp_xml = format!(
      "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part></CompleteMultipartUpload>"
    );
    let comp = send_signed(
      (addr, &host),
      "POST",
      &format!("/etag-bkt/mp.bin?uploadId={uid}"),
      creds,
      &[],
      comp_xml.as_bytes(),
    )
    .await;
    assert_eq!(comp.status, 200);
    let expected_mp_etag = match comp.header("etag") {
      Some(v) => v.trim_matches('"').to_owned(),
      None => {
        assert_eq!(comp.status, 0, "missing complete etag");
        String::new()
      }
    };
    assert!(expected_mp_etag.ends_with("-1"));
    assert_eq!(expected_mp_etag.len(), 34);
    assert_eq!(
      expected_mp_etag,
      format!("{}-1", hex_lower(&md5(&md5(b"part-one-data"))))
    );

    // Strip inline extra metadata and ensure `extra_meta_key` is absent; ObjectCurrentRecord must retain 128-bit ETag + part count.
    let bucket_res = ok_or_fail(
      plane
        .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "etag-bkt")
        .await,
      "lookup etag-bkt",
    );
    let bucket_id = match bucket_res {
      Some(r) => r.resource_id,
      None => {
        assert_eq!(tid.get(), 0, "missing etag-bkt");
        0
      }
    };
    let ex_key = extra_meta_key(bucket_id, "mp.bin");
    assert!(ok_or_fail(kv.get(&ex_key, None, None).await, "get ex").is_none());
    let cur_key = object_current_key(bucket_id, "mp.bin");
    let mut mp_cur: ObjectCurrentRecord = ok_or_fail(
      icode::decode(&ok_or_fail(kv.get(&cur_key, None, None).await, "get cur").unwrap_or_default()),
      "decode mp cur",
    );
    mp_cur.flags &= !ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA;
    mp_cur.http_meta_raw.clear();
    let mut fences = Vec::new();
    ok_or_fail(push_unique_fence(&kv, &mut fences, &cur_key), "fence cur");
    let mut txn = ok_or_fail(kv.begin(None).await, "begin strip cur");
    ok_or_fail(txn.put(cur_key, icode::encode(&mp_cur)), "put stripped cur");
    ok_or_fail(txn.commit(&fences, None).await, "commit stripped cur");

    let head = send_signed((addr, &host), "HEAD", "/etag-bkt/mp.bin", creds, &[], b"").await;
    assert_eq!(head.status, 200);
    assert_eq!(
      head.header("etag"),
      Some(format!("\"{expected_mp_etag}\"").as_str())
    );

    let attrs = send_signed(
      (addr, &host),
      "GET",
      "/etag-bkt/mp.bin?attributes",
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(attrs.status, 200);
    assert_eq!(
      xml_tag(attrs.body_str(), "ETag").as_deref(),
      Some(expected_mp_etag.as_str())
    );

    let bad_attr = send_signed(
      (addr, &host),
      "GET",
      "/etag-bkt/missing.bin?attributes",
      creds,
      &[],
      b"",
    )
    .await;
    assert_s3_err(&bad_attr, 404, "NoSuchKey", "missing attributes");

    // Verify `#[icode(default)]` decodes prefix payload cleanly under the V2 header.
    let mut short_cur_bytes = icode::encode(&(
      ObjectCurrentRecord::VERSION_V2,
      CoreCurrentPrefix {
        version_seq: 9,
        size_byte: 42,
        etag: [0x5a_u8; 16],
        multipart_parts: 3,
        placement: Placement::Pack,
        updated_ms: 1_700_000_000_000,
      },
    ));
    assert_eq!(short_cur_bytes[0], ObjectCurrentRecord::VERSION_V2);
    let decoded_cur: ObjectCurrentRecord =
      ok_or_fail(icode::decode(&short_cur_bytes), "decode prefix cur");
    assert_eq!(decoded_cur.version_seq, 9);
    assert_eq!(decoded_cur.etag, [0x5a_u8; 16]);
    assert_eq!(decoded_cur.multipart_parts, 3);
    assert!(decoded_cur.inline_data.is_empty());
    assert!(decoded_cur.blob_ref.is_none());
    assert_eq!(decoded_cur.ext_flags, 0);
    assert_eq!(decoded_cur.hlc_physical_ms, 0);
    assert_eq!(decoded_cur.hlc_logical, 0);
    assert_eq!(decoded_cur.origin_region, 0);
    assert_eq!(decoded_cur.flags, 0);
    assert_eq!(decoded_cur.kek_id, 0);
    assert!(decoded_cur.wrapped_dek.is_empty());
    assert!(decoded_cur.http_meta_raw.is_empty());

    // Even a prefix shared by both layouts must not admit a V1 object.
    short_cur_bytes[0] = 1;
    assert_eq!(
      icode::decode::<ObjectCurrentRecord>(&short_cur_bytes),
      Err(Error::Variant)
    );

    stop.trigger();
    ok_or_fail(srv.await, "srv shutdown");
  }));
}
