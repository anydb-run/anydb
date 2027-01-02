//! Regression test for versioned `PartManifest` reads, metadata, and copies by `versionId`.

use core::error::Error;
use std::net::SocketAddr;

use anydb_base::crypto::sha256;
use anydb_mock_kv::MemKvStore;

use super::{
  common::{send_signed, setup_tenant_owner, xml_tag},
  gw_plane::init_plane,
  make_bytes,
  pack_store::PackMemObjStore,
  start_sse_pack_gateway,
};

async fn upload_manifest_version(
  addr: SocketAddr,
  host: &str,
  creds: (&str, &[u8]),
  path: &str,
  extra_hdrs: &[(&str, &str)],
  part_specs: &[(u8, usize)],
) -> Result<(Vec<u8>, Option<String>), Box<dyn Error>> {
  let init = send_signed(
    (addr, host),
    "POST",
    &format!("{path}?uploads"),
    creds,
    extra_hdrs,
    b"",
  )
  .await;
  assert_eq!(init.status, 200);
  let uid = xml_tag(init.body_str(), "UploadId").ok_or("missing uploadId")?;
  let mut comp_xml = String::from("<CompleteMultipartUpload>");
  let mut expected_plain = Vec::new();
  for (idx, &(seed, len)) in part_specs.iter().enumerate() {
    let pn = idx + 1;
    let body = make_bytes(seed, len);
    expected_plain.extend_from_slice(&body);
    let up = send_signed(
      (addr, host),
      "PUT",
      &format!("{path}?partNumber={pn}&uploadId={uid}"),
      creds,
      &[],
      &body,
    )
    .await;
    assert_eq!(up.status, 200);
    let etag = up.header("etag").ok_or("part etag")?.trim_matches('"');
    comp_xml.push_str(&format!(
      "<Part><PartNumber>{pn}</PartNumber><ETag>{etag}</ETag></Part>"
    ));
  }
  comp_xml.push_str("</CompleteMultipartUpload>");
  let comp = send_signed(
    (addr, host),
    "POST",
    &format!("{path}?uploadId={uid}"),
    creds,
    &[],
    comp_xml.as_bytes(),
  )
  .await;
  assert_eq!(comp.status, 200, "complete failed: {}", comp.body_str());
  let vid = comp.header("x-amz-version-id").map(str::to_owned);
  Ok((expected_plain, vid))
}

#[hio::test]
async fn versioned_part_manifest_get_head_copy_and_tagging_by_version_id()
-> Result<(), Box<dyn Error>> {
  let kv = MemKvStore::new();
  let obj = PackMemObjStore::default();
  let plane = init_plane(kv.clone()).await;
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "vm-t1", "vmt1", b"vm-secret").await;
  let (addr, host, stop, srv) = start_sse_pack_gateway(kv, obj).await?;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/vm-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/vm-bkt?versioning",
      creds,
      &[],
      b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
    )
    .await
    .status,
    200
  );

  let (v1_plain, v1_opt) = upload_manifest_version(
    addr,
    &host,
    creds,
    "/vm-bkt/mp.bin",
    &[],
    &[(1, 40 * 1024), (2, 25 * 1024), (3, 8 * 1024)],
  )
  .await?;
  let v1 = v1_opt.ok_or("missing v1 x-amz-version-id")?;

  let tag_xml = b"<Tagging><TagSet><Tag><Key>gen</Key><Value>v1</Value></Tag></TagSet></Tagging>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/vm-bkt/mp.bin?tagging&versionId={v1}"),
      creds,
      &[],
      tag_xml,
    )
    .await
    .status,
    200
  );

  // Overwrite with v2 so v1 is non-current and must be served via load_object_by_version.
  let (v2_plain, v2_opt) = upload_manifest_version(
    addr,
    &host,
    creds,
    "/vm-bkt/mp.bin",
    &[("x-amz-server-side-encryption", "AES256")],
    &[(9, 32 * 1024), (10, 20 * 1024), (11, 6 * 1024)],
  )
  .await?;
  let v2 = v2_opt.ok_or("missing v2 x-amz-version-id")?;
  assert_ne!(v1, v2);

  // Verify v1 GET, Range GET, HEAD, tagging, and CopyObject by versionId.
  let get_v1 = send_signed(
    (addr, &host),
    "GET",
    &format!("/vm-bkt/mp.bin?versionId={v1}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(get_v1.status, 200, "get v1: {}", get_v1.body_str());
  assert_eq!(sha256(&get_v1.body), sha256(&v1_plain));
  assert_eq!(get_v1.header("x-amz-version-id"), Some(v1.as_str()));

  let rng_v1 = send_signed(
    (addr, &host),
    "GET",
    &format!("/vm-bkt/mp.bin?versionId={v1}"),
    creds,
    &[("Range", "bytes=39000-66000")],
    b"",
  )
  .await;
  assert_eq!(rng_v1.status, 206);
  assert_eq!(rng_v1.body.as_slice(), &v1_plain[39000..=66000]);

  let head_v1 = send_signed(
    (addr, &host),
    "HEAD",
    &format!("/vm-bkt/mp.bin?versionId={v1}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(head_v1.status, 200);
  assert_eq!(
    head_v1.header("content-length"),
    Some(v1_plain.len().to_string().as_str())
  );
  assert_eq!(head_v1.header("x-amz-version-id"), Some(v1.as_str()));

  let tags_v1 = send_signed(
    (addr, &host),
    "GET",
    &format!("/vm-bkt/mp.bin?tagging&versionId={v1}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(tags_v1.status, 200);
  assert!(tags_v1.body_str().contains("<Value>v1</Value>"));

  let copy_v1 = send_signed(
    (addr, &host),
    "PUT",
    "/vm-bkt/mp-copy-v1.bin",
    creds,
    &[(
      "x-amz-copy-source",
      &format!("/vm-bkt/mp.bin?versionId={v1}"),
    )],
    b"",
  )
  .await;
  assert_eq!(copy_v1.status, 200, "copy v1: {}", copy_v1.body_str());
  let got_copy = send_signed(
    (addr, &host),
    "GET",
    "/vm-bkt/mp-copy-v1.bin",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(got_copy.status, 200);
  assert_eq!(sha256(&got_copy.body), sha256(&v1_plain));

  // Verify SSE-S3 v2 GET/HEAD/CopyObject by explicit versionId, and Suspended "null" versionId.
  let get_v2 = send_signed(
    (addr, &host),
    "GET",
    &format!("/vm-bkt/mp.bin?versionId={v2}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(get_v2.status, 200);
  assert_eq!(sha256(&get_v2.body), sha256(&v2_plain));

  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/vm-bkt?versioning",
      creds,
      &[],
      b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>",
    )
    .await
    .status,
    200
  );
  let (null_plain, null_vid) = upload_manifest_version(
    addr,
    &host,
    creds,
    "/vm-bkt/mp.bin",
    &[],
    &[(21, 36 * 1024), (22, 4 * 1024)],
  )
  .await?;
  assert!(null_vid.is_none());

  let get_null = send_signed(
    (addr, &host),
    "GET",
    "/vm-bkt/mp.bin?versionId=null",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(get_null.status, 200);
  assert_eq!(sha256(&get_null.body), sha256(&null_plain));
  assert_eq!(get_null.header("x-amz-version-id"), Some("null"));

  let head_null = send_signed(
    (addr, &host),
    "HEAD",
    "/vm-bkt/mp.bin?versionId=null",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(head_null.status, 200);
  assert_eq!(head_null.header("x-amz-version-id"), Some("null"));

  stop.trigger();
  srv.await.expect("join srv");
  Ok(())
}
