//! E2E tests for S3 versioning, delete markers, ListObjectVersions, UploadPartCopy, and pagination.

mod common;
#[path = "s3_versioning/probe.rs"]
mod probe;
#[path = "s3_versioning/st1_20.rs"]
mod st1_20;

use core::time::Duration;
use std::net::SocketAddr;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{BoundS3Server, S3GatewayCfg, bind_s3_gateway};
use anydb_spi_type::{EngineMask, TenantId};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use hio::{spawn_local, time::sleep};
use ihash::{HashSet, HashSetExt};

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
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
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
async fn versioning_delete_markers_list_versions_and_multipart_copy() {
  let (_kv, _obj, _plane, _tid, addr, ak, sk, stop, bound) = setup_gateway().await;
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/ver-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let v_init = send_signed((addr, &host), "GET", "/ver-bkt?versioning", creds, &[], b"").await;
  assert_eq!(v_init.status, 200);
  assert!(!v_init.body_str().contains("Enabled"));

  let enable_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/ver-bkt?versioning",
      creds,
      &[],
      enable_xml
    )
    .await
    .status,
    200
  );
  assert!(
    send_signed((addr, &host), "GET", "/ver-bkt?versioning", creds, &[], b"")
      .await
      .body_str()
      .contains("<Status>Enabled</Status>")
  );

  // Two versions of same key + readable individually by versionId.
  let p1 = send_signed(
    (addr, &host),
    "PUT",
    "/ver-bkt/doc.txt",
    creds,
    &[],
    b"version-one-bytes-0123456789",
  )
  .await;
  assert_eq!(p1.status, 200);
  let v1 = p1.header("x-amz-version-id").expect("v1").to_owned();

  let p2 = send_signed(
    (addr, &host),
    "PUT",
    "/ver-bkt/doc.txt",
    creds,
    &[],
    b"version-two",
  )
  .await;
  assert_eq!(p2.status, 200);
  let v2 = p2.header("x-amz-version-id").expect("v2").to_owned();
  assert_ne!(v1, v2);

  assert_eq!(
    send_signed(
      (addr, &host),
      "GET",
      &format!("/ver-bkt/doc.txt?versionId={v1}"),
      creds,
      &[],
      b""
    )
    .await
    .body,
    b"version-one-bytes-0123456789"
  );
  assert_eq!(
    send_signed((addr, &host), "GET", "/ver-bkt/doc.txt", creds, &[], b"")
      .await
      .body,
    b"version-two"
  );

  // Unversioned DELETE creates a delete marker; current GET returns 404 + x-amz-delete-marker: true;
  // direct GET on delete marker versionId returns 405 MethodNotAllowed.
  let dm = send_signed((addr, &host), "DELETE", "/ver-bkt/doc.txt", creds, &[], b"").await;
  assert_eq!(dm.status, 204);
  assert_eq!(dm.header("x-amz-delete-marker"), Some("true"));
  let dm_id = dm.header("x-amz-version-id").expect("dm_id").to_owned();

  let missing_cur = send_signed((addr, &host), "GET", "/ver-bkt/doc.txt", creds, &[], b"").await;
  assert_eq!(missing_cur.status, 404);
  assert_eq!(missing_cur.header("x-amz-delete-marker"), Some("true"));
  assert_eq!(
    send_signed(
      (addr, &host),
      "GET",
      &format!("/ver-bkt/doc.txt?versionId={dm_id}"),
      creds,
      &[],
      b""
    )
    .await
    .status,
    405
  );

  // ListObjectVersions shows DeleteMarker + both Versions; BucketNotEmpty still rejects DeleteBucket.
  let vers = send_signed((addr, &host), "GET", "/ver-bkt?versions", creds, &[], b"").await;
  assert_eq!(vers.status, 200);
  assert!(vers.body_str().contains("<DeleteMarker>"));
  assert!(
    vers
      .body_str()
      .contains(&format!("<VersionId>{v1}</VersionId>"))
  );
  assert!(
    vers
      .body_str()
      .contains(&format!("<VersionId>{v2}</VersionId>"))
  );
  assert_eq!(
    send_signed((addr, &host), "DELETE", "/ver-bkt", creds, &[], b"")
      .await
      .status,
    409
  );

  // Copy historical v1 + UploadPartCopy slice from v1 + UploadPartCopy OOB -> 400.
  let cp_v1 = send_signed(
    (addr, &host),
    "PUT",
    "/ver-bkt/restored-v1.txt",
    creds,
    &[(
      "x-amz-copy-source",
      &format!("/ver-bkt/doc.txt?versionId={v1}"),
    )],
    b"",
  )
  .await;
  assert_eq!(cp_v1.status, 200);
  assert_eq!(
    cp_v1.header("x-amz-copy-source-version-id"),
    Some(v1.as_str())
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "GET",
      "/ver-bkt/restored-v1.txt",
      creds,
      &[],
      b""
    )
    .await
    .body,
    b"version-one-bytes-0123456789"
  );

  // Deleting the delete marker permanently promotes v2 back to current!
  let del_dm = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/ver-bkt/doc.txt?versionId={dm_id}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(del_dm.status, 204);
  assert_eq!(del_dm.header("x-amz-delete-marker"), Some("true"));
  assert_eq!(
    send_signed((addr, &host), "GET", "/ver-bkt/doc.txt", creds, &[], b"")
      .await
      .body,
    b"version-two"
  );

  // Multipart UploadPartCopy + ListMultipartUploads pagination + ListParts marker.
  let u1_resp = send_signed(
    (addr, &host),
    "POST",
    "/ver-bkt/dir/u1.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  let u1 = xml_tag(u1_resp.body_str(), "UploadId").expect("u1");
  let u2_resp = send_signed(
    (addr, &host),
    "POST",
    "/ver-bkt/dir/u2.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  let u2 = xml_tag(u2_resp.body_str(), "UploadId").expect("u2");

  let lmu1 = send_signed(
    (addr, &host),
    "GET",
    "/ver-bkt?uploads&prefix=dir%2F&max-uploads=1",
    creds,
    &[],
    b"",
  )
  .await;
  assert!(lmu1.body_str().contains("<IsTruncated>true</IsTruncated>"));
  assert!(lmu1.body_str().contains("dir/u1.bin"));
  let lmu2 = send_signed(
    (addr, &host),
    "GET",
    "/ver-bkt?uploads&prefix=dir%2F&max-uploads=1&key-marker=dir%2Fu1.bin",
    creds,
    &[],
    b"",
  )
  .await;
  assert!(lmu2.body_str().contains("dir/u2.bin"));
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      &format!("/ver-bkt/dir/u2.bin?uploadId={u2}"),
      creds,
      &[],
      b""
    )
    .await
    .status,
    204
  );

  // OOB copy range -> 400 InvalidArgument.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/ver-bkt/dir/u1.bin?partNumber=1&uploadId={u1}"),
      creds,
      &[
        ("x-amz-copy-source", "/ver-bkt/restored-v1.txt"),
        ("x-amz-copy-source-range", "bytes=0-999"),
      ],
      b"",
    )
    .await
    .status,
    400
  );
  let p_copy1 = send_signed(
    (addr, &host),
    "PUT",
    &format!("/ver-bkt/dir/u1.bin?partNumber=1&uploadId={u1}"),
    creds,
    &[
      (
        "x-amz-copy-source",
        &format!("/ver-bkt/doc.txt?versionId={v1}"),
      ),
      ("x-amz-copy-source-range", "bytes=0-10"),
    ],
    b"",
  )
  .await;
  assert_eq!(p_copy1.status, 200);
  let et1 = xml_tag(p_copy1.body_str(), "ETag")
    .expect("et1")
    .replace("&quot;", "\"");
  let p_up2 = send_signed(
    (addr, &host),
    "PUT",
    &format!("/ver-bkt/dir/u1.bin?partNumber=2&uploadId={u1}"),
    creds,
    &[],
    b"-TAIL",
  )
  .await;
  let et2 = p_up2.header("etag").expect("et2").to_owned();

  let lp_page = send_signed(
    (addr, &host),
    "GET",
    &format!("/ver-bkt/dir/u1.bin?uploadId={u1}&part-number-marker=1&max-parts=1"),
    creds,
    &[],
    b"",
  )
  .await;
  assert!(
    lp_page
      .body_str()
      .contains("<PartNumberMarker>1</PartNumberMarker>")
  );
  assert!(lp_page.body_str().contains("<PartNumber>2</PartNumber>"));
  assert!(!lp_page.body_str().contains("<PartNumber>1</PartNumber>"));

  let comp_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{et1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{et2}</ETag></Part></CompleteMultipartUpload>"
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "POST",
      &format!("/ver-bkt/dir/u1.bin?uploadId={u1}"),
      creds,
      &[],
      comp_xml.as_bytes()
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "GET", "/ver-bkt/dir/u1.bin", creds, &[], b"")
      .await
      .body,
    b"version-one-TAIL"
  );

  // Delete all versions cleanly and delete bucket.
  let vers_all = send_signed((addr, &host), "GET", "/ver-bkt?versions", creds, &[], b"").await;
  let mut cursor = vers_all.body_str();
  while let Some(pos) = cursor.find("<Version>") {
    let block = &cursor[pos..];
    let k = xml_tag(block, "Key").expect("k");
    let vid = xml_tag(block, "VersionId").expect("vid");
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/ver-bkt/{k}?versionId={vid}"),
        creds,
        &[],
        b""
      )
      .await
      .status,
      204
    );
    cursor = &block["<Version>".len()..];
  }
  assert_eq!(
    send_signed((addr, &host), "DELETE", "/ver-bkt", creds, &[], b"")
      .await
      .status,
    204
  );

  stop.trigger();
  let _ = srv.await;
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn st1_20_fixed_ms_three_round_interleave_and_retained_control() {
  const MS: u64 = 1_700_000_000_000;
  let h = probe::Harness::start("st120r0", b"st120-rounds-secret", None).await;
  for round in 0..3_u32 {
    let bucket = format!("st120r-{round}");
    h.make_bucket(&bucket).await;
    h.set_versioning(&bucket, "Enabled").await;
    let body_a = format!("A-{round}");
    let body_b = format!("B-{round}");
    let mut client = probe::KeepAlive::connect(h.server.addr, &h.server.host, h.creds()).await;
    probe::pin_ms(MS);
    let put_a = client
      .request("PUT", &format!("/{bucket}/k"), &[], body_a.as_bytes())
      .await;
    probe::expect_status(&put_a, 200, "round put A");
    let a = probe::vid(&put_a);
    probe::assert_vid_ms(&a, MS);
    assert_eq!(
      a.len(),
      41,
      "version id must carry full 41-char v+hlc+logical+seq"
    );
    probe::pin_ms(MS);
    let del_a = client
      .request("DELETE", &format!("/{bucket}/k?versionId={a}"), &[], b"")
      .await;
    probe::expect_status(&del_a, 204, "round delete A");
    probe::pin_ms(MS);
    let put_b = client
      .request("PUT", &format!("/{bucket}/k"), &[], body_b.as_bytes())
      .await;
    probe::expect_status(&put_b, 200, "round put B");
    let b = probe::vid(&put_b);
    probe::assert_vid_ms(&b, MS);
    assert_eq!(
      b.len(),
      41,
      "version id must carry full 41-char v+hlc+logical+seq"
    );
    assert_ne!(a, b, "round {round} reused version id");
    let old_get = client
      .request("GET", &format!("/{bucket}/k?versionId={a}"), &[], b"")
      .await;
    probe::expect_status(&old_get, 404, "round old GET");
    let old_head = client
      .request("HEAD", &format!("/{bucket}/k?versionId={a}"), &[], b"")
      .await;
    probe::expect_status(&old_head, 404, "round old HEAD");
    let old_del = client
      .request("DELETE", &format!("/{bucket}/k?versionId={a}"), &[], b"")
      .await;
    probe::expect_status(&old_del, 204, "round old DELETE");
    let cur = client
      .request("GET", &format!("/{bucket}/k"), &[], b"")
      .await;
    probe::expect_status(&cur, 200, "round current B");
    assert_eq!(cur.header("x-amz-version-id"), Some(b.as_str()));
    assert_eq!(cur.body, body_b.as_bytes());

    probe::pin_ms(MS);
    let ctrl_a_resp = client
      .request("PUT", &format!("/{bucket}/ctrl"), &[], body_a.as_bytes())
      .await;
    probe::expect_status(&ctrl_a_resp, 200, "ctrl put A");
    let ctrl_a = probe::vid(&ctrl_a_resp);
    probe::assert_vid_ms(&ctrl_a, MS);
    probe::pin_ms(MS);
    let ctrl_b_resp = client
      .request("PUT", &format!("/{bucket}/ctrl"), &[], body_b.as_bytes())
      .await;
    probe::expect_status(&ctrl_b_resp, 200, "ctrl put B");
    let ctrl_b = probe::vid(&ctrl_b_resp);
    probe::assert_vid_ms(&ctrl_b, MS);
    assert_ne!(ctrl_a, ctrl_b);
    let read_a = client
      .request(
        "GET",
        &format!("/{bucket}/ctrl?versionId={ctrl_a}"),
        &[],
        b"",
      )
      .await;
    probe::expect_status(&read_a, 200, "ctrl read A");
    assert_eq!(read_a.body, body_a.as_bytes());
    let read_cur = client
      .request("GET", &format!("/{bucket}/ctrl"), &[], b"")
      .await;
    probe::expect_status(&read_cur, 200, "ctrl current B");
    assert_eq!(read_cur.header("x-amz-version-id"), Some(ctrl_b.as_str()));
    assert_eq!(read_cur.body, body_b.as_bytes());
    client.close().await;

    for key in ["k", "ctrl"] {
      let vers = h
        .call("GET", &format!("/{bucket}?versions&prefix={key}"), b"")
        .await;
      probe::expect_status(&vers, 200, "round list versions");
      let text = vers.body_str();
      let mut offset = 0usize;
      while let Some(found) = text[offset..].find("<VersionId>") {
        let start = offset + found + "<VersionId>".len();
        let end = start
          + text[start..]
            .find("</VersionId>")
            .expect("version id close");
        let version_id = &text[start..end];
        let del = h
          .call(
            "DELETE",
            &format!("/{bucket}/{key}?versionId={version_id}"),
            b"",
          )
          .await;
        probe::expect_status(&del, 204, "round purge version");
        offset = end;
      }
    }
    let del_bucket = h.call("DELETE", &format!("/{bucket}"), b"").await;
    probe::expect_status(&del_bucket, 204, "round delete bucket");
  }
  h.stop().await;
}

#[hio::test]
async fn st1_20_hundred_thousand_versions_unique_without_global_alloc() {
  const MS: u64 = 1_700_000_800_000;
  let h = probe::Harness::start("st120h", b"st120-100k-secret", None).await;
  let bucket = "st120h-bkt";
  h.make_bucket(bucket).await;
  h.set_versioning(bucket, "Enabled").await;
  let mut client = probe::KeepAlive::connect(h.server.addr, &h.server.host, h.creds()).await;
  probe::pin_ms(MS);
  let warmup = client
    .request("PUT", &format!("/{bucket}/warmup"), &[], b"w")
    .await;
  assert_eq!(warmup.status, 200, "warmup put");
  let baseline = h.kv.global_alloc_ops();
  let mut seen = HashSet::new();
  let put_target = format!("/{bucket}/hot");
  for i in 0..50_000_u32 {
    probe::pin_ms(MS);
    let put = client.request("PUT", &put_target, &[], b"x").await;
    assert_eq!(put.status, 200, "put {i}");
    let put_vid = probe::vid(&put);
    if i == 0 || i == 49_999 {
      probe::assert_vid_ms(&put_vid, MS);
    }
    assert!(seen.insert(put_vid), "duplicate PUT version id at {i}");
    probe::pin_ms(MS);
    let del = client.request("DELETE", &put_target, &[], b"").await;
    assert_eq!(del.status, 204, "delete marker {i}");
    let del_vid = probe::vid(&del);
    if i == 0 || i == 49_999 {
      probe::assert_vid_ms(&del_vid, MS);
    }
    assert!(seen.insert(del_vid), "duplicate DELETE version id at {i}");
  }
  client.close().await;
  assert_eq!(seen.len(), 100_000);
  assert_eq!(
    h.kv.global_alloc_ops(),
    baseline,
    "version generation must not consume global alloc rows"
  );
  h.stop().await;
}

#[hio::test]
async fn delete_across_50ms_stale_cdc_boundary_succeeds_and_enforces_suspension() {
  let (_kv, _obj, plane, tid, addr, ak, sk, stop, bound) = setup_gateway().await;
  let host = format!("127.0.0.1:{}", addr.port());
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let bucket = "stale-boundary-bkt";
  let mk = send_signed(
    (addr, &host),
    "PUT",
    &format!("/{bucket}"),
    (&ak, &sk),
    &[],
    b"",
  )
  .await;
  assert_eq!(mk.status, 200, "{}", mk.body_str());

  // Sweep waits across the 50ms CDC staleness threshold so requests that enter
  // within the fresh window and cross 50ms mid-flight re-sync instead of 403.
  for delay_ms in [47_u64, 48, 49, 50, 51, 52] {
    let key = format!("obj-{delay_ms}");
    let path = format!("/{bucket}/{key}");
    let put = send_signed((addr, &host), "PUT", &path, (&ak, &sk), &[], b"v").await;
    assert_eq!(put.status, 200, "put delay={delay_ms}: {}", put.body_str());
    sleep(Duration::from_millis(delay_ms)).await;
    let del = send_signed((addr, &host), "DELETE", &path, (&ak, &sk), &[], b"").await;
    assert_eq!(del.status, 204, "del delay={delay_ms}: {}", del.body_str());
  }

  // Real tenant suspension after the stale window still rejects DELETE with 403.
  plane
    .mutate_tenant(TenantId::ROOT, tid, |m| m.suspended = true)
    .await
    .expect("suspend tenant");
  sleep(Duration::from_millis(60)).await;
  let blocked = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/{bucket}/obj-50"),
    (&ak, &sk),
    &[],
    b"",
  )
  .await;
  assert_eq!(blocked.status, 403, "{}", blocked.body_str());
  assert!(
    blocked.body_str().contains("<Code>AccessDenied</Code>"),
    "{}",
    blocked.body_str()
  );

  stop.trigger();
  let _ = srv.await;
}
