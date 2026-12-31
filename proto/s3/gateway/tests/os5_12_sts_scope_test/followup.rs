//! Follow-up regressions for OS5_12 scoped STS credentials:
//! - `base_domain` propagation across virtual-hosted and path-style host routing
//! - `max_object_bytes` enforcement on `CompleteMultipartUpload`, `CopyObject`, and `UploadPartCopy`

use anydb_s3_gateway::auth::CAP_S3_READ;

use super::*;

const VHOST_BASE: &str = "s3.example.com";
const VICTIM_BUCKET: &str = "sts-victim-bkt";

async fn provision_scoped(
  plane: &TenantPlane<MemKvStore>,
  owner_session: &AuthSession,
  key_prefix: &str,
  cap_mask: u64,
  max_object_bytes: u64,
) -> S3ScopedCred {
  let req = S3ScopedCredReq {
    principal_id: owner_session.principal_id.get(),
    secret: SCOPED_SECRET,
    bucket: SCOPED_BUCKET,
    key_prefix,
    cap_mask,
    max_object_bytes,
    ttl_secs: 60,
  };
  ok_or_fail(
    provision_s3_scoped_credential(plane, owner_session, &req).await,
    "provision followup scoped credential",
  )
}

/// Sends a header-signed scoped request carrying additional signed headers.
async fn send_scoped_extra(
  addr: SocketAddr,
  host: &str,
  method: &str,
  target: &str,
  cred: &S3ScopedCred,
  extra: &[(&str, &str)],
  body: &[u8],
) -> HttpResp {
  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let signed = ok_or_fail(
    aws_sigv4::sign_headers(
      &aws_sigv4::SignReq {
        method,
        host,
        path,
        raw_query,
        access_key: cred.access_key.as_str(),
        secret: SCOPED_SECRET,
        region: "us-east-1",
        service: "s3",
        body,
        payload_sha256: None,
        security_token: Some(cred.security_token.as_str()),
        extra_headers: extra,
      },
      now_us() / 1_000_000,
    ),
    "sign scoped request with extra headers",
  );
  let mut head = format!(
    "{method} {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nx-amz-security-token: {}\r\nContent-Length: {}\r\nConnection: close\r\n",
    signed.authorization,
    signed.amz_date,
    signed.content_sha256,
    cred.security_token,
    body.len(),
  );
  for (k, v) in extra {
    head.push_str(&format!("{k}: {v}\r\n"));
  }
  head.push_str("\r\n");
  let mut wire = head.into_bytes();
  wire.extend_from_slice(body);
  send_raw_http(addr, &wire, method == "HEAD").await
}

#[test]
fn scoped_vhost_and_path_style_hosts_enforce_bucket_scope() {
  let rt = ok_or_fail(Runtime::new(), "runtime sts scope host followup");
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = init_plane(kv.clone()).await;
    let (_tid, owner_session, owner_ak, owner_sk) =
      setup_tenant_owner(&plane, "sts-host-fu", "sts-host-fu", b"owner-secret").await;
    let (addr, local_host, stop, srv) = start_gateway(kv, Some(VHOST_BASE)).await;
    let owner_creds = (owner_ak.as_str(), owner_sk.as_slice());
    for bucket in [SCOPED_BUCKET, VICTIM_BUCKET] {
      let mk = send_signed(
        addr,
        &local_host,
        "PUT",
        &format!("/{bucket}"),
        owner_creds,
        &[],
        b"",
      )
      .await;
      assert_eq!(mk.status, 200, "create bucket {bucket}: {}", mk.body_str());
    }
    let cred = provision_scoped(&plane, &owner_session, SCOPED_PREFIX, CAP_S3_WRITE, 2048).await;

    // 1. Virtual-hosted scoped PUT to `<bucket>.<base_domain>`.
    let vhost_host = format!("{SCOPED_BUCKET}.{VHOST_BASE}");
    let vhost = send_scoped(
      addr,
      &vhost_host,
      "PUT",
      &format!("/{SCOPED_PREFIX}vhost.bin"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"scoped-vhost-body",
    )
    .await;
    assert_eq!(vhost.status, 200, "vhost PUT: {}", vhost.body_str());

    // 2. Path-style scoped PUT with the bare service endpoint as Host.
    let path_style = send_scoped(
      addr,
      VHOST_BASE,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}path.bin"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"scoped-path-body",
    )
    .await;
    assert_eq!(
      path_style.status,
      200,
      "path PUT: {}",
      path_style.body_str()
    );

    for (key, body) in [
      ("uploads/vhost.bin", b"scoped-vhost-body".as_slice()),
      ("uploads/path.bin", b"scoped-path-body".as_slice()),
    ] {
      let got = send_signed(
        addr,
        &local_host,
        "GET",
        &format!("/{SCOPED_BUCKET}/{key}"),
        owner_creds,
        &[],
        b"",
      )
      .await;
      assert_eq!(got.status, 200, "owner read {key}: {}", got.body_str());
      assert_eq!(got.body.as_slice(), body);
    }

    // 3. A `<scoped_bucket>.localhost` host is not a valid vhost for this gateway, so the
    // request must fall back to path-style routing and be rejected before touching a bucket.
    let impostor_host = format!("{SCOPED_BUCKET}.localhost");
    let prefixed_bypass = send_scoped(
      addr,
      &impostor_host,
      "PUT",
      &format!("/{VICTIM_BUCKET}/{SCOPED_PREFIX}evil.bin"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"evil",
    )
    .await;
    assert_s3_err(
      &prefixed_bypass,
      403,
      "AccessDenied",
      "prefixed credential localhost host bypass",
    );

    let open_cred = provision_scoped(&plane, &owner_session, "", CAP_S3_WRITE, 2048).await;
    let open_bypass = send_scoped(
      addr,
      &impostor_host,
      "PUT",
      &format!("/{VICTIM_BUCKET}/evil.bin"),
      &open_cred,
      (
        Some(&open_cred.security_token),
        Some(&open_cred.security_token),
      ),
      b"evil",
    )
    .await;
    assert_s3_err(
      &open_bypass,
      403,
      "AccessDenied",
      "bucket-wide credential localhost host bypass",
    );

    for key in [format!("{SCOPED_PREFIX}evil.bin"), String::from("evil.bin")] {
      let probe = send_signed(
        addr,
        &local_host,
        "GET",
        &format!("/{VICTIM_BUCKET}/{key}"),
        owner_creds,
        &[],
        b"",
      )
      .await;
      assert_eq!(
        probe.status,
        404,
        "victim key {key} must not exist: {}",
        probe.body_str()
      );
    }

    stop.trigger();
    ok_or_fail(srv.await, "srv shutdown");
  }));
}

#[test]
fn scoped_complete_multipart_enforces_total_max_object_bytes() {
  let rt = ok_or_fail(Runtime::new(), "runtime sts scope complete max bytes");
  rt.block_on(Box::pin(async {
    let env = setup_scoped_env().await;
    let cred = env.provision(CAP_S3_WRITE, 2048, 60).await;
    let init = send_scoped(
      env.addr,
      &env.host,
      "POST",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}sum.bin?uploads"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"",
    )
    .await;
    assert_eq!(init.status, 200, "init: {}", init.body_str());
    let upload_id = ok_or_fail(
      xml_tag(init.body_str(), "UploadId").ok_or("missing UploadId"),
      "multipart upload id",
    );

    // Each part fits `max_object_bytes` but the combined object does not.
    let mut etags = Vec::new();
    for part_number in 1..=2u8 {
      let payload = vec![b'a' + part_number; 1500];
      let part = send_scoped(
        env.addr,
        &env.host,
        "PUT",
        &format!(
          "/{SCOPED_BUCKET}/{SCOPED_PREFIX}sum.bin?partNumber={part_number}&uploadId={upload_id}"
        ),
        &cred,
        (Some(&cred.security_token), Some(&cred.security_token)),
        &payload,
      )
      .await;
      assert_eq!(
        part.status,
        200,
        "part {part_number}: {}",
        part.body_str()
      );
      etags.push(ok_or_fail(
        part.header("etag").map(str::to_owned).ok_or("missing part etag"),
        "part etag",
      ));
    }

    let both_parts = format!(
      "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
      etags[0], etags[1]
    );
    let over_limit = send_scoped(
      env.addr,
      &env.host,
      "POST",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}sum.bin?uploadId={upload_id}"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      both_parts.as_bytes(),
    )
    .await;
    assert_s3_err(
      &over_limit,
      403,
      "AccessDenied",
      "multipart total above max_object_bytes",
    );

    // A completion whose total stays within the limit still succeeds.
    let single_part = format!(
      "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
      etags[0]
    );
    let complete = send_scoped(
      env.addr,
      &env.host,
      "POST",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}sum.bin?uploadId={upload_id}"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      single_part.as_bytes(),
    )
    .await;
    assert_eq!(complete.status, 200, "complete: {}", complete.body_str());
    let got = env.owner_get("uploads/sum.bin").await;
    assert_eq!(got.status, 200, "owner read: {}", got.body_str());
    assert_eq!(got.body.len(), 1500);

    env.shutdown().await;
  }));
}

#[test]
fn scoped_copy_object_enforces_source_max_object_bytes() {
  let rt = ok_or_fail(Runtime::new(), "runtime sts scope copy max bytes");
  rt.block_on(Box::pin(async {
    let env = setup_scoped_env().await;
    let cred = env.provision(CAP_S3_WRITE | CAP_S3_READ, 1024, 60).await;
    for (key, len) in [("uploads/big.bin", 1500_usize), ("uploads/small.bin", 128)] {
      let put = send_signed(
        env.addr,
        &env.host,
        "PUT",
        &format!("/{SCOPED_BUCKET}/{key}"),
        (env.owner_ak.as_str(), env.owner_sk.as_slice()),
        &[],
        &vec![7_u8; len],
      )
      .await;
      assert_eq!(put.status, 200, "owner put {key}: {}", put.body_str());
    }

    let big_src = format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}big.bin");
    let copy_big = send_scoped_extra(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}copy-big.bin"),
      &cred,
      &[("x-amz-copy-source", big_src.as_str())],
      b"",
    )
    .await;
    assert_s3_err(
      &copy_big,
      403,
      "AccessDenied",
      "copy source above max_object_bytes",
    );

    let small_src = format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}small.bin");
    let copy_small = send_scoped_extra(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}copy-small.bin"),
      &cred,
      &[("x-amz-copy-source", small_src.as_str())],
      b"",
    )
    .await;
    assert_eq!(copy_small.status, 200, "copy: {}", copy_small.body_str());

    let got_small = env.owner_get("uploads/copy-small.bin").await;
    assert_eq!(got_small.status, 200, "read copy: {}", got_small.body_str());
    assert_eq!(got_small.body.len(), 128);
    let got_big = env.owner_get("uploads/copy-big.bin").await;
    assert_eq!(
      got_big.status,
      404,
      "rejected copy must not create a destination: {}",
      got_big.body_str()
    );

    env.shutdown().await;
  }));
}

#[test]
fn scoped_upload_part_copy_enforces_source_max_object_bytes() {
  let rt = ok_or_fail(Runtime::new(), "runtime sts scope part copy max bytes");
  rt.block_on(Box::pin(async {
    let env = setup_scoped_env().await;
    let cred = env
      .provision(CAP_S3_WRITE | CAP_S3_READ, 1024, 60)
      .await;
    for (key, len) in [
      ("uploads/src-big.bin", 1500_usize),
      ("uploads/src-small.bin", 128),
    ] {
      let put = send_signed(
        env.addr,
        &env.host,
        "PUT",
        &format!("/{SCOPED_BUCKET}/{key}"),
        (env.owner_ak.as_str(), env.owner_sk.as_slice()),
        &[],
        &vec![4_u8; len],
      )
      .await;
      assert_eq!(put.status, 200, "owner put {key}: {}", put.body_str());
    }
    let init = send_scoped(
      env.addr,
      &env.host,
      "POST",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}partcopy.bin?uploads"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"",
    )
    .await;
    assert_eq!(init.status, 200, "init: {}", init.body_str());
    let upload_id = ok_or_fail(
      xml_tag(init.body_str(), "UploadId").ok_or("missing UploadId"),
      "multipart upload id",
    );

    let big_src = format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}src-big.bin");
    let copy_big = send_scoped_extra(
      env.addr,
      &env.host,
      "PUT",
      &format!(
        "/{SCOPED_BUCKET}/{SCOPED_PREFIX}partcopy.bin?partNumber=1&uploadId={upload_id}"
      ),
      &cred,
      &[("x-amz-copy-source", big_src.as_str())],
      b"",
    )
    .await;
    assert_s3_err(
      &copy_big,
      403,
      "AccessDenied",
      "upload part copy source above max_object_bytes",
    );

    let small_src = format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}src-small.bin");
    let copy_small = send_scoped_extra(
      env.addr,
      &env.host,
      "PUT",
      &format!(
        "/{SCOPED_BUCKET}/{SCOPED_PREFIX}partcopy.bin?partNumber=1&uploadId={upload_id}"
      ),
      &cred,
      &[("x-amz-copy-source", small_src.as_str())],
      b"",
    )
    .await;
    assert_eq!(
      copy_small.status,
      200,
      "part copy: {}",
      copy_small.body_str()
    );
    let etag = ok_or_fail(
      xml_tag(copy_small.body_str(), "ETag").ok_or("missing copy part etag"),
      "copy part etag",
    )
    .replace("&quot;", "\"");
    let complete_body = format!(
      "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let complete = send_scoped(
      env.addr,
      &env.host,
      "POST",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}partcopy.bin?uploadId={upload_id}"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      complete_body.as_bytes(),
    )
    .await;
    assert_eq!(complete.status, 200, "complete: {}", complete.body_str());
    let got = env.owner_get("uploads/partcopy.bin").await;
    assert_eq!(got.status, 200, "owner read: {}", got.body_str());
    assert_eq!(got.body.len(), 128);

    env.shutdown().await;
  }));
}
