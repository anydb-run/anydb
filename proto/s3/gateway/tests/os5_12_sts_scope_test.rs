//! Regression tests for OS5_12 (Phase 2) scoped STS session credentials:
//! - Scoped credentials bound to one bucket, key prefix, capability mask, and `max_object_bytes`
//! - Header-signed and presigned scoped uploads plus owner read-back
//! - Multipart scoped uploads and oversized part rejection
//! - Bucket, key prefix, session token, capability, payload-size, expiry, and revocation rejections

mod common;
#[path = "os5_12_sts_scope_test/followup.rs"]
mod followup;
#[path = "common/gw.rs"]
mod gw;

use core::time::Duration;
use std::net::SocketAddr;

use anydb_base::now_us;
use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{
  SigV4PresignOpts, SigV4SignReq,
  auth::{
    CAP_S3_WRITE, S3ScopedCred, S3ScopedCredReq, provision_s3_scoped_credential,
    revoke_s3_credential,
  },
  presign_sigv4_query_with,
};
use anydb_spi_tenant::AuthSession;
use anydb_tenant::TenantPlane;
use common::{HttpResp, send_raw_http, send_signed, setup_tenant_owner, xml_tag};
use gw::{assert_s3_err, init_plane, ok_or_fail, start_gateway};
use hio::{JoinHandle, Runtime, time::sleep};

const SCOPED_SECRET: &[u8] = b"scoped-sts-secret";
const SCOPED_TENANT: &str = "sts-scope";
const SCOPED_BUCKET: &str = "sts-bkt";
const SCOPED_PREFIX: &str = "uploads/";

struct ScopedEnv {
  addr: SocketAddr,
  host: String,
  stop: Shutdown,
  srv: JoinHandle<()>,
  plane: TenantPlane<MemKvStore>,
  owner_session: AuthSession,
  owner_ak: String,
  owner_sk: Vec<u8>,
}

async fn setup_scoped_env() -> ScopedEnv {
  let kv = MemKvStore::new();
  let plane = init_plane(kv.clone()).await;
  let (_tid, owner_session, owner_ak, owner_sk) =
    setup_tenant_owner(&plane, SCOPED_TENANT, SCOPED_TENANT, b"owner-secret").await;
  let (addr, host, stop, srv) = start_gateway(kv, None).await;
  let mk = send_signed(
    addr,
    &host,
    "PUT",
    &format!("/{SCOPED_BUCKET}"),
    (owner_ak.as_str(), owner_sk.as_slice()),
    &[],
    b"",
  )
  .await;
  assert_eq!(mk.status, 200);
  ScopedEnv {
    addr,
    host,
    stop,
    srv,
    plane,
    owner_session,
    owner_ak,
    owner_sk,
  }
}

impl ScopedEnv {
  async fn provision(&self, cap_mask: u64, max_object_bytes: u64, ttl_secs: u64) -> S3ScopedCred {
    let req = S3ScopedCredReq {
      principal_id: self.owner_session.principal_id.get(),
      secret: SCOPED_SECRET,
      bucket: SCOPED_BUCKET,
      key_prefix: SCOPED_PREFIX,
      cap_mask,
      max_object_bytes,
      ttl_secs,
    };
    ok_or_fail(
      provision_s3_scoped_credential(&self.plane, &self.owner_session, &req).await,
      "provision scoped s3 credential",
    )
  }

  async fn owner_get(&self, key: &str) -> HttpResp {
    send_signed(
      self.addr,
      &self.host,
      "GET",
      &format!("/{SCOPED_BUCKET}/{key}"),
      (self.owner_ak.as_str(), self.owner_sk.as_slice()),
      &[],
      b"",
    )
    .await
  }

  async fn shutdown(self) {
    self.stop.trigger();
    ok_or_fail(self.srv.await, "srv shutdown");
  }
}

fn sign_req<'a>(
  method: &'a str,
  host: &'a str,
  path: &'a str,
  raw_query: &'a str,
  access_key: &'a str,
  secret: &'a [u8],
) -> SigV4SignReq<'a> {
  SigV4SignReq {
    method,
    host,
    path,
    raw_query,
    access_key,
    secret,
    region: "us-east-1",
    body: b"",
  }
}

/// Sends a header-signed request carrying `tokens.0` in the signature and `tokens.1` on the wire.
async fn send_scoped(
  addr: SocketAddr,
  host: &str,
  method: &str,
  target: &str,
  cred: &S3ScopedCred,
  tokens: (Option<&str>, Option<&str>),
  body: &[u8],
) -> HttpResp {
  let (sign_token, send_token) = tokens;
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
        security_token: sign_token,
        extra_headers: &[],
      },
      now_us() / 1_000_000,
    ),
    "sign scoped request",
  );
  let mut head = format!(
    "{method} {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: {}\r\nConnection: close\r\n",
    signed.authorization,
    signed.amz_date,
    signed.content_sha256,
    body.len(),
  );
  if let Some(tok) = send_token {
    head.push_str(&format!("x-amz-security-token: {tok}\r\n"));
  }
  head.push_str("\r\n");
  let mut wire = head.into_bytes();
  wire.extend_from_slice(body);
  send_raw_http(addr, &wire, method == "HEAD").await
}

async fn send_scoped_presigned(
  addr: SocketAddr,
  host: &str,
  method: &str,
  path: &str,
  query: &str,
  body: &[u8],
) -> HttpResp {
  let target = format!("{path}?{query}");
  let head = format!(
    "{method} {target} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let mut wire = head.into_bytes();
  wire.extend_from_slice(body);
  send_raw_http(addr, &wire, method == "HEAD").await
}

#[test]
fn sts_scoped_upload_scope_and_rejections() {
  let rt = ok_or_fail(Runtime::new(), "runtime sts scope upload");
  rt.block_on(Box::pin(async {
    let env = setup_scoped_env().await;
    let cred = env.provision(CAP_S3_WRITE, 2048, 60).await;
    assert!(cred.access_key.starts_with("AK"));
    assert!(cred.security_token.starts_with("STS2."));
    assert_eq!(cred.bucket, SCOPED_BUCKET);
    assert_eq!(cred.key_prefix, SCOPED_PREFIX);

    // 1. Header-signed scoped PUT inside the allowed prefix, then owner read-back.
    let ok_target = format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}ok.bin");
    let put_ok = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &ok_target,
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"scoped-header-body",
    )
    .await;
    assert_eq!(put_ok.status, 200);
    let got_ok = env.owner_get("uploads/ok.bin").await;
    assert_eq!(got_ok.status, 200);
    assert_eq!(got_ok.body, b"scoped-header-body");

    // 2. Presigned scoped PUT inside the allowed prefix.
    let presigned_path = format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}presigned.bin");
    let qs = ok_or_fail(
      presign_sigv4_query_with(
        &sign_req(
          "PUT",
          &env.host,
          &presigned_path,
          "",
          cred.access_key.as_str(),
          SCOPED_SECRET,
        ),
        120,
        &SigV4PresignOpts {
          payload_sha256: Some("UNSIGNED-PAYLOAD"),
          security_token: Some(cred.security_token.as_str()),
          extra_headers: &[],
        },
      ),
      "presign scoped put",
    );
    let put_presigned = send_scoped_presigned(
      env.addr,
      &env.host,
      "PUT",
      &presigned_path,
      &qs,
      b"scoped-presigned-body",
    )
    .await;
    assert_eq!(put_presigned.status, 200);
    let got_presigned = env.owner_get("uploads/presigned.bin").await;
    assert_eq!(got_presigned.status, 200);
    assert_eq!(got_presigned.body, b"scoped-presigned-body");

    // 3. Requests outside the scoped bucket are rejected.
    let wrong_bucket = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      "/other-bkt/uploads/x.bin",
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"x",
    )
    .await;
    assert_s3_err(&wrong_bucket, 403, "AccessDenied", "scoped bucket mismatch");

    // 4. Requests outside the scoped key prefix are rejected.
    let wrong_prefix = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/private/x.bin"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"x",
    )
    .await;
    assert_s3_err(&wrong_prefix, 403, "AccessDenied", "scoped prefix mismatch");

    // 5. Missing session token is rejected.
    let missing_token = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}no-token.bin"),
      &cred,
      (None, None),
      b"x",
    )
    .await;
    assert_s3_err(&missing_token, 403, "AccessDenied", "missing session token");

    // 6. Tampered session token is rejected.
    let tampered_token = format!("{}-tampered", cred.security_token);
    let tampered = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}tampered.bin"),
      &cred,
      (Some(&cred.security_token), Some(&tampered_token)),
      b"x",
    )
    .await;
    assert_eq!(
      tampered.status,
      403,
      "tampered token: {}",
      tampered.body_str()
    );
    let tampered_code = xml_tag(tampered.body_str(), "Code").unwrap_or_default();
    assert!(
      tampered_code == "SignatureDoesNotMatch" || tampered_code == "AccessDenied",
      "unexpected tampered token code {tampered_code}"
    );

    // 7. A write-only scoped credential cannot read or delete.
    let denied_get = send_scoped(
      env.addr,
      &env.host,
      "GET",
      &ok_target,
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"",
    )
    .await;
    assert_s3_err(&denied_get, 403, "AccessDenied", "write-only scoped GET");
    let denied_delete = send_scoped(
      env.addr,
      &env.host,
      "DELETE",
      &ok_target,
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"",
    )
    .await;
    assert_s3_err(
      &denied_delete,
      403,
      "AccessDenied",
      "write-only scoped DELETE",
    );

    // 8. Inline payload above `max_object_bytes` is rejected.
    let oversized_inline = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}inline-big.bin"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      &vec![7_u8; 2049],
    )
    .await;
    assert_s3_err(
      &oversized_inline,
      403,
      "AccessDenied",
      "inline payload above max_object_bytes",
    );

    // 9. Streamed payload above `max_object_bytes` is rejected without buffering.
    let stream_cred = env.provision(CAP_S3_WRITE, 70_000, 60).await;
    let oversized_stream = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}stream-big.bin"),
      &stream_cred,
      (
        Some(&stream_cred.security_token),
        Some(&stream_cred.security_token),
      ),
      &vec![9_u8; 72_000],
    )
    .await;
    assert_s3_err(
      &oversized_stream,
      403,
      "AccessDenied",
      "streamed payload above max_object_bytes",
    );

    // 10. Revocation rejects further use with an unknown access key error.
    let revoked = ok_or_fail(
      revoke_s3_credential(&env.plane, &env.owner_session, &cred.access_key).await,
      "revoke scoped credential",
    );
    assert!(revoked);
    let after_revoke = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}revoked.bin"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"after-revoke",
    )
    .await;
    assert_s3_err(
      &after_revoke,
      403,
      "InvalidAccessKeyId",
      "revoked scoped credential",
    );

    env.shutdown().await;
  }));
}

#[test]
fn sts_scoped_multipart_upload_enforces_part_limits() {
  let rt = ok_or_fail(Runtime::new(), "runtime sts scope multipart");
  rt.block_on(Box::pin(async {
    let env = setup_scoped_env().await;
    let cred = env.provision(CAP_S3_WRITE, 2048, 60).await;

    let init = send_scoped(
      env.addr,
      &env.host,
      "POST",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}multi.bin?uploads"),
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

    let part = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}multi.bin?partNumber=1&uploadId={upload_id}"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"scoped-part-one",
    )
    .await;
    assert_eq!(part.status, 200, "part: {}", part.body_str());
    let etag = ok_or_fail(
      part.header("etag").map(str::to_owned).ok_or("missing part etag"),
      "part etag",
    );

    let oversized_part = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}multi.bin?partNumber=2&uploadId={upload_id}"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      &vec![3_u8; 2049],
    )
    .await;
    assert_s3_err(
      &oversized_part,
      403,
      "AccessDenied",
      "multipart part above max_object_bytes",
    );

    let complete_xml = format!(
      "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let complete = send_scoped(
      env.addr,
      &env.host,
      "POST",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}multi.bin?uploadId={upload_id}"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      complete_xml.as_bytes(),
    )
    .await;
    assert_eq!(complete.status, 200, "complete: {}", complete.body_str());

    let got = env.owner_get("uploads/multi.bin").await;
    assert_eq!(got.status, 200);
    assert_eq!(got.body, b"scoped-part-one");

    env.shutdown().await;
  }));
}

#[test]
fn sts_scoped_credential_expires_after_ttl() {
  let rt = ok_or_fail(Runtime::new(), "runtime sts scope expiry");
  rt.block_on(Box::pin(async {
    let env = setup_scoped_env().await;
    let cred = env.provision(CAP_S3_WRITE, 2048, 1).await;
    let fresh = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}fresh.bin"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"fresh",
    )
    .await;
    assert_eq!(fresh.status, 200, "fresh: {}", fresh.body_str());

    sleep(Duration::from_millis(1_100)).await;
    let expired = send_scoped(
      env.addr,
      &env.host,
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}expired.bin"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"expired",
    )
    .await;
    assert_s3_err(&expired, 403, "AccessDenied", "expired scoped credential");

    env.shutdown().await;
  }));
}

#[test]
fn sts_scoped_vhost_bucket_bypass_rejected() {
  let rt = ok_or_fail(Runtime::new(), "runtime sts scope vhost");
  let status = rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = init_plane(kv.clone()).await;
    let (_tid, owner_session, _owner_ak, _owner_sk) =
      setup_tenant_owner(&plane, "sts-vhost", "sts-vhost", b"owner-secret").await;
    let (addr, _host, stop, srv) = start_gateway(kv, Some("s3.example.com")).await;
    let req = S3ScopedCredReq {
      principal_id: owner_session.principal_id.get(),
      secret: SCOPED_SECRET,
      bucket: SCOPED_BUCKET,
      key_prefix: SCOPED_PREFIX,
      cap_mask: CAP_S3_WRITE,
      max_object_bytes: 2048,
      ttl_secs: 60,
    };
    let cred = ok_or_fail(
      provision_s3_scoped_credential(&plane, &owner_session, &req).await,
      "provision vhost scoped credential",
    );

    let bypass = send_scoped(
      addr,
      "victim.s3.example.com",
      "PUT",
      &format!("/{SCOPED_BUCKET}/{SCOPED_PREFIX}x.bin"),
      &cred,
      (Some(&cred.security_token), Some(&cred.security_token)),
      b"x",
    )
    .await;
    assert_s3_err(
      &bypass,
      403,
      "AccessDenied",
      "virtual-host bucket scope bypass",
    );

    stop.trigger();
    ok_or_fail(srv.await, "srv shutdown");
    bypass.status
  }));
  assert_eq!(status, 403);
}
