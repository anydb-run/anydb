//! Regression tests for `GV4_28`: expired S3 credentials are rejected on every flow.

mod common;
#[path = "common/gw_base.rs"]
mod gw;

use core::net::SocketAddr;

use anydb_base::now_ms;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::{CredentialRow, GlobalRouteRow};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use anydb_tenant::TenantPlane;
use common::{HttpResp, send_raw_http, send_signed, setup_tenant_owner};
use gw::{assert_s3_err, init_plane, start_gateway_with_obj};

const BOUNDARY: &str = "----AnyDbGv428PostFormBoundary";

async fn put_s3_credential(
  plane: &TenantPlane<MemKvStore>,
  tenant_id: TenantId,
  row: &CredentialRow,
) {
  let mut txn = plane
    .rel()
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      CredentialRow::TABLE,
    )
    .await
    .expect("begin credential txn");
  CredentialRow::put(&mut txn, row)
    .await
    .expect("put credential");
  txn.commit().await.expect("commit credential");
}

fn s3_credential_row(
  tenant_id: TenantId,
  principal_id: u64,
  credential_id: u64,
  cred_key: &str,
  verifier: &[u8],
  expires_ms: Option<u64>,
) -> CredentialRow {
  CredentialRow {
    credential_id,
    tenant_id: tenant_id.get(),
    principal_id,
    engine_id: EngineId::S3.get(),
    kind: 1,
    cred_key: cred_key.to_owned(),
    verifier: verifier.to_vec(),
    created_ms: 1,
    expires_ms,
    last_used_ms: None,
    disabled: false,
  }
}

async fn route_s3_access_key(
  plane: &TenantPlane<MemKvStore>,
  access_key: &str,
  tenant_id: TenantId,
) {
  let mut txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      GlobalRouteRow::TABLE,
    )
    .await
    .expect("begin route txn");
  GlobalRouteRow::put(
    &mut txn,
    &GlobalRouteRow {
      route_key: format!("s3ak:{access_key}"),
      tenant_id: tenant_id.get(),
      engine_id: EngineId::S3.get(),
      resource_id: 0,
      kind: 0,
    },
  )
  .await
  .expect("put route");
  txn.commit().await.expect("commit route");
}

fn post_form_body(fields: &[(&str, &str)], file_body: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  for &(name, value) in fields {
    out.extend_from_slice(format!("--{BOUNDARY}\r\n").as_bytes());
    out.extend_from_slice(
      format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n").as_bytes(),
    );
  }
  out.extend_from_slice(format!("--{BOUNDARY}\r\n").as_bytes());
  out.extend_from_slice(
    b"Content-Disposition: form-data; name=\"file\"; filename=\"obj.bin\"\r\nContent-Type: application/octet-stream\r\n\r\n",
  );
  out.extend_from_slice(file_body);
  out.extend_from_slice(format!("\r\n--{BOUNDARY}--\r\n").as_bytes());
  out
}

async fn send_post_form(addr: SocketAddr, host: &str, target: &str, access_key: &str) -> HttpResp {
  let credential = format!("{access_key}/20261230/us-east-1/s3/aws4_request");
  let fields = [
    ("key", "gv428-obj"),
    ("x-amz-algorithm", "AWS4-HMAC-SHA256"),
    ("x-amz-credential", credential.as_str()),
    ("x-amz-date", "20261230T000000Z"),
    ("Policy", "cG9saWN5"),
    ("X-Amz-Signature", "deadbeef"),
  ];
  let body = post_form_body(&fields, b"payload");
  let head = format!(
    "POST {target} HTTP/1.1\r\nHost: {host}\r\nContent-Type: multipart/form-data; boundary={BOUNDARY}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let mut wire = head.into_bytes();
  wire.extend_from_slice(&body);
  send_raw_http(addr, &wire, false).await
}

#[hio::test]
async fn gv4_28_expired_permanent_s3_credential_is_rejected() {
  let kv = MemKvStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, session, _ak, _sk) =
    setup_tenant_owner(&plane, "gv428", "gv428", b"owner-secret").await;

  let expired_key = "gv428-expired-ak";
  let expired_secret: &[u8] = b"gv428-expired-secret";
  let expired_row = s3_credential_row(
    tid,
    session.principal_id.get(),
    9001,
    expired_key,
    expired_secret,
    Some(now_ms().saturating_sub(1)),
  );
  put_s3_credential(&plane, tid, &expired_row).await;
  route_s3_access_key(&plane, expired_key, tid).await;

  let live_key = "gv428-live-ak";
  let live_secret: &[u8] = b"gv428-live-secret";
  let live_row = s3_credential_row(
    tid,
    session.principal_id.get(),
    9002,
    live_key,
    live_secret,
    Some(now_ms().saturating_add(60_000)),
  );
  put_s3_credential(&plane, tid, &live_row).await;
  route_s3_access_key(&plane, live_key, tid).await;

  let (addr, host, stop, srv) = start_gateway_with_obj(kv, MemObjStore::new(), None).await;

  // The SigV4 header flow resolves credentials through `resolve_s3_auth_credential`.
  let signed = send_signed(
    (addr, &host),
    "GET",
    "/",
    (expired_key, expired_secret),
    &[],
    b"",
  )
  .await;
  assert_s3_err(
    &signed,
    403,
    "AccessDenied",
    "expired permanent credential on SigV4 flow",
  );

  // The POST policy flow resolves credentials through `resolve_s3_credential`.
  let posted = send_post_form(addr, &host, "/gv428-bucket", expired_key).await;
  assert_s3_err(
    &posted,
    403,
    "AccessDenied",
    "expired permanent credential on POST policy flow",
  );

  // A still-valid permanent credential keeps authenticating.
  let live = send_signed((addr, &host), "GET", "/", (live_key, live_secret), &[], b"").await;
  assert_eq!(live.status, 200, "live credential body={}", live.body_str());

  stop.trigger();
  let _ = srv.await;
}
