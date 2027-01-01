//! Regression tests for GV5_07: Object Lock retain-until millisecond multiplication overflow.

mod common;

use std::net::SocketAddr;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{
  BoundS3Server, S3ErrCode, S3GatewayCfg, bind_s3_gateway,
  xml_config::{parse_retain_until_ms, parse_retention_xml},
};
use anydb_spi_type::EngineMask;
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner};
use hio::spawn_local;

const MAX_VALID_RETAIN_HTTP_DATE: &str = "Mon, 03 Apr 584556019 14:25:51 GMT";
const OVERFLOW_BOUNDARY_HTTP_DATE: &str = "Mon, 03 Apr 584556019 14:25:52 GMT";
const WRAP_TO_2099_HTTP_DATE: &str = "Mon, 26 Sep 73069258255 03:52:32 GMT";
const ASTRO_YEAR_HTTP_DATE: &str = "Mon, 01 Jan 292277026596 00:00:00 GMT";

async fn setup_gateway() -> (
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
  let (_tid, _owner, ak, sk) =
    setup_tenant_owner(&plane, "gv507-org", "gv507org", b"test-secret-key-gv5-07").await;
  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    ..S3GatewayCfg::default()
  };
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv,
    obj,
    cfg,
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("local_addr");
  (addr, ak, sk, stop, bound)
}

#[test]
fn gv5_07_parse_retain_until_ms_rejects_u64_overflow_and_non_positive_dates() {
  // Exact u64::MAX / 1_000 boundary succeeds without overflowing.
  assert_eq!(
    parse_retain_until_ms(MAX_VALID_RETAIN_HTTP_DATE),
    Ok(18_446_744_073_709_551_000)
  );
  assert_eq!(
    parse_retain_until_ms("2099-01-01T00:00:00Z"),
    Ok(4_070_908_800_000)
  );

  // One second past u64::MAX / 1_000 and wrap-around / astronomical dates must fail with InvalidArgument.
  for bad in [
    OVERFLOW_BOUNDARY_HTTP_DATE,
    WRAP_TO_2099_HTTP_DATE,
    ASTRO_YEAR_HTTP_DATE,
    "1970-01-01T00:00:00Z",
    "1969-12-31T23:59:59Z",
    "not-a-date",
  ] {
    let err = parse_retain_until_ms(bad).expect_err("expected InvalidArgument");
    assert_eq!(err.code(), S3ErrCode::InvalidArgument, "input={bad}");

    let xml = format!(
      "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>{bad}</RetainUntilDate></Retention>"
    );
    let xml_err = parse_retention_xml(xml.as_bytes()).expect_err("expected InvalidArgument");
    assert_eq!(xml_err.code(), S3ErrCode::InvalidArgument, "input={bad}");
  }
}

#[hio::test]
async fn gv5_07_gateway_rejects_overflowing_object_lock_retention_and_preserves_worm_lock() {
  let (addr, ak, sk, stop, bound) = setup_gateway().await;
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());

  let mk_bkt = send_signed(
    (addr, &host),
    "PUT",
    "/lock-bkt",
    creds,
    &[("x-amz-bucket-object-lock-enabled", "true")],
    b"",
  )
  .await;
  assert_eq!(mk_bkt.status, 200);

  // 1. PutObject with overflowing or wrap-around x-amz-object-lock-retain-until-date returns 400 InvalidArgument.
  for bad_date in [OVERFLOW_BOUNDARY_HTTP_DATE, WRAP_TO_2099_HTTP_DATE] {
    let put_bad = send_signed(
      (addr, &host),
      "PUT",
      "/lock-bkt/reject.txt",
      creds,
      &[
        ("x-amz-object-lock-mode", "COMPLIANCE"),
        ("x-amz-object-lock-retain-until-date", bad_date),
      ],
      b"must-reject",
    )
    .await;
    assert_eq!(put_bad.status, 400);
    assert!(put_bad.body_str().contains("<Code>InvalidArgument</Code>"));
  }

  // 2. PutObject with valid COMPLIANCE retention succeeds and protects against deletion.
  let put_ok = send_signed(
    (addr, &host),
    "PUT",
    "/lock-bkt/worm.txt",
    creds,
    &[
      ("x-amz-object-lock-mode", "COMPLIANCE"),
      (
        "x-amz-object-lock-retain-until-date",
        "2099-01-01T00:00:00Z",
      ),
    ],
    b"protected",
  )
  .await;
  assert_eq!(put_ok.status, 200);
  let vid = put_ok
    .header("x-amz-version-id")
    .expect("version id")
    .to_owned();

  // 3. PutObjectRetention with overflowing / wrap-around RetainUntilDate returns 400 InvalidArgument.
  for bad_date in [OVERFLOW_BOUNDARY_HTTP_DATE, WRAP_TO_2099_HTTP_DATE] {
    let ret_xml = format!(
      "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>{bad_date}</RetainUntilDate></Retention>"
    );
    let put_ret = send_signed(
      (addr, &host),
      "PUT",
      &format!("/lock-bkt/worm.txt?retention&versionId={vid}"),
      creds,
      &[],
      ret_xml.as_bytes(),
    )
    .await;
    assert_eq!(put_ret.status, 400);
    assert!(put_ret.body_str().contains("<Code>InvalidArgument</Code>"));
  }

  // 4. Original COMPLIANCE lock remains intact (delete returns 403 AccessDenied).
  let del = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/lock-bkt/worm.txt?versionId={vid}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(del.status, 403);
  assert!(del.body_str().contains("<Code>AccessDenied</Code>"));

  stop.trigger();
  let _ = srv.await;
}
