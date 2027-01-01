//! Regression tests for GV2_40: pre-routing `SrvCfg::max_body_len`,
//! strict X.509 month-day/leap-year checks, zero task leaks on bind failure,
//! and shared Bearer authentication across admin endpoints.

#![cfg(any(
  feature = "role-sql",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]

use core::{cell::Cell, error::Error as CoreError, time::Duration};
use std::{
  cell::RefCell,
  net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
  rc::Rc,
  time::Instant,
};

use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_spi_tenant::{ApiTokenIssueReq, CapMask};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_srv::admin::{
  CoreStatReport, MetricsSnapshot,
  cert::extract_leaf_validity_ms,
  http::{AdminState, MAX_ADMIN_BODY_BYTES, serve_with_report_and_usage},
};
use anydb_tenant::TenantPlane;
use hio::{
  Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  yield_now,
};
use hio_chan::{TrySendErr, mpmc};
use hio_exec::{sleep, timeout};

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

fn free_addr() -> TestResult<SocketAddr> {
  let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  Ok(listener.local_addr()?)
}

async fn issue_root_token(
  plane: &TenantPlane<MemKvStore>,
  engine_mask: EngineMask,
) -> TestResult<String> {
  let root = PrincipalId::new(1).ok_or("invalid root principal")?;
  Ok(
    plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id: root,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(root),
        label: "admin",
        engine_mask,
        cap_mask: CapMask::TENANT_ADMIN,
        resource_id: None,
        expires_ms: None,
      })
      .await?
      .token,
  )
}

fn der_tlv(tag: u8, val: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(4 + val.len());
  out.push(tag);
  if val.len() < 128 {
    out.push(val.len() as u8);
  } else if val.len() <= u8::MAX as usize {
    out.push(0x81);
    out.push(val.len() as u8);
  } else {
    out.push(0x82);
    out.push((val.len() >> 8) as u8);
    out.push((val.len() & 0xff) as u8);
  }
  out.extend_from_slice(val);
  out
}

fn b64_encode(bytes: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
  for chunk in bytes.chunks(3) {
    let b0 = chunk[0];
    let b1 = *chunk.get(1).unwrap_or(&0);
    let b2 = *chunk.get(2).unwrap_or(&0);
    let word = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
    out.push(TABLE[((word >> 18) & 0x3f) as usize] as char);
    out.push(TABLE[((word >> 12) & 0x3f) as usize] as char);
    if chunk.len() > 1 {
      out.push(TABLE[((word >> 6) & 0x3f) as usize] as char);
    } else {
      out.push('=');
    }
    if chunk.len() > 2 {
      out.push(TABLE[(word & 0x3f) as usize] as char);
    } else {
      out.push('=');
    }
  }
  out
}

fn build_cert_pem_with_validity(nb_tag: u8, nb: &[u8], na_tag: u8, na: &[u8]) -> String {
  let mut validity = Vec::new();
  validity.extend_from_slice(&der_tlv(nb_tag, nb));
  validity.extend_from_slice(&der_tlv(na_tag, na));

  let mut tbs = Vec::new();
  tbs.extend_from_slice(&der_tlv(0xa0, &[0x02, 0x01, 0x02])); // v3
  tbs.extend_from_slice(&der_tlv(0x02, &[0x01])); // serialNumber
  tbs.extend_from_slice(&der_tlv(0x30, &[0x06, 0x01, 0x00])); // signature
  tbs.extend_from_slice(&der_tlv(0x30, &[])); // issuer
  tbs.extend_from_slice(&der_tlv(0x30, &validity)); // validity

  let mut cert = Vec::new();
  cert.extend_from_slice(&der_tlv(0x30, &tbs));
  cert.extend_from_slice(&der_tlv(0x30, &[0x06, 0x01, 0x00]));
  cert.extend_from_slice(&der_tlv(0x03, &[0x00]));
  let der = der_tlv(0x30, &cert);
  let b64 = b64_encode(&der);
  format!("-----BEGIN CERTIFICATE-----\n{b64}\n-----END CERTIFICATE-----\n")
}

async fn raw_http(addr: SocketAddr, req_bytes: Vec<u8>) -> Result<(u16, String), String> {
  let mut stream = timeout(
    Duration::from_millis(800),
    TcpStream::connect(current_net_core(), addr),
  )
  .await
  .map_err(|_| String::from("connect timed out"))?
  .map_err(|err| format!("connect failed: {err}"))?;
  let (written, _) = stream.write_all(req_bytes).await;
  written.map_err(|err| format!("write failed: {err}"))?;

  let mut raw = Vec::new();
  loop {
    let (res, chunk) = timeout(
      Duration::from_millis(800),
      stream.read(vec![0_u8; 16 * 1024]),
    )
    .await
    .map_err(|_| String::from("read timed out"))?;
    let cnt = res.map_err(|err| format!("read failed: {err}"))?;
    if cnt == 0 {
      break;
    }
    raw.extend_from_slice(&chunk.as_slice()[..cnt]);
  }
  let text = String::from_utf8_lossy(&raw).into_owned();
  let (head, body) = text
    .split_once("\r\n\r\n")
    .ok_or_else(|| format!("malformed http response: {text}"))?;
  let status_line = head.lines().next().unwrap_or("");
  let status = status_line
    .split_whitespace()
    .nth(1)
    .and_then(|s| s.parse::<u16>().ok())
    .ok_or_else(|| format!("invalid status line: {status_line}"))?;
  Ok((status, body.to_owned()))
}

async fn raw_http_until_ready(
  addr: SocketAddr,
  req_bytes: Vec<u8>,
) -> Result<(u16, String), String> {
  let deadline = Instant::now() + Duration::from_secs(3);
  loop {
    match raw_http(addr, req_bytes.clone()).await {
      Ok(resp) => return Ok(resp),
      Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(15)).await,
      Err(err) => return Err(err),
    }
  }
}

#[test]
fn gv2_40_x509_time_rejects_feb_31_and_non_leap_feb_29() {
  let feb31_utc = build_cert_pem_with_validity(0x17, b"240101000000Z", 0x17, b"260231000000Z");
  assert!(extract_leaf_validity_ms(&feb31_utc).is_none());

  let feb30_gen = build_cert_pem_with_validity(0x18, b"20240101000000Z", 0x18, b"20260230000000Z");
  assert!(extract_leaf_validity_ms(&feb30_gen).is_none());

  let feb29_non_leap = build_cert_pem_with_validity(0x17, b"240101000000Z", 0x17, b"250229000000Z");
  assert!(extract_leaf_validity_ms(&feb29_non_leap).is_none());

  let apr31_utc = build_cert_pem_with_validity(0x17, b"240101000000Z", 0x17, b"260431000000Z");
  assert!(extract_leaf_validity_ms(&apr31_utc).is_none());

  let feb29_leap = build_cert_pem_with_validity(0x17, b"240101000000Z", 0x17, b"280229000000Z");
  assert!(extract_leaf_validity_ms(&feb29_leap).is_some());
}

#[test]
fn gv2_40_bind_failure_leaks_zero_bridge_or_consumer_tasks() -> TestResult {
  let occupied = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  let addr = occupied.local_addr()?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    let stop = Shutdown::new();
    let (report_tx, report_rx) = mpmc::bounded_async(1);
    let state = AdminState::new(
      Rc::new(RefCell::new(MetricsSnapshot::default())),
      None,
      None,
      Some(report_rx),
    );

    let res = serve_with_report_and_usage(addr, state, stop.clone()).await;
    assert!(res.is_err(), "expected bind on occupied address to fail");

    // Bind failure drops `state` with its `report_rx` and spawns no consumer.
    for _ in 0..8 {
      yield_now().await;
    }
    assert!(
      report_tx.is_closed(),
      "report channel stayed open after bind failure"
    );
    let send = report_tx.try_send(CoreStatReport {
      core_idx: 0,
      ready: true,
      ..CoreStatReport::default()
    });
    assert!(
      matches!(send, Err(TrySendErr::Closed(_))),
      "expected closed send after bind failure"
    );
    drop(occupied);
    Ok(())
  }))
}

#[test]
fn gv2_40_admin_server_rejects_oversized_unauth_body_with_413_and_allows_worker_deploy()
-> TestResult {
  let addr = free_addr()?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    let stop = Shutdown::new();
    let plane = Rc::new(TenantPlane::new(MemKvStore::new())?);
    plane.bootstrap_root(EngineMask::ALL).await?;
    let token = issue_root_token(&plane, EngineMask::from_raw(1_u64 << EngineId::WORKER.get()))
      .await?;
    let state = AdminState::new(
      Rc::new(RefCell::new(MetricsSnapshot::default())),
      None,
      None,
      None,
    )
    .with_auth_plane(plane);

    let srv_stop = stop.clone();
    let srv_h = spawn_local(async move {
      let _ = serve_with_report_and_usage(addr, state, srv_stop).await;
    });

    // Unauthenticated request exceeding MAX_ADMIN_BODY_BYTES is rejected at server layer (413).
    let huge_len = MAX_ADMIN_BODY_BYTES + 1;
    let huge_head = format!(
      "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {huge_len}\r\nConnection: close\r\n\r\n"
    );
    let (huge_code, _) = raw_http_until_ready(addr, huge_head.into_bytes()).await?;
    assert_eq!(huge_code, 413);

    // Authenticated worker deploy > 512 KiB (<= MAX_ADMIN_BODY_BYTES) must still reach handler (503, not 413).
    let worker_body = format!(
      r#"{{"manifest":{{"tenant_id":1}},"pad":"{}"}}"#,
      "a".repeat(600 * 1024)
    )
    .into_bytes();
    let mut deploy_req = format!(
      "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
      worker_body.len()
    )
    .into_bytes();
    deploy_req.extend_from_slice(&worker_body);
    let (deploy_code, deploy_resp) = raw_http(addr, deploy_req).await?;
    assert_eq!(deploy_code, 503, "unexpected deploy status: {deploy_resp}");

    stop.trigger();
    let _ = timeout(Duration::from_secs(2), srv_h).await;
    let _ = Cell::new(false);
    Ok(())
  }))
}

#[cfg(feature = "mail_send")]
mod mail_send_tests {
  use anydb_srv::admin::cert::{TlsCertUpsertReq, validate_upsert_request};
  use hio_fixture::KEY_PEM;

  use super::*;

  #[test]
  fn gv2_40_tls_cert_upsert_rejects_feb_31_cert() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async move {
      // Certificate with invalid Feb 31 notAfter must be rejected with 400.
      let feb31_pem = build_cert_pem_with_validity(0x17, b"240101000000Z", 0x17, b"260231000000Z");
      let req = TlsCertUpsertReq {
        tenant_id: 1_u64,
        host_norm: String::from("localhost"),
        cert_pem: feb31_pem,
        key_pem: String::from(KEY_PEM),
      };
      let err = match validate_upsert_request(&req, 1_750_000_000_000).await {
        Ok(_) => return Err("Feb 31 certificate must be rejected".into()),
        Err(err) => err,
      };
      assert_eq!(err.status, 400);
      Ok(())
    }))
  }
}
