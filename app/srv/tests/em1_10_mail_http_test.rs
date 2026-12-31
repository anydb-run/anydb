//! Blackbox integration tests for the dedicated public mail forwarding HTTP listener (`EM1_10`):
//! config parsing, port conflict fail-closed, prefetch-safe `GET` -> atomic `POST` confirm ->
//! RFC 8058 `POST` opt-out, proxy IP trust toggle, and strict isolation from `admin/http.rs`.
#![cfg(feature = "mail_send")]

use core::{cell::RefCell, time::Duration};
use std::{
  env, error, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mail_core::{FWD_DEST_PENDING, FWD_DEST_REVOKED, FWD_DEST_VERIFIED, MailPlane};
use anydb_mail_server::{
  FORWARD_CONFIRM_PATH, FORWARD_OPTOUT_PATH, encode_forward_token_hex, parse_server_config,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_type::{EngineMask, TenantId};
use anydb_srv::{
  admin::{
    MetricsSnapshot,
    http::{AdminState, serve_with_report_and_usage},
  },
  config::{build_cfg_from_dir, configure_cmd},
  service::mail_http::bind_mail_http,
};
use anydb_tenant::TenantPlane;
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_exec::{sleep, timeout};
use hio_trait::AsyncReadRent;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

fn free_loopback_addr() -> TestResult<SocketAddr> {
  let listener = StdTcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

/// Wall-clock milliseconds since the Unix epoch, aligned with the server-side
/// clock that validates forwarding token expiry.
fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |dur| u64::try_from(dur.as_millis()).unwrap_or(u64::MAX))
}

fn temp_conf_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb_em1_10_{tag}_{}_{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  dir
}

struct HttpResp {
  status: u16,
  body: String,
}

async fn send_raw_http(addr: SocketAddr, raw_req: &str) -> Result<HttpResp, String> {
  let mut stream = None;
  for _ in 0..40 {
    match TcpStream::connect(current_net_core(), addr).await {
      Ok(conn) => {
        stream = Some(conn);
        break;
      }
      Err(_) => sleep(Duration::from_millis(15)).await,
    }
  }
  let mut conn = stream.ok_or_else(|| format!("http connect to {addr} timed out"))?;
  conn
    .write_all(raw_req.as_bytes().to_vec())
    .await
    .0
    .map_err(|err| format!("http write failed: {err}"))?;

  let mut raw = Vec::new();
  let mut buf = vec![0_u8; 4096];
  loop {
    let (res, next) = timeout(PROBE_TIMEOUT, conn.read(buf))
      .await
      .map_err(|_| String::from("http read timed out"))?;
    buf = next;
    let n = res.map_err(|err| format!("http read failed: {err}"))?;
    if n == 0 {
      break;
    }
    raw.extend_from_slice(&buf[..n]);
  }
  let text = String::from_utf8(raw).map_err(|err| format!("http response utf8: {err}"))?;
  let (head, body) = text
    .split_once("\r\n\r\n")
    .ok_or_else(|| format!("malformed http response: {text}"))?;
  let status_line = head.lines().next().unwrap_or_default();
  let status = status_line
    .split_whitespace()
    .nth(1)
    .and_then(|code| code.parse::<u16>().ok())
    .ok_or_else(|| format!("missing status code in `{status_line}`"))?;
  Ok(HttpResp {
    status,
    body: body.to_owned(),
  })
}

async fn http_get(addr: SocketAddr, target: &str) -> Result<HttpResp, String> {
  let req = format!("GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  send_raw_http(addr, &req).await
}

async fn http_post(
  addr: SocketAddr,
  target: &str,
  extra_headers: &str,
  body: &str,
) -> Result<HttpResp, String> {
  let req = format!(
    "POST {target} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n{extra_headers}Connection: close\r\n\r\n{body}",
    body.len()
  );
  send_raw_http(addr, &req).await
}

#[test]
fn mail_nt_forward_http_config_and_port_conflict_validation() -> TestResult {
  let cfg = parse_server_config(
    "\
hostname: mail.example.test
bucket_resource_id: 7
forward_http_listen: 127.0.0.1:8088
forward_http_trust_proxy: true
public_base_url: https://mail.example.test/
",
  )?;
  assert_eq!(
    cfg.forward_http_listen,
    Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8088))
  );
  assert!(cfg.forward_http_trust_proxy);
  assert_eq!(
    cfg.public_base_url.as_deref(),
    Some("https://mail.example.test")
  );

  assert!(
    parse_server_config("hostname: mail.example.test\nunknown_key: 1\n").is_err(),
    "mail.nt must keep deny_unknown_fields"
  );
  assert!(
    parse_server_config("hostname: mail.example.test\nforward_http_listen: not-an-addr\n").is_err()
  );
  assert!(
    parse_server_config("hostname: mail.example.test\npublic_base_url: ftp://bad.test\n").is_err()
  );

  // Verify `build_cfg_from_dir` rejects `forward_http_listen` colliding with `admin_listen`.
  let dir = temp_conf_dir("port_conflict");
  fs::create_dir_all(&dir)?;
  let shared_port = free_loopback_addr()?.port();
  let data_dir = dir.join("data");
  fs::write(
    dir.join("node.nt"),
    format!(
      "node_id: mail-http-cfg-1\ndata_dir: {}\nadmin_listen: 127.0.0.1:{shared_port}\nmail_enabled: true\n",
      data_dir.display()
    ),
  )?;
  fs::write(
    dir.join("mail.nt"),
    format!(
      "hostname: mail.example.test\nbucket_resource_id: 9\nforward_http_listen: 127.0.0.1:{shared_port}\n"
    ),
  )?;
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let conflict_res = build_cfg_from_dir(&matches, &dir);
  let _ = fs::remove_dir_all(&dir);
  assert!(
    conflict_res.is_err(),
    "forward_http_listen colliding with admin_listen must fail closed"
  );
  Ok(())
}

#[test]
fn public_mail_http_lifecycle_and_admin_isolation() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let tenant = TenantPlane::new(kv.clone())?;
    let _root = tenant.bootstrap_root(EngineMask::ALL).await?;
    let created = tenant
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "em110_public", None)
      .await?;
    let tid = TenantId::new(created.tenant_id).ok_or("bad created tenant id")?;
    tenant.prepare_tenant(tid).await?;
    let plane = MailPlane::new(kv.clone(), obj.clone())?;

    let stop = Shutdown::new();
    let pub_listener = bind_mail_http(
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      kv.clone(),
      obj.clone(),
      true,
      &stop,
      None,
    )?;
    let pub_addr = pub_listener.local_addr();
    let pub_handle = pub_listener.spawn();

    let admin_addr = free_loopback_addr()?;
    let admin_stop = stop.clone();
    let admin_state = AdminState::new(
      Rc::new(RefCell::new(MetricsSnapshot::default())),
      None,
      None,
      None,
    );
    let admin_handle = spawn_local(async move {
      let _ = serve_with_report_and_usage(admin_addr, admin_state, admin_stop).await;
    });

    // 1. Add forwarding destination and verify prefetch-safe `GET` keeps `FWD_DEST_PENDING`.
    let (_rec, confirm_tok, optout_tok) = plane
      .add_forward_dest(tid, "alice+alerts@External.Test", now_ms())
      .await?;
    let confirm_hex = encode_forward_token_hex(&confirm_tok);
    let optout_hex = encode_forward_token_hex(&optout_tok);

    for _ in 0..3 {
      let resp = http_get(pub_addr, &format!("{FORWARD_CONFIRM_PATH}?t={confirm_hex}"))
        .await
        .map_err(|err| format!("GET confirm failed: {err}"))?;
      assert_eq!(resp.status, 200);
      assert!(resp.body.contains("Confirm email forwarding"));
    }
    let still_pending = plane
      .get_forward_dest(tid, "alice+alerts@external.test")
      .await?
      .ok_or("missing forward dest after GET")?;
    assert_eq!(still_pending.verify_state, FWD_DEST_PENDING);

    // 2. Atomic `POST /mail/forward/confirm` activates destination and honors trusted proxy IP.
    let post_confirm = http_post(
      pub_addr,
      FORWARD_CONFIRM_PATH,
      "Content-Type: application/x-www-form-urlencoded\r\nX-Forwarded-For: 198.51.100.77\r\n",
      &format!("t={confirm_hex}"),
    )
    .await
    .map_err(|err| format!("POST confirm failed: {err}"))?;
    assert_eq!(post_confirm.status, 200);
    assert!(post_confirm.body.contains("Forwarding verified"));

    let verified = plane
      .get_forward_dest(tid, "alice+alerts@external.test")
      .await?
      .ok_or("missing forward dest after POST")?;
    assert_eq!(verified.verify_state, FWD_DEST_VERIFIED);
    assert_eq!(verified.verified_ip, "198.51.100.77");

    // Replaying consumed confirmation token must return `410 Gone`.
    let replay = http_post(
      pub_addr,
      &format!("{FORWARD_CONFIRM_PATH}?t={confirm_hex}"),
      "",
      "",
    )
    .await
    .map_err(|err| format!("replay POST confirm failed: {err}"))?;
    assert_eq!(replay.status, 410);

    // 3. RFC 8058 one-click `POST /mail/forward/optout` revokes destination.
    let get_optout = http_get(pub_addr, &format!("{FORWARD_OPTOUT_PATH}?t={optout_hex}"))
      .await
      .map_err(|err| format!("GET optout failed: {err}"))?;
    assert_eq!(get_optout.status, 405);

    let post_optout = http_post(
      pub_addr,
      &format!("{FORWARD_OPTOUT_PATH}?t={optout_hex}"),
      "List-Unsubscribe-Post: List-Unsubscribe=One-Click\r\nContent-Type: application/x-www-form-urlencoded\r\n",
      "List-Unsubscribe=One-Click",
    )
    .await
    .map_err(|err| format!("POST optout failed: {err}"))?;
    assert_eq!(post_optout.status, 200);
    assert!(post_optout.body.contains("Unsubscribed"));

    let revoked = plane
      .get_forward_dest(tid, "alice+alerts@external.test")
      .await?
      .ok_or("missing forward dest after optout")?;
    assert_eq!(revoked.verify_state, FWD_DEST_REVOKED);
    assert_eq!(revoked.revoked_reason, 2);

    // 4. Strict listener isolation: public port never exposes admin routes, and admin port
    // never serves `/mail/forward/*`.
    for admin_path in [
      "/metrics",
      "/healthz",
      "/livez",
      "/api/v1/worker/deploy",
      "/api/v1/worker/secret",
      "/api/v1/witness/status",
      "/api/v1/point-stats/reset",
    ] {
      let r = http_get(pub_addr, admin_path)
        .await
        .map_err(|err| format!("GET public {admin_path}: {err}"))?;
      assert_eq!(r.status, 404, "public port leaked `{admin_path}`");
    }
    assert_eq!(
      http_get(admin_addr, "/healthz")
        .await
        .map_err(|err| format!("GET admin /healthz: {err}"))?
        .status,
      200
    );
    assert_eq!(
      http_get(admin_addr, &format!("{FORWARD_CONFIRM_PATH}?t={confirm_hex}"))
        .await
        .map_err(|err| format!("GET admin forward confirm: {err}"))?
        .status,
      404
    );
    assert_eq!(
      http_post(admin_addr, FORWARD_OPTOUT_PATH, "", "")
        .await
        .map_err(|err| format!("POST admin forward optout: {err}"))?
        .status,
      404
    );

    stop.trigger();
    pub_handle.await??;
    let _ = admin_handle.await;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn mail_http_untrusted_proxy_ignores_forwarded_headers() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let tenant = TenantPlane::new(kv.clone())?;
    let _root = tenant.bootstrap_root(EngineMask::ALL).await?;
    let created = tenant
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "em110_proxy", None)
      .await?;
    let tid = TenantId::new(created.tenant_id).ok_or("bad created tenant id")?;
    tenant.prepare_tenant(tid).await?;
    let plane = MailPlane::new(kv.clone(), obj.clone())?;

    let stop = Shutdown::new();
    let pub_listener = bind_mail_http(
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      kv,
      obj,
      false,
      &stop,
      None,
    )?;
    let pub_addr = pub_listener.local_addr();
    let pub_handle = pub_listener.spawn();

    let (_rec, confirm_tok, _optout_tok) = plane
      .add_forward_dest(tid, "bob@External.Test", now_ms())
      .await?;
    let confirm_hex = encode_forward_token_hex(&confirm_tok);

    let resp = http_post(
      pub_addr,
      FORWARD_CONFIRM_PATH,
      "Content-Type: application/x-www-form-urlencoded\r\nX-Forwarded-For: 203.0.113.9\r\nCF-Connecting-IP: 203.0.113.10\r\n",
      &format!("t={confirm_hex}"),
    )
    .await
    .map_err(|err| format!("POST confirm untrusted proxy failed: {err}"))?;
    assert_eq!(resp.status, 200);

    let verified = plane
      .get_forward_dest(tid, "bob@external.test")
      .await?
      .ok_or("missing forward dest")?;
    assert_eq!(verified.verify_state, FWD_DEST_VERIFIED);
    assert_eq!(verified.verified_ip, "127.0.0.1");

    stop.trigger();
    pub_handle.await??;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
