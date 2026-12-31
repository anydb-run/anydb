//! Real `serve` node bootstrap through the local admin UDS, Init credential issuance,
//! remote TCP recover-root rejection, and signed local recovery rotation.

use core::time::Duration;
use std::{
  fs,
  io::{Read, Write},
  net::{Shutdown, SocketAddr, TcpStream},
  os::unix::{fs::PermissionsExt, net::UnixStream},
  path::Path,
  thread,
  time::Instant,
};

use anydb_admin_proto::{
  AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, UDS_FRAME_LEN_PREFIX_BYTE,
  decode_uds_frame_len, decode_uds_payload, encode_uds_frame, sign_recover_request,
};
use anydb_verify_e2e::{TestResult, VerifyError, message};

use super::{
  live_pg_s3::{free_peer_block, free_tcp_addr, main_node_cfg, spawn_live_node},
  pg_wire::PgConn,
  s3_http, uds_temp_dir,
};

const NODE_KEY_BYTES: &[u8] = b"s14-live-serve-node-private-key-0123456789";
const INIT_PASS: &str = "live-init-pass-1";
const RECOVERED_PASS: &str = "live-recovered-pass-2";

fn healthz_status(addr: SocketAddr) -> Option<u16> {
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  s3_http::http_raw(addr, &req).ok().map(|(status, _)| status)
}

fn wait_healthz(addr: SocketAddr, want: u16, what: &str) -> Result<(), VerifyError> {
  let deadline = Instant::now() + Duration::from_secs(60);
  loop {
    if healthz_status(addr) == Some(want) {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(message(format!(
        "timed out waiting for {what} /healthz={want} on {addr}"
      )));
    }
    thread::sleep(Duration::from_millis(100));
  }
}

fn read_uds_frame(stream: &mut UnixStream) -> Result<Vec<u8>, String> {
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).map_err(|err| err.to_string())?;
  let len = decode_uds_frame_len(hdr).map_err(|err| err.to_string())?;
  let mut body = vec![0_u8; len];
  stream
    .read_exact(&mut body)
    .map_err(|err| err.to_string())?;
  Ok(body)
}

fn connect_uds(path: &Path) -> Result<UnixStream, VerifyError> {
  let deadline = Instant::now() + Duration::from_secs(30);
  loop {
    match UnixStream::connect(path) {
      Ok(stream) => return Ok(stream),
      Err(err) if Instant::now() < deadline => {
        let _ = err;
        thread::sleep(Duration::from_millis(50));
      }
      Err(err) => {
        return Err(message(format!(
          "connect admin UDS {}: {err}",
          path.display()
        )));
      }
    }
  }
}

fn exchange_uds_blocking(
  path: &Path,
  build: impl FnOnce(AdminUdsChallenge) -> Result<AdminUdsRequest, String>,
) -> Result<AdminUdsResponse, VerifyError> {
  let mut stream = connect_uds(path)?;
  stream
    .set_read_timeout(Some(Duration::from_secs(10)))
    .map_err(|err| message(err.to_string()))?;
  stream
    .set_write_timeout(Some(Duration::from_secs(10)))
    .map_err(|err| message(err.to_string()))?;
  let challenge_raw = read_uds_frame(&mut stream).map_err(message)?;
  let challenge: AdminUdsChallenge =
    decode_uds_payload(&challenge_raw).map_err(|err| message(err.to_string()))?;
  let request = build(challenge).map_err(message)?;
  let frame = encode_uds_frame(&request).map_err(|err| message(err.to_string()))?;
  stream
    .write_all(&frame)
    .map_err(|err| message(err.to_string()))?;
  stream.flush().map_err(|err| message(err.to_string()))?;
  let response_raw = read_uds_frame(&mut stream).map_err(message)?;
  decode_uds_payload(&response_raw).map_err(|err| message(err.to_string()))
}

fn wait_pg_login(
  pg_addr: SocketAddr,
  user: &str,
  password: &str,
  database: &str,
) -> Result<PgConn, VerifyError> {
  let deadline = Instant::now() + Duration::from_secs(60);
  loop {
    match PgConn::connect(pg_addr, user, password, database) {
      Ok(conn) => return Ok(conn),
      Err(err) if Instant::now() < deadline => {
        let _ = err;
        thread::sleep(Duration::from_millis(100));
      }
      Err(err) => {
        return Err(message(format!(
          "PG login {user}@{database} failed on {pg_addr}: {err}"
        )));
      }
    }
  }
}

#[test]
fn s14_real_serve_node_uds_init_credentials_and_remote_tcp_recover_rejection() -> TestResult {
  let dir = uds_temp_dir("liveboot")?;
  let uds_path = dir.join("admin.sock");
  let key_path = dir.join("node.key");
  fs::write(&key_path, NODE_KEY_BYTES).map_err(|err| message(err.to_string()))?;
  fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))
    .map_err(|err| message(err.to_string()))?;

  let pg_addr = free_tcp_addr()?;
  let s3_addr = free_tcp_addr()?;
  let admin_addr = free_tcp_addr()?;
  let peer_addr = free_peer_block()?;
  let mut cfg = main_node_cfg(&dir, pg_addr, s3_addr, admin_addr, peer_addr);
  cfg.admin_uds = Some(uds_path.clone());
  cfg.node_key = Some(key_path.clone());
  let mut node = spawn_live_node(dir.clone(), cfg)?;
  let deadline = Instant::now() + Duration::from_secs(30);
  while fs::metadata(&uds_path).is_err() {
    if Instant::now() >= deadline {
      return Err(message(format!(
        "timed out waiting for admin UDS {}",
        uds_path.display()
      )));
    }
    thread::sleep(Duration::from_millis(50));
  }

  let mode = fs::metadata(&uds_path)
    .map_err(|err| message(err.to_string()))?
    .permissions()
    .mode()
    & 0o777;
  assert_eq!(mode, 0o600, "real node admin UDS must enforce 0600");
  wait_healthz(admin_addr, 503, "uninitialized node")?;
  assert!(
    PgConn::connect(pg_addr, "root", INIT_PASS, "postgres").is_err(),
    "uninitialized real node must reject PG logins"
  );

  let init = exchange_uds_blocking(&uds_path, |_| {
    Ok(AdminUdsRequest::Init {
      admin_user: String::from("root"),
      password: String::from(INIT_PASS),
      engine_mask: u64::MAX,
    })
  })?;
  assert!(init.ok, "Init over admin UDS failed: {}", init.message);
  assert!(
    init.message.contains("initialized root admin `root`"),
    "unexpected Init message: {}",
    init.message
  );
  assert!(
    init.message.contains("pg=") && init.message.contains("s3="),
    "Init must issue PG and S3 root credentials: {}",
    init.message
  );

  let second = exchange_uds_blocking(&uds_path, |_| {
    Ok(AdminUdsRequest::Init {
      admin_user: String::from("root"),
      password: String::from("overwrite-pass"),
      engine_mask: u64::MAX,
    })
  })?;
  assert!(!second.ok);
  assert!(second.message.contains("bootstrap_completed"));

  wait_healthz(admin_addr, 200, "initialized node")?;
  let pg = wait_pg_login(pg_addr, "root", INIT_PASS, "postgres")?;

  // Remote TCP HTTP and raw local-UDS frames against the admin listener cannot rotate root.
  let req = format!(
    "POST /api/v1/recover-root HTTP/1.1\r\nHost: {admin_addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
  );
  let (status, body) = s3_http::http_raw(admin_addr, &req).map_err(message)?;
  assert!(
    !(200..300).contains(&status),
    "remote HTTP recover-root must be rejected, got {status}: {body}"
  );
  let frame = encode_uds_frame(&AdminUdsRequest::RecoverRoot {
    nonce: [0_u8; 16],
    ts_ms: 0,
    admin_user: String::from("root"),
    new_password: String::from("tcp-pwn-pass"),
    signature: [0xAA; 32],
  })
  .map_err(|err| message(err.to_string()))?;
  if let Ok(mut tcp) = TcpStream::connect(admin_addr) {
    let _ = tcp.set_write_timeout(Some(Duration::from_secs(5)));
    let _ = tcp.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = tcp.write_all(&frame);
    let _ = tcp.flush();
    let _ = tcp.shutdown(Shutdown::Write);
    let mut raw = Vec::new();
    let _ = tcp.read_to_end(&mut raw);
    if raw.len() > UDS_FRAME_LEN_PREFIX_BYTE {
      let len = decode_uds_frame_len([raw[0], raw[1], raw[2], raw[3]]).unwrap_or(0);
      if len > 0 && raw.len() >= UDS_FRAME_LEN_PREFIX_BYTE + len {
        let payload = &raw[UDS_FRAME_LEN_PREFIX_BYTE..UDS_FRAME_LEN_PREFIX_BYTE + len];
        if let Ok(resp) = decode_uds_payload::<AdminUdsResponse>(payload) {
          assert!(
            !resp.ok,
            "remote TCP binary frame must not rotate root credential: {}",
            resp.message
          );
        }
      }
    }
  }
  assert!(
    PgConn::connect(pg_addr, "root", INIT_PASS, "postgres").is_ok(),
    "remote recover-root attempts must leave the old root credential valid"
  );
  assert!(
    PgConn::connect(pg_addr, "root", "tcp-pwn-pass", "postgres").is_err(),
    "remote recover-root attempts must not install a new password"
  );

  let bad = exchange_uds_blocking(&uds_path, |challenge| {
    Ok(AdminUdsRequest::RecoverRoot {
      nonce: challenge.nonce,
      ts_ms: challenge.ts_ms,
      admin_user: String::from("root"),
      new_password: String::from("bad-pass"),
      signature: [0x55; 32],
    })
  })?;
  assert!(!bad.ok, "invalid node-key signature must be rejected");

  let recovered = exchange_uds_blocking(&uds_path, |challenge| {
    let signature = sign_recover_request(
      NODE_KEY_BYTES,
      &challenge.nonce,
      challenge.ts_ms,
      "root",
      RECOVERED_PASS,
    )
    .map_err(|err| err.to_string())?;
    Ok(AdminUdsRequest::RecoverRoot {
      nonce: challenge.nonce,
      ts_ms: challenge.ts_ms,
      admin_user: String::from("root"),
      new_password: String::from(RECOVERED_PASS),
      signature,
    })
  })?;
  assert!(recovered.ok, "recover-root failed: {}", recovered.message);
  assert!(recovered.message.contains("rotated root credential"));
  assert!(
    PgConn::connect(pg_addr, "root", INIT_PASS, "postgres").is_err(),
    "old root password must fail after local UDS rotation"
  );
  let mut recovered_pg = wait_pg_login(pg_addr, "root", RECOVERED_PASS, "postgres")?;
  let row = recovered_pg.query("SELECT 1").map_err(message)?;
  assert!(!row.is_empty());
  let _ = recovered_pg.close();
  let _ = pg.close();
  node.shutdown()?;
  Ok(())
}
