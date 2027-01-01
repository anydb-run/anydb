//! Regression tests for wave3 SQL worker runtime cold-init stack isolation and
//! OLTP-group scheduling when `worker_http_listen` is enabled.

#![cfg(all(
  feature = "worker_workerd",
  feature = "role-sql",
  feature = "role-kv",
  feature = "role-obj",
  feature = "role-consensus"
))]

use core::{error::Error as CoreError, time::Duration};
use std::{
  env, fs,
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::NodeRole,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    run_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio_chan::mpmc;

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

fn free_tcp_port() -> TestResult<u16> {
  Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

fn free_peer_block() -> TestResult<SocketAddr> {
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65000
        && UdpSocket::bind(("127.0.0.1", base + 1)).is_ok()
        && UdpSocket::bind(("127.0.0.1", base + 2)).is_ok()
      {
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("failed to reserve peer port block".into())
}

fn unique_dir(tag: &str) -> TestResult<PathBuf> {
  let seq = free_tcp_port()?;
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-wave3-worker-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn build_worker_pg_cfg(dir: &Path, sock_path: PathBuf) -> TestResult<(DaemonCfg, SocketAddr)> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  let worker_http = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.uds_dir = Some(dir.to_path_buf());
  cfg.admin_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
  cfg.admin_uds = Some(sock_path);
  cfg.node.cluster_id = Some(1);
  cfg.node.enabled_role_li = vec![
    NodeRole::Obj,
    NodeRole::Kv,
    NodeRole::Consensus,
    NodeRole::Sql,
    NodeRole::Worker,
  ];
  cfg.node.nvme_li.clear();
  cfg.node.peer_listen = Some(free_peer_block()?);
  cfg.node.shard_count = Some(1);
  cfg.node.init_shard_li = Some(vec![0]);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg.node.worker_http_listen = Some(worker_http);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = true;
    pg.plain_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
    pg.tls_listen = None;
  }
  if let Some(vk) = cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::VALKEY)
  {
    vk.enabled = false;
  }
  Ok((cfg, worker_http))
}

fn send_uds_init(sock: &Path) -> TestResult {
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(conn) = StdUnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  let mut conn = stream.ok_or_else(|| format!("failed to connect admin UDS {}", sock.display()))?;
  conn.set_read_timeout(Some(Duration::from_secs(3)))?;
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  conn.read_exact(&mut hdr)?;
  let ch_len = decode_uds_frame_len(hdr)?;
  let mut ch_buf = vec![0_u8; ch_len];
  conn.read_exact(&mut ch_buf)?;
  let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf)?;
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req)?;
  conn.write_all(&frame)?;
  conn.flush()?;
  conn.read_exact(&mut hdr)?;
  let resp_len = decode_uds_frame_len(hdr)?;
  let mut resp_buf = vec![0_u8; resp_len];
  conn.read_exact(&mut resp_buf)?;
  let resp: AdminUdsResponse = decode_uds_payload(&resp_buf)?;
  if !resp.ok {
    return Err(format!("UDS Init failed: {resp:?}").into());
  }
  Ok(())
}

fn http_get(addr: SocketAddr, path: &str) -> TestResult<(u16, String)> {
  let mut last_err = None;
  for _ in 0..120 {
    match TcpStream::connect(addr) {
      Ok(mut s) => {
        s.set_read_timeout(Some(Duration::from_secs(3)))?;
        s.write_all(
          format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").as_bytes(),
        )?;
        let _ = s.shutdown(StdShutdown::Write);
        let mut out = String::new();
        s.read_to_string(&mut out)?;
        if let Some((head, body)) = out.split_once("\r\n\r\n")
          && let Some(status) = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
        {
          return Ok((status, body.to_owned()));
        }
      }
      Err(err) => last_err = Some(err),
    }
    std_sleep(Duration::from_millis(40));
  }
  Err(format!("HTTP GET {addr}{path} failed: {last_err:?}").into())
}

#[test]
fn pg_worker_http_runtime_boots_with_2mib_stack_and_serves_in_oltp_group() -> TestResult {
  let dir = unique_dir("pg_worker_http")?;
  let sock_path = dir.join("admin.sock");
  let (cfg, worker_http_addr) = build_worker_pg_cfg(&dir, sock_path.clone())?;
  let admin_addr = cfg.admin_listen;
  let (stop_tx, stop_rx) = mpmc::null_async();

  // Keep the worker thread stack at 2 MiB to confirm `spawn_pg_worker_runtime`
  // and `serve_worker_with_gate` stay well below the 256 KiB frame limit.
  let handle = ThreadBuilder::new()
    .name(String::from("wave3-pg-worker"))
    .stack_size(2 * 1024 * 1024)
    .spawn(move || run_topology_until_unpinned(cfg, stop_rx))?;

  let test_res: TestResult = (|| {
    send_uds_init(&sock_path)?;
    for _ in 0..120 {
      if let Ok((200, _)) = http_get(admin_addr, "/healthz") {
        break;
      }
      std_sleep(Duration::from_millis(40));
    }
    let (health_status, _) = http_get(admin_addr, "/healthz")?;
    assert_eq!(health_status, 200);

    // `/w/1/missing` routes through `worker_http` -> `fetch_channel` ->
    // `WorkerdRuntime` in `OLTP_GROUP` -> `NodeObjStore`, answering 404 "not deployed".
    let (worker_status, worker_body) = http_get(worker_http_addr, "/w/1/missing")?;
    assert_eq!(worker_status, 404);
    assert!(
      worker_body.contains("not deployed"),
      "unexpected worker_http response body: {worker_body}"
    );

    // Control-plane paths remain isolated from the worker HTTP port.
    let (isolated_status, _) = http_get(worker_http_addr, "/healthz")?;
    assert_eq!(isolated_status, 404);
    Ok(())
  })();

  drop(stop_tx);
  let join_res = handle
    .join()
    .map_err(|_| String::from("worker topology thread panicked"))?;
  let _ = fs::remove_dir_all(&dir);
  test_res?;
  join_res?;
  Ok(())
}
