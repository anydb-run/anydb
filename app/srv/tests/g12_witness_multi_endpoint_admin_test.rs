//! Integration tests for `G11`/`G12` witness multi-endpoint HTTP/UDS control plane.

#![cfg(all(feature = "role-consensus", feature = "role-kv", feature = "role-obj"))]

use core::{cell::Cell, slice::from_mut, time::Duration};
use std::{
  env,
  error::Error as StdError,
  fs,
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_net::Shutdown;
use anydb_spi_type::{EngineId, MAX_NODE_ENDPOINTS};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::{Error as SrvError, Result as SrvResult},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    node_witness::{
      WitnessBootOpts, WitnessCtrlCmd, WitnessRelayMesh, WitnessStatus,
      boot_node_witness_with_relay_and_cluster_identity,
    },
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::Runtime;
use hio_chan::{CloseHandle, mpmc};
use serde::Deserialize;

type TestRes<T = ()> = Result<T, Box<dyn StdError>>;

const TIMEOUT: Duration = Duration::from_secs(15);

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(0) };
}

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> TestRes<Self> {
    let seq = SEQ.with(|c| {
      let next = c.get() + 1;
      c.set(next);
      next
    });
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!("anydb-g12-{tag}-{}-{seq}-{nonce}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Debug, Deserialize)]
struct StatusView {
  self_id: u64,
  local_addr: String,
  local_addr_li: Vec<String>,
  member_li: Vec<u64>,
  comm_peer_li: Vec<u64>,
  fenced: bool,
  committed_slot: Option<u64>,
  term: u64,
  member_epoch: u64,
}

struct NodeCfgSpec<'a> {
  id: u32,
  dir: &'a Path,
  peer_base: SocketAddr,
  listen_li: Vec<SocketAddr>,
  peers: Vec<(u32, SocketAddr)>,
  learner: bool,
  admin: Option<SocketAddr>,
  with_kv: bool,
}

struct NodeProc {
  stop_tx: Option<CloseHandle<mpmc::Null>>,
  handle: Option<JoinHandle<SrvResult<()>>>,
}

impl NodeProc {
  fn spawn(cfg: DaemonCfg) -> TestRes<Self> {
    let (stop_tx, stop_rx) = mpmc::null_async();
    let handle = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?;
    Ok(Self {
      stop_tx: Some(stop_tx),
      handle: Some(handle),
    })
  }

  fn is_finished(&self) -> bool {
    self.handle.as_ref().is_some_and(JoinHandle::is_finished)
  }

  fn stop(&mut self) -> TestRes {
    stop_all(from_mut(self))
  }
}

fn stop_all(nodes: &mut [NodeProc]) -> TestRes {
  for node in nodes.iter_mut() {
    drop(node.stop_tx.take());
  }
  for node in nodes.iter_mut() {
    if let Some(handle) = node.handle.take() {
      match handle.join() {
        Ok(res) => res?,
        Err(_) => return Err("node thread panicked".into()),
      }
    }
  }
  Ok(())
}

impl Drop for NodeProc {
  fn drop(&mut self) {
    drop(self.stop_tx.take());
    if let Some(handle) = self.handle.take() {
      let _ = handle.join();
    }
  }
}

fn ipv6_loopback_available() -> bool {
  UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).is_ok()
}

fn free_tcp_addr() -> TestRes<SocketAddr> {
  let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  Ok(listener.local_addr()?)
}

fn free_peer_block(ip: IpAddr) -> TestRes<SocketAddr> {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind(SocketAddr::new(ip, 0)) {
      let base = u0.local_addr()?.port();
      if base < 65_000
        && let Ok(u1) = UdpSocket::bind(SocketAddr::new(ip, base + 1))
        && let Ok(u2) = UdpSocket::bind(SocketAddr::new(ip, base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(ip, base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

fn dead_udp_addr(ip: IpAddr) -> TestRes<SocketAddr> {
  let sock = UdpSocket::bind(SocketAddr::new(ip, 0))?;
  Ok(sock.local_addr()?)
}

fn witness_addr(peer_base: SocketAddr) -> SocketAddr {
  SocketAddr::new(peer_base.ip(), peer_base.port() + 2)
}

fn mk_node_cfg(spec: NodeCfgSpec<'_>) -> TestRes<DaemonCfg> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = spec.dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(spec.dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(spec.id);
  cfg.admin_listen = match spec.admin {
    Some(addr) => addr,
    None => free_tcp_addr()?,
  };
  cfg.admin_uds = Some(spec.dir.join("admin.sock"));
  cfg.node.enabled_role_li = if spec.with_kv {
    vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus]
  } else {
    vec![NodeRole::Consensus]
  };
  cfg.node.cluster_id = Some(712);
  if spec.with_kv {
    cfg.node.shard_count = Some(1);
    cfg.node.init_shard_li = Some(vec![0]);
  }
  cfg.node.peer_listen = Some(spec.peer_base);
  cfg.dir_services.peer_listen_li = spec.listen_li;
  cfg.node.consensus_peer_li = spec.peers;
  cfg.node.consensus_learner = spec.learner;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

fn send_uds_req(sock: &Path, req: &AdminUdsRequest) -> TestRes<AdminUdsResponse> {
  let mut conn = None;
  for _ in 0..200 {
    if let Ok(stream) = StdUnixStream::connect(sock) {
      conn = Some(stream);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let mut stream =
    conn.ok_or_else(|| format!("timed out connecting admin UDS {}", sock.display()))?;
  stream.set_read_timeout(Some(TIMEOUT))?;
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr)?;
  let ch_len = decode_uds_frame_len(hdr)?;
  let mut ch_buf = vec![0_u8; ch_len];
  stream.read_exact(&mut ch_buf)?;
  let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf)?;
  let frame = encode_uds_frame(req)?;
  stream.write_all(&frame)?;
  stream.flush()?;
  stream.read_exact(&mut hdr)?;
  let resp_len = decode_uds_frame_len(hdr)?;
  let mut resp_buf = vec![0_u8; resp_len];
  stream.read_exact(&mut resp_buf)?;
  Ok(decode_uds_payload(&resp_buf)?)
}

fn send_uds_init(sock: &Path) -> TestRes<String> {
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let resp = send_uds_req(sock, &req)?;
  assert!(resp.ok, "init failed: {}", resp.message);
  resp
    .api_token
    .ok_or_else(|| "init response missing api_token".into())
}

fn http_json(
  addr: SocketAddr,
  method: &str,
  path: &str,
  token: Option<&str>,
  body: &str,
) -> TestRes<(u16, String)> {
  let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
  if let Some(tok) = token {
    req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
  }
  if !body.is_empty() {
    req.push_str(&format!(
      "Content-Type: application/json\r\nContent-Length: {}\r\n",
      body.len()
    ));
  }
  req.push_str("\r\n");
  req.push_str(body);

  let mut stream = TcpStream::connect(addr)?;
  stream.set_read_timeout(Some(TIMEOUT))?;
  stream.write_all(req.as_bytes())?;
  let mut raw = String::new();
  stream.read_to_string(&mut raw)?;
  let (head, resp_body) = raw
    .split_once("\r\n\r\n")
    .ok_or_else(|| format!("malformed http response: {raw}"))?;
  let status_line = head.lines().next().unwrap_or("");
  let status = status_line
    .split_whitespace()
    .nth(1)
    .and_then(|s| s.parse::<u16>().ok())
    .ok_or_else(|| format!("invalid http status line: {status_line}"))?;
  Ok((status, resp_body.to_owned()))
}

fn parse_status_json(raw: &str) -> TestRes<StatusView> {
  Ok(sonic_rs::from_str(raw)?)
}

fn wait_uds_member(sock: &Path, expected: &[u64]) -> TestRes<StatusView> {
  for _ in 0..300 {
    if sock.exists()
      && let Ok(resp) = send_uds_req(sock, &AdminUdsRequest::WitnessStatus)
      && resp.ok
      && let Ok(st) = parse_status_json(&resp.message)
      && st.member_li == expected
    {
      return Ok(st);
    }
    std_sleep(Duration::from_millis(50));
  }
  Err(
    format!(
      "UDS witness at {} did not reach {expected:?}",
      sock.display()
    )
    .into(),
  )
}

#[test]
fn g12_http_and_uds_witness_multi_endpoint_status_validation_and_reconfig() -> TestRes {
  let (d1, d2, d3, d4) = (
    TempDir::new("n1")?,
    TempDir::new("n2")?,
    TempDir::new("n3")?,
    TempDir::new("n4")?,
  );
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
  let alt_ip = if ipv6_loopback_available() {
    IpAddr::V6(Ipv6Addr::LOCALHOST)
  } else {
    v4
  };
  let p1 = free_peer_block(v4)?;
  let p1_alt = free_peer_block(alt_ip)?;
  let p2 = free_peer_block(v4)?;
  let p3 = free_peer_block(v4)?;
  let p4 = free_peer_block(alt_ip)?;
  let (w1, w1_alt, w2, w3, w4) = (
    witness_addr(p1),
    witness_addr(p1_alt),
    witness_addr(p2),
    witness_addr(p3),
    witness_addr(p4),
  );
  let peers_abc = vec![(1, w1), (2, w2), (3, w3)];
  let admin1 = free_tcp_addr()?;

  let c1 = mk_node_cfg(NodeCfgSpec {
    id: 1,
    dir: d1.path(),
    peer_base: p1,
    listen_li: vec![p1, p1_alt],
    peers: peers_abc.clone(),
    learner: false,
    admin: Some(admin1),
    with_kv: true,
  })?;
  let c2 = mk_node_cfg(NodeCfgSpec {
    id: 2,
    dir: d2.path(),
    peer_base: p2,
    listen_li: vec![p2],
    peers: peers_abc.clone(),
    learner: false,
    admin: None,
    with_kv: false,
  })?;
  let c3 = mk_node_cfg(NodeCfgSpec {
    id: 3,
    dir: d3.path(),
    peer_base: p3,
    listen_li: vec![p3],
    peers: peers_abc.clone(),
    learner: false,
    admin: None,
    with_kv: false,
  })?;
  let c4 = mk_node_cfg(NodeCfgSpec {
    id: 4,
    dir: d4.path(),
    peer_base: p4,
    listen_li: vec![p4],
    peers: peers_abc,
    learner: true,
    admin: None,
    with_kv: false,
  })?;

  let n1 = NodeProc::spawn(c1)?;
  let n2 = NodeProc::spawn(c2)?;
  let mut n3 = NodeProc::spawn(c3)?;
  let mut n4 = NodeProc::spawn(c4)?;

  let tok1 = send_uds_init(&d1.path().join("admin.sock"))?;
  let mut http_st = None;
  for _ in 0..200 {
    if let Ok((200, body)) = http_json(admin1, "GET", "/api/v1/witness/status", Some(&tok1), "")
      && let Ok(st) = parse_status_json(&body)
      && st.member_li == [1, 2, 3]
    {
      http_st = Some(st);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let http_st = http_st.ok_or("HTTP witness status did not become ready")?;
  assert_eq!(http_st.self_id, 1);
  assert!(!http_st.fenced);
  assert_eq!(http_st.local_addr, w1.to_string());
  assert_eq!(
    http_st.local_addr_li,
    vec![w1.to_string(), w1_alt.to_string()]
  );
  assert!(http_st.term >= 1);
  assert_eq!(http_st.member_epoch, 0);

  let uds_st1 = wait_uds_member(&d1.path().join("admin.sock"), &[1, 2, 3])?;
  assert_eq!(uds_st1.self_id, 1);
  assert!(!uds_st1.fenced);
  assert_eq!(uds_st1.local_addr, http_st.local_addr);
  assert_eq!(uds_st1.local_addr_li, http_st.local_addr_li);
  assert_eq!(uds_st1.term, http_st.term);
  assert_eq!(uds_st1.member_epoch, http_st.member_epoch);
  let _ = wait_uds_member(&d2.path().join("admin.sock"), &[1, 2, 3])?;
  let _ = wait_uds_member(&d3.path().join("admin.sock"), &[1, 2, 3])?;
  let uds_st4 = wait_uds_member(&d4.path().join("admin.sock"), &[1, 2, 3])?;
  assert_eq!(uds_st4.self_id, 4);
  assert!(!uds_st4.fenced);
  assert_eq!(uds_st4.local_addr_li, vec![w4.to_string()]);

  // Intercept empty, malformed, zero-id, and oversized HTTP payloads with 400.
  let mut nine_addrs = Vec::with_capacity(MAX_NODE_ENDPOINTS + 1);
  for _ in 0..=MAX_NODE_ENDPOINTS {
    nine_addrs.push(format!("\"{}\"", dead_udp_addr(v4)?));
  }
  let too_many_body = format!("{{\"node_id\":4,\"addr_li\":[{}]}}", nine_addrs.join(","));
  let bad_add_cases = [
    r#"{"node_id":4}"#,
    r#"{"node_id":4,"addr_li":[]}"#,
    r#"{"node_id":4,"addr":""}"#,
    r#"{"node_id":4,"addr_li":["not-an-addr"]}"#,
    r#"{"node_id":4,"addr_li":["127.0.0.1:19001",""]}"#,
    r#"{"node_id":0,"addr_li":["127.0.0.1:19001"]}"#,
    too_many_body.as_str(),
  ];
  for body in bad_add_cases {
    let (status, _) = http_json(
      admin1,
      "POST",
      "/api/v1/witness/add-candidate",
      Some(&tok1),
      body,
    )?;
    assert_eq!(status, 400, "expected 400 for add-candidate body `{body}`");
  }
  for body in [
    r#"{"voters":[],"candidates":[]}"#,
    r#"{"voters":[0,1],"candidates":[]}"#,
    r#"{"voters":[1,2,4],"candidates":[{"node_id":4,"addr_li":[]}]}"#,
    r#"{"voters":[1,2,4],"candidates":[{"node_id":4,"addr_li":["bad-addr"]}]}"#,
  ] {
    let (status, _) = http_json(
      admin1,
      "POST",
      "/api/v1/witness/begin-reconfig",
      Some(&tok1),
      body,
    )?;
    assert_eq!(status, 400, "expected 400 for begin-reconfig body `{body}`");
  }

  // Intercept invalid multi-endpoint UDS requests cleanly without touching consensus.
  let sock1 = d1.path().join("admin.sock");
  let bad_uds_reqs = [
    AdminUdsRequest::WitnessAddCandidateEndpoints {
      node_id: 4,
      addr_li: Vec::new(),
    },
    AdminUdsRequest::WitnessAddCandidateEndpoints {
      node_id: 4,
      addr_li: vec![String::from("bad-addr")],
    },
    AdminUdsRequest::WitnessAddCandidateEndpoints {
      node_id: 0,
      addr_li: vec![w4.to_string()],
    },
    AdminUdsRequest::WitnessBeginReconfigEndpoints {
      voter_li: Vec::new(),
      candidate_li: Vec::new(),
    },
    AdminUdsRequest::WitnessBeginReconfigEndpoints {
      voter_li: vec![1, 2, 4],
      candidate_li: vec![(4, vec![String::from("")])],
    },
  ];
  for req in bad_uds_reqs {
    let resp = send_uds_req(&sock1, &req)?;
    assert!(!resp.ok, "expected UDS rejection for {req:?}");
  }

  // Add candidate 4 using merged addr + addr_li with a dead primary and live secondary endpoint.
  let dead1 = dead_udp_addr(v4)?;
  let add_body =
    format!("{{\"node_id\":4,\"addr\":\"{dead1}\",\"addr_li\":[\"{dead1}\",\"{w4}\",\"{w4}\"]}}");
  let (add_code, _) = http_json(
    admin1,
    "POST",
    "/api/v1/witness/add-candidate",
    Some(&tok1),
    &add_body,
  )?;
  assert_eq!(add_code, 200);

  let (_, pre_body) = http_json(admin1, "GET", "/api/v1/witness/status", Some(&tok1), "")?;
  let pre_st = parse_status_json(&pre_body)?;
  assert_eq!(pre_st.member_li, vec![1, 2, 3]);
  assert!(pre_st.comm_peer_li.contains(&4));

  // Reconfigure [1, 2, 3] -> [1, 2, 4] via HTTP multi-endpoint begin-reconfig.
  let dead2 = dead_udp_addr(v4)?;
  let reconf_body = format!(
    "{{\"voters\":[1,2,4],\"candidates\":[{{\"node_id\":4,\"addr_li\":[\"{dead2}\",\"{w4}\"]}}]}}"
  );
  let (reconf_code, _) = http_json(
    admin1,
    "POST",
    "/api/v1/witness/begin-reconfig",
    Some(&tok1),
    &reconf_body,
  )?;
  assert_eq!(reconf_code, 200);

  let mut after_st = None;
  for _ in 0..300 {
    let (code, body) = http_json(admin1, "GET", "/api/v1/witness/status", Some(&tok1), "")?;
    if code == 200
      && let Ok(st) = parse_status_json(&body)
      && st.member_li == [1, 2, 4]
    {
      after_st = Some(st);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let after_st = after_st.ok_or("reconfiguration to [1, 2, 4] did not commit")?;
  assert!(after_st.member_epoch > http_st.member_epoch);
  assert!(!n1.is_finished() && !n2.is_finished());

  // Stop node 3 and verify commits keep advancing on [1, 2, 4] and replicate to node 4.
  n3.stop()?;
  let slot_handoff = after_st.committed_slot.unwrap_or(0);
  let mut advanced = false;
  for _ in 0..100 {
    let (_, body) = http_json(admin1, "GET", "/api/v1/witness/status", Some(&tok1), "")?;
    let st = parse_status_json(&body)?;
    if st.committed_slot.is_some_and(|slot| slot > slot_handoff) {
      advanced = true;
      break;
    }
    std_sleep(Duration::from_millis(100));
  }
  assert!(
    advanced,
    "commits must advance after stopping retired node 3"
  );
  let st4_after = wait_uds_member(&d4.path().join("admin.sock"), &[1, 2, 4])?;
  assert!(st4_after.committed_slot.is_some());

  // Stop learner node 4 before quorum teardown so cluster drain probes reach live seeds.
  n4.stop()?;
  stop_all(&mut [n1, n2])?;
  Ok(())
}

#[test]
fn g12_uds_multi_endpoint_single_addr_compat_and_try_set_peer_endpoints() -> TestRes {
  let (d1, d2, d3, d4, d_ctrl) = (
    TempDir::new("u1")?,
    TempDir::new("u2")?,
    TempDir::new("u3")?,
    TempDir::new("u4")?,
    TempDir::new("ctrl")?,
  );
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
  let [p1, p2, p3, p4] = [
    free_peer_block(v4)?,
    free_peer_block(v4)?,
    free_peer_block(v4)?,
    free_peer_block(v4)?,
  ];
  let [w1, w2, w3, w4] = [p1, p2, p3, p4].map(witness_addr);
  let peers_abc = vec![(1, w1), (2, w2), (3, w3)];
  let admin1 = free_tcp_addr()?;

  let n1 = NodeProc::spawn(mk_node_cfg(NodeCfgSpec {
    id: 1,
    dir: d1.path(),
    peer_base: p1,
    listen_li: vec![p1],
    peers: peers_abc.clone(),
    learner: false,
    admin: Some(admin1),
    with_kv: true,
  })?)?;
  let n2 = NodeProc::spawn(mk_node_cfg(NodeCfgSpec {
    id: 2,
    dir: d2.path(),
    peer_base: p2,
    listen_li: vec![p2],
    peers: peers_abc.clone(),
    learner: false,
    admin: None,
    with_kv: false,
  })?)?;
  let n3 = NodeProc::spawn(mk_node_cfg(NodeCfgSpec {
    id: 3,
    dir: d3.path(),
    peer_base: p3,
    listen_li: vec![p3],
    peers: peers_abc.clone(),
    learner: false,
    admin: None,
    with_kv: false,
  })?)?;
  let mut n4 = NodeProc::spawn(mk_node_cfg(NodeCfgSpec {
    id: 4,
    dir: d4.path(),
    peer_base: p4,
    listen_li: vec![p4],
    peers: peers_abc,
    learner: true,
    admin: None,
    with_kv: false,
  })?)?;

  let sock1 = d1.path().join("admin.sock");
  let tok1 = send_uds_init(&sock1)?;
  let _ = wait_uds_member(&sock1, &[1, 2, 3])?;
  let _ = wait_uds_member(&d2.path().join("admin.sock"), &[1, 2, 3])?;
  let _ = wait_uds_member(&d3.path().join("admin.sock"), &[1, 2, 3])?;
  let _ = wait_uds_member(&d4.path().join("admin.sock"), &[1, 2, 3])?;

  // Verify backward-compatible single `addr` HTTP add-candidate + UDS WitnessAddCandidate.
  let compat_http = format!("{{\"node_id\":4,\"addr\":\"{w4}\"}}");
  let (compat_code, _) = http_json(
    admin1,
    "POST",
    "/api/v1/witness/add-candidate",
    Some(&tok1),
    &compat_http,
  )?;
  assert_eq!(compat_code, 200);
  let compat_uds = send_uds_req(
    &sock1,
    &AdminUdsRequest::WitnessAddCandidate {
      node_id: 4,
      addr: w4.to_string(),
    },
  )?;
  assert!(
    compat_uds.ok,
    "legacy single-addr UDS failed: {compat_uds:?}"
  );

  // Upgrade node 4 endpoints via UDS WitnessAddCandidateEndpoints & WitnessBeginReconfigEndpoints.
  let dead = dead_udp_addr(v4)?;
  let add_uds = send_uds_req(
    &sock1,
    &AdminUdsRequest::WitnessAddCandidateEndpoints {
      node_id: 4,
      addr_li: vec![dead.to_string(), w4.to_string()],
    },
  )?;
  assert!(add_uds.ok, "UDS multi-endpoint add failed: {add_uds:?}");

  let reconf_uds = send_uds_req(
    &sock1,
    &AdminUdsRequest::WitnessBeginReconfigEndpoints {
      voter_li: vec![1, 2, 4],
      candidate_li: vec![(4, vec![dead.to_string(), w4.to_string()])],
    },
  )?;
  assert!(
    reconf_uds.ok,
    "UDS multi-endpoint begin-reconfig failed: {reconf_uds:?}"
  );

  let st_after = wait_uds_member(&sock1, &[1, 2, 4])?;
  assert!(st_after.member_epoch > 0);

  // Stop learner node 4 before quorum teardown so cluster drain probes reach live seeds.
  n4.stop()?;
  stop_all(&mut [n1, n2, n3])?;

  // Verify WitnessCtrlCmd::TrySetPeerEndpoints on a booted local WitnessNode.
  let (pc_a, pc_b) = (free_peer_block(v4)?, free_peer_block(v4)?);
  let c_ctrl = mk_node_cfg(NodeCfgSpec {
    id: 1,
    dir: d_ctrl.path(),
    peer_base: pc_a,
    listen_li: vec![pc_a, pc_b],
    peers: vec![(1, witness_addr(pc_a))],
    learner: false,
    admin: None,
    with_kv: false,
  })?;
  let roles = validate_node_roles(&c_ctrl, CompiledRoleMask::current(), &[])?;
  let dead_peer = dead_udp_addr(v4)?;
  let live_peer = witness_addr(free_peer_block(v4)?);

  Runtime::new()?.block_on(Box::pin(async move {
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_node_witness_with_relay_and_cluster_identity(
      &c_ctrl,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay.clone()),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    .ok_or("missing witness handle")?;

    macro_rules! ctrl_call {
      ($build:expr) => {{
        let (tx, rx) = mpmc::one_async();
        relay.ctrl_tx().send($build(tx)).await?;
        rx.recv().await?
      }};
    }

    let st: WitnessStatus = ctrl_call!(|reply| WitnessCtrlCmd::Status { reply })?;
    assert_eq!(
      st.local_addr_li,
      vec![
        witness_addr(pc_a).to_string(),
        witness_addr(pc_b).to_string()
      ]
    );

    let unk_err = ctrl_call!(|reply| WitnessCtrlCmd::TrySetPeerEndpoints {
      peer_id: 999,
      addr_li: vec![dead_peer, live_peer],
      reply,
    });
    assert!(
      matches!(&unk_err, Err(SrvError::Server(msg)) if msg.contains("999")),
      "expected unknown peer error, got {unk_err:?}"
    );

    let empty_err = ctrl_call!(|reply| WitnessCtrlCmd::TrySetPeerEndpoints {
      peer_id: 1,
      addr_li: Vec::new(),
      reply,
    });
    assert!(matches!(empty_err, Err(SrvError::Invalid(_))));

    ctrl_call!(|reply| WitnessCtrlCmd::AddCandidateEndpoints {
      peer_id: 2,
      addr_li: vec![dead_peer],
      reply,
    })?;
    ctrl_call!(|reply| WitnessCtrlCmd::TrySetPeerEndpoints {
      peer_id: 2,
      addr_li: vec![dead_peer, live_peer],
      reply,
    })?;

    stop.trigger();
    let _ = handle.await;
    Ok::<(), Box<dyn StdError>>(())
  }))?;

  Ok(())
}
