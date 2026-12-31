use core::{future::Future, time::Duration};
use std::{
  io::{Error as IoError, Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  thread::sleep as std_sleep,
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_cluster_consensus::lease_sm::rpc::{LeaseRpcResp, SVC_LEASE};
use anydb_kv_shard::lease_rpc::{LeaseViewReq, M_LEASE_VIEW, WireLeaseView};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::NodeRole,
  server::admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

#[path = "../support/port_window.rs"]
mod port_window;
#[path = "../support/socket_dir.rs"]
mod socket_dir;
use port_window::{cursor_for, port_free};
pub(super) use socket_dir::unique_dir;

/// Consecutive loopback ports reserved per node (peer, object, witness).
const PEER_BLOCK_SPAN: u16 = 3;

fn loopback(port: u16) -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

/// Picks a free loopback TCP address from the upper private port window.
pub(super) fn free_tcp_addr() -> SocketAddr {
  let cursor = cursor_for(true);
  let (start, end) = cursor.window();
  let span = u32::from(end - start) + 1;
  for _ in 0..span {
    let port = cursor.next_port(1);
    if port_free(port) {
      return loopback(port);
    }
  }
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

/// Picks `PEER_BLOCK_SPAN` consecutive loopback ports from the upper private port window.
pub(super) fn free_peer_block() -> SocketAddr {
  let cursor = cursor_for(true);
  let (start, end) = cursor.window();
  let span = u32::from(end - start) + 1;
  for _ in 0..span / u32::from(PEER_BLOCK_SPAN) {
    let base = cursor.next_port(PEER_BLOCK_SPAN);
    if base > end.saturating_sub(PEER_BLOCK_SPAN - 1) {
      continue;
    }
    if (0..PEER_BLOCK_SPAN).all(|off| port_free(base + off)) {
      return loopback(base);
    }
  }
  for _ in 0..48 {
    let Ok(probe) = TcpListener::bind("127.0.0.1:0") else {
      break;
    };
    let Ok(addr) = probe.local_addr() else {
      break;
    };
    let base = addr.port();
    drop(probe);
    if base > 0 && base < 65_000 && (0..PEER_BLOCK_SPAN).all(|off| port_free(base + off)) {
      return loopback(base);
    }
  }
  panic!("failed to allocate 3 consecutive loopback ports")
}

pub(super) fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

pub(super) fn base_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

pub(super) fn witness_cfg(
  id: u32,
  dir: &Path,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
  learner: bool,
  shard_count: u32,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.shared.node_id = Some(id);
  c.admin_listen = free_tcp_addr();
  c.node.enabled_role_li = vec![NodeRole::Consensus];
  c.node.cluster_id = Some(1);
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = peers;
  c.node.consensus_learner = learner;
  c.node.shard_count = Some(shard_count);
  c.admin_uds = Some(dir.join("admin.sock"));
  c
}

pub(super) struct DataNodeSpec {
  pub(super) witness_peers: Vec<(u32, SocketAddr)>,
  pub(super) kv_seeds: Vec<SocketAddr>,
  pub(super) obj_peers: Vec<SocketAddr>,
  pub(super) shard_count: u32,
  pub(super) uds_path: Option<PathBuf>,
}

pub(super) fn data_cfg(
  id: u32,
  dir: &Path,
  peer_base: SocketAddr,
  spec: DataNodeSpec,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.shared.node_id = Some(id);
  c.admin_listen = free_tcp_addr();
  c.admin_uds = spec.uds_path;
  c.node.enabled_role_li = if spec.obj_peers.is_empty() {
    vec![NodeRole::Obj, NodeRole::Kv]
  } else {
    vec![NodeRole::Kv]
  };
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = spec.witness_peers;
  c.node.kv_peer_li = spec.kv_seeds;
  c.node.obj_peer_li = spec.obj_peers;
  c.node.shard_count = Some(spec.shard_count);
  c.node.init_shard_li = None;
  c
}

pub(super) fn compact_cfg(
  dir: &Path,
  kv_peers: Vec<SocketAddr>,
  obj_peers: Vec<SocketAddr>,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.shared.node_id = Some(99);
  c.engine.shared.data_dir = None;
  c.admin_listen = free_tcp_addr();
  c.node.enabled_role_li = vec![NodeRole::Compact];
  c.node.kv_peer_li = kv_peers;
  c.node.obj_peer_li = obj_peers;
  c
}

pub(super) fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(5)))?;
  s.write_all(req.as_bytes())?;
  let mut buf = String::new();
  s.read_to_string(&mut buf)?;
  Ok(buf)
}

pub(super) fn wait_http_200(addr: SocketAddr, path: &str, tok: &str) -> String {
  let auth = if path.starts_with("/api/v1/") {
    format!("Authorization: Bearer {tok}\r\n")
  } else {
    String::new()
  };
  let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\n{auth}Connection: close\r\n\r\n");
  let mut last = String::new();
  for _ in 0..240 {
    match http_req(addr, &req) {
      Ok(resp) if resp.starts_with("HTTP/1.1 200") => return resp,
      Ok(resp) => last = resp,
      Err(err) => last = err.to_string(),
    }
    std_sleep(Duration::from_millis(50));
  }
  panic!("timed out waiting for HTTP 200 on {addr}{path}: {last}")
}

pub(super) fn send_uds_init(sock: &Path) -> String {
  let mut conn = None;
  for _ in 0..200 {
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let mut stream = conn.expect("connect admin UDS");
  stream
    .set_read_timeout(Some(Duration::from_secs(5)))
    .expect("timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).expect("read challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("decode challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf).expect("read challenge");
  let _parsed: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req).expect("encode init");
  stream.write_all(&frame).expect("write init");
  stream.flush().expect("flush init");
  stream.read_exact(&mut hdr).expect("read resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("decode resp len");
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf).expect("read resp");
  let parsed: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode resp");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
  parsed.api_token.expect("init must return root api_token")
}

fn exchange_witness_uds(
  stream: &mut StdUnixStream,
  req: &AdminUdsRequest,
) -> IoResult<AdminUdsResponse> {
  stream.set_read_timeout(Some(Duration::from_secs(15)))?;
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr)?;
  let ch_len = decode_uds_frame_len(hdr).map_err(|err| IoError::other(err.to_string()))?;
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf)?;
  let _parsed: AdminUdsChallenge =
    decode_uds_payload(&ch_buf).map_err(|err| IoError::other(err.to_string()))?;
  let frame = encode_uds_frame(req).map_err(|err| IoError::other(err.to_string()))?;
  stream.write_all(&frame)?;
  stream.flush()?;
  stream.read_exact(&mut hdr)?;
  let resp_len = decode_uds_frame_len(hdr).map_err(|err| IoError::other(err.to_string()))?;
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf)?;
  decode_uds_payload(&resp_buf).map_err(|err| IoError::other(err.to_string()))
}

pub(super) fn try_witness_uds(sock: &Path, req: &AdminUdsRequest) -> IoResult<AdminUdsResponse> {
  let mut stream = StdUnixStream::connect(sock)?;
  exchange_witness_uds(&mut stream, req)
}

pub(super) fn send_witness_uds(sock: &Path, req: &AdminUdsRequest) -> AdminUdsResponse {
  let mut conn = None;
  for _ in 0..200 {
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let mut stream = conn.expect("connect witness admin UDS");
  exchange_witness_uds(&mut stream, req).expect("witness admin UDS exchange")
}

pub(super) fn rpc_connect_block<F, Fut, T>(addr: SocketAddr, f: F) -> T
where
  F: FnOnce(RpcClient<hio::PlatDriver>) -> Fut,
  Fut: Future<Output = T>,
{
  Runtime::new().expect("rt rpc").block_on(Box::pin(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )
    .expect("ep");
    f(RpcClient::new(ep.connect(addr).await.expect("connect rpc"))).await
  }))
}

pub(super) async fn wait_view_lease(rpc: &RpcClient<hio::PlatDriver>, shard: u64) -> WireLeaseView {
  for _ in 0..100 {
    if let Ok(resp) = rpc
      .unary_with_opts::<LeaseViewReq, LeaseRpcResp>(
        SVC_LEASE,
        M_LEASE_VIEW,
        &LeaseViewReq { shard, sync: true },
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
    {
      match resp {
        LeaseRpcResp::View(Some(v)) => return v,
        LeaseRpcResp::View(None) | LeaseRpcResp::Err(_) => {}
        other => panic!("unexpected lease view resp: {other:?}"),
      }
    }
    sleep(Duration::from_millis(50)).await;
  }
  panic!("timed out waiting for shard {shard} lease view")
}
